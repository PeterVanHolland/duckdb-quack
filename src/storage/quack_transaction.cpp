#include "storage/quack_transaction.hpp"

#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/main/client_context.hpp"
#include "quack_client.hpp"
#include "storage/quack_catalog.hpp"

#include <algorithm>

namespace duckdb {

QuackTransaction::QuackTransaction(QuackCatalog &quack_catalog_p, TransactionManager &manager_p, Context &context_p)
    : Transaction(manager_p, context_p), quack_catalog(quack_catalog_p),
      transaction_state(QuackTransactionState::TRANSACTION_NOT_YET_STARTED) {
}

QuackTransaction::~QuackTransaction() {
	if (connection) {
		connection->SetHasTransaction(false);
	}
}

void QuackTransaction::Start() {
	transaction_state = QuackTransactionState::TRANSACTION_NOT_YET_STARTED;
}

void QuackTransaction::ForceStart(ClientContext &context) {
	// fails for a statement that the server runs over this connection, before it waits for a BEGIN that waits for it
	auto own_connection = quack_catalog.GetClientConnection(context);
	// the other client contexts of the transaction wait for the BEGIN
	lock_guard<mutex> guard(start_lock);
	if (transaction_state != QuackTransactionState::TRANSACTION_NOT_YET_STARTED) {
		return;
	}
	try {
		quack_catalog.ExecuteCommandInternal(context, *own_connection, "BEGIN TRANSACTION");
	} catch (std::exception &ex) {
		// a server that does not run the BEGIN tells so with this type, e.g. when the role is not allowed to write
		if (ErrorData(ex).Type() != ExceptionType::INVALID_INPUT) {
			own_connection->EndTransaction();
			quack_catalog.InvalidateSession(context, *own_connection);
		}
		throw;
	}
	snapshot = quack_catalog.GetSnapshot(*own_connection);
	own_connection->SetInTransaction(true);
	own_connection->SetHasTransaction(true);
	connection = std::move(own_connection);
	transaction_state = QuackTransactionState::TRANSACTION_STARTED;
}

//! Run a request, returns false for the type of error that a role gets when the server refuses it
static bool TryRequest(const std::function<void()> &request) {
	try {
		request();
	} catch (std::exception &ex) {
		if (ErrorData(ex).Type() != ExceptionType::INVALID_INPUT) {
			throw;
		}
		return false;
	}
	return true;
}

//! Ask the server whether the session is inside of a transaction, outside of one every statement has its own number
static bool RunsTransaction(ClientContext &context, QuackCatalog &catalog, QuackClientConnection &connection) {
	if (connection.RunsTransaction()) {
		return true;
	}
	vector<Value> numbers;
	auto is_allowed = TryRequest([&]() {
		while (numbers.size() < 2) {
			auto result =
			    catalog.ExecuteCommandInternal(context, connection, "SELECT system.main.current_transaction_id()");
			numbers.push_back(result->GetRows().GetValue(0, 0));
		}
	});
	if (is_allowed && numbers[0] != numbers[1]) {
		return false;
	}
	// also without an answer, a BEGIN would abort the transaction of a role that is not allowed to ask
	connection.SetRunsTransaction();
	return true;
}

void QuackTransaction::StartForRead(ClientContext &context) {
	if (context.transaction.IsAutoCommit() || IsStarted() || is_refused) {
		return;
	}
	auto own_connection = quack_catalog.GetClientConnection(context);
	// sends a ROLLBACK that the session still owes, the server can refuse that one too
	own_connection->Checkout(context);
	// the reads can run in a transaction that the user began in the session
	if (own_connection->InTransaction() && RunsTransaction(context, quack_catalog, *own_connection)) {
		return;
	}
	is_refused = !TryRequest([&]() { ForceStart(context); });
}

void QuackTransaction::Commit(ClientContext &context) {
	End(context, "COMMIT");
}

void QuackTransaction::Rollback(ClientContext &context) {
	End(context, "ROLLBACK");
}

void QuackTransaction::End(ClientContext &context, const string &statement) {
	if (!IsStarted()) {
		return;
	}
	transaction_state = QuackTransactionState::TRANSACTION_FINISHED;
	connection->SetInTransaction(false);
	try {
		quack_catalog.ExecuteCommandInternal(context, *connection, statement);
	} catch (std::exception &ex) {
		// DuckDB has rolled back the transaction when a COMMIT fails with this type
		if (ErrorData(ex).Type() != ExceptionType::TRANSACTION) {
			connection->EndTransaction();
		}
		throw;
	}
}

shared_ptr<QuackClientConnection> QuackTransaction::GetConnection(ClientContext &context, bool needs_own_session) {
	auto &pool = quack_catalog.GetConnectionPool();
	auto own_connection = pool.FindConnection(context);
	if (own_connection != connection &&
	    (needs_own_session || connection->HasSettings() || (own_connection && own_connection->HasSettings()))) {
		throw BinderException("Connections that share a transaction use one session on %s, so none of them can have "
		                      "settings, temporary tables or another transaction there",
		                      pool.Endpoint().Address().ToString());
	}
	return connection;
}

optional_ptr<QuackSchemaSet> QuackTransaction::GetOwnSchemas(ClientContext &context) {
	auto &pool = quack_catalog.GetConnectionPool();
	// the other client contexts of the transaction wait for the one that loads a catalog
	auto guard = LockCatalog();
	QuackSnapshot current;
	if (IsStarted()) {
		LoadChanges(context, *connection, snapshot);
		current = snapshot;
	} else {
		auto own_connection = pool.FindConnection(context);
		// the statement does not run in a session with a transaction that the others go on with
		if (own_connection && !own_connection->HasTransaction()) {
			current = own_connection->GetSnapshot();
			if (current.schemas) {
				LoadChanges(context, *own_connection, current);
				own_connection->SetSnapshot(current);
			}
		}
	}
	if (!current.schemas) {
		return nullptr;
	}
	if (!loads_snapshot) {
		pool.SetStatementUse(context, QuackStatementUse::CATALOG);
	}
	auto &result = *current.schemas;
	Retain(std::move(current.schemas));
	return result;
}

bool QuackTransaction::IsCurrent() {
	auto guard = LockCatalog();
	return snapshot.version == optional_idx(CatalogVersion());
}

unique_lock<std::recursive_mutex> QuackTransaction::LockCatalog() {
	return unique_lock<std::recursive_mutex>(load_lock);
}

idx_t QuackTransaction::CatalogVersion() const {
	// both numbers only grow, so the sum tells whether one of them did
	return quack_catalog.InvalidatedVersion() + catalog_changes;
}

void QuackTransaction::LoadChanges(ClientContext &context, const QuackClientConnection &target,
                                   QuackSnapshot &current) {
	optional_idx version(CatalogVersion());
	auto keeps_catalog = quack_catalog.GetConnectionPool().GetStatementUse(context) == QuackStatementUse::CATALOG;
	// the load looks up entries in the former catalog
	if (loads_snapshot || keeps_catalog || current.version == version) {
		return;
	}
	loads_snapshot = true;
	try {
		current = {quack_catalog.LoadSnapshot(context, target), version, target.InTransaction()};
	} catch (std::exception &ex) {
		if (ErrorData(ex).Type() != ExceptionType::TRANSACTION) {
			loads_snapshot = false;
			throw;
		}
	}
	loads_snapshot = false;
}

void QuackTransaction::MarkCatalogChanged() {
	catalog_changes++;
	if (!connection->InTransaction()) {
		// a query sent as written has ended the transaction, so the others see the change already
		quack_catalog.Invalidate();
	}
}

void QuackTransaction::Retain(shared_ptr<QuackSchemaSet> schemas) {
	lock_guard<mutex> guard(retained_lock);
	if (std::find(retained_snapshots.begin(), retained_snapshots.end(), schemas) == retained_snapshots.end()) {
		retained_snapshots.push_back(std::move(schemas));
	}
}

optional_ptr<CatalogEntry> QuackTransaction::Retain(unique_ptr<CatalogEntry> entry) {
	lock_guard<mutex> guard(retained_lock);
	retained_entries.push_back(std::move(entry));
	return retained_entries.back().get();
}

QuackTransaction &QuackTransaction::Get(ClientContext &context, Catalog &catalog) {
	return Transaction::Get(context, catalog).Cast<QuackTransaction>();
}

QuackTransaction &QuackTransaction::Get(CatalogTransaction transaction) {
	if (!transaction.transaction) {
		throw InternalException("No transaction!?");
	}
	return transaction.transaction->Cast<QuackTransaction>();
}

unique_ptr<ColumnDataCollection> QuackTransaction::Query(ClientContext &context, const string &query) {
	ForceStart(context);
	return quack_catalog.ExecuteCommandInternal(context, *quack_catalog.GetClientConnection(context), query);
}

} // namespace duckdb
