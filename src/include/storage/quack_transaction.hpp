//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/quack_transaction.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/transaction/transaction.hpp"
#include "quack_client.hpp"
#include "storage/quack_schema.hpp"

namespace duckdb {

class QuackCatalog;

enum class QuackTransactionState { TRANSACTION_NOT_YET_STARTED, TRANSACTION_STARTED, TRANSACTION_FINISHED };

class QuackTransaction : public Transaction {
public:
	QuackTransaction(QuackCatalog &quack_catalog_p, TransactionManager &manager_p, Context &context_p);
	~QuackTransaction() override;

	//! Lazily start a transaction - this won't actually do anything until the first query is fired
	void Start();
	//! Forcibly start a transaction - ensure we actually start a transaction server-side
	void ForceStart(ClientContext &context);
	//! Start it for a read if the client is in an explicit transaction, so all reads of that one see the same state
	void StartForRead(ClientContext &context);
	void Commit(ClientContext &context);
	void Rollback(ClientContext &context);

	static QuackTransaction &Get(ClientContext &context, Catalog &catalog);
	static QuackTransaction &Get(CatalogTransaction transaction);

	//! The connection that began the transaction on the server. Fails when the settings of another client context would
	//! apply to the statement
	shared_ptr<QuackClientConnection> GetConnection(ClientContext &context, bool needs_own_session);
	unique_ptr<ColumnDataCollection> Query(ClientContext &context, const string &query);

	//! The transaction runs on the server
	bool IsStarted() const {
		return transaction_state == QuackTransactionState::TRANSACTION_STARTED;
	}
	//! The catalog of a session that can see another one than the committed one, null when this client context has none
	optional_ptr<QuackSchemaSet> GetOwnSchemas(ClientContext &context);
	//! Whether the catalog that the transaction has shows every change so far
	bool IsCurrent();
	//! No other thread loads a catalog for the transaction while the caller holds this lock
	unique_lock<std::recursive_mutex> LockCatalog();
	//! The transaction changed the catalog on the server, the others see that after the COMMIT
	void MarkCatalogChanged();
	bool ChangedCatalog() const {
		return catalog_changes > 0;
	}

	//! Keep a catalog alive, entries of it are in use
	void Retain(shared_ptr<QuackSchemaSet> schemas);
	optional_ptr<CatalogEntry> Retain(unique_ptr<CatalogEntry> entry);

private:
	//! Commit the transaction on the server or roll it back
	void End(ClientContext &context, const string &statement);
	idx_t CatalogVersion() const;
	//! Load the catalog of the session again when it has changed. A statement that keeps its catalog and an aborted
	//! transaction go on with the former one
	void LoadChanges(ClientContext &context, const QuackClientConnection &target, QuackSnapshot &current);

private:
	QuackCatalog &quack_catalog;
	atomic<QuackTransactionState> transaction_state;
	//! The role is not allowed to begin a transaction, so the reads go on without one
	atomic<bool> is_refused {false};
	mutex start_lock;
	//! The one that began the transaction, there before the transaction counts as started
	shared_ptr<QuackClientConnection> connection;
	//! The catalog as the transaction sees it
	QuackSnapshot snapshot;
	atomic<idx_t> catalog_changes {0};
	std::recursive_mutex load_lock;
	//! Whether the holder of the load lock loads a catalog
	bool loads_snapshot = false;
	mutex retained_lock;
	vector<shared_ptr<QuackSchemaSet>> retained_snapshots;
	vector<unique_ptr<CatalogEntry>> retained_entries;
};

} // namespace duckdb
