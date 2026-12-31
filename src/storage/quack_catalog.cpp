#include "duckdb/common/exception.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/sql_statement.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/storage/database_size.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"

#include "storage/quack_catalog.hpp"
#include "storage/quack_table.hpp"
#include "quack_scan.hpp"
#include "storage/quack_insert.hpp"
#include "quack_message.hpp"
#include "quack_client.hpp"
#include "storage/quack_transaction.hpp"

#include <exception>

// FIXME bunch of stuff copied from postgres scanner, can probably be simplified!

namespace duckdb {

QuackCatalog::QuackCatalog(AttachedDatabase &db_p, const QuackClientEndpoint &endpoint, ClientContext &context,
                           const string &token, string client_id, idx_t heartbeat_timeout_seconds)
    : Catalog(db_p), connection_pool(make_shared_ptr<QuackConnectionPool>(
                         context, endpoint, token, std::move(client_id), heartbeat_timeout_seconds)) {
	// connect to the server and load the entire catalog up-front
	snapshot = {LoadSnapshot(context, *connection_pool->GetConnection(context)), InvalidatedVersion()};
}

shared_ptr<QuackSchemaSet> QuackCatalog::LoadSnapshot(ClientContext &context, const QuackClientConnection &connection) {
	QuackLoadCatalogData load_data;
	load_data.schemas = ExecuteCommandInternal(context, connection, QuackSchemaSet::GetLoadQuery());
	load_data.tables = ExecuteCommandInternal(context, connection, QuackTableSet::GetLoadQuery());
	return make_shared_ptr<QuackSchemaSet>(context, *this, load_data);
}

QuackCatalog::~QuackCatalog() {
}

void QuackCatalog::Initialize(bool load_builtin) {
}

//! The (possibly nested) schema path a lookup refers to. A qualified lookup always leads with the catalog
//! component (e.g. [catalog, schema] or a nested [catalog, s1, s2]); a bare lookup is just [schema]. The
//! leading catalog component and any empty placeholders are dropped.
static vector<Identifier> GetSchemaPath(const EntryLookupInfo &schema_lookup) {
	auto &qualified_path = schema_lookup.GetQualifiedName().Path();
	vector<Identifier> schema_path;
	for (idx_t i = 0; i < qualified_path.size(); i++) {
		if (i == 0 && qualified_path.size() > 1) {
			continue;
		}
		if (qualified_path[i].empty()) {
			continue;
		}
		schema_path.push_back(qualified_path[i]);
	}
	return schema_path;
}

optional_ptr<SchemaCatalogEntry> QuackCatalog::LookupSchema(CatalogTransaction transaction,
                                                            const EntryLookupInfo &schema_lookup,
                                                            OnEntryNotFound if_not_found) {
	if (!transaction.HasContext()) {
		throw InternalException("Quack catalog lookups require a client context");
	}
	auto schema_path = GetSchemaPath(schema_lookup);
	// navigate the schema chain: the outermost schema lives in the catalog, each nested one in its parent
	reference<QuackCatalogSet> current_set = GetSchemas(transaction.GetContext());
	optional_ptr<CatalogEntry> entry;
	for (idx_t i = 0; i < schema_path.size(); i++) {
		entry = current_set.get().GetEntry(schema_path[i].GetIdentifierName());
		if (!entry) {
			switch (if_not_found) {
			case OnEntryNotFound::THROW_EXCEPTION:
				throw BinderException("Schema with name \"%s\" not found", schema_path[i].GetIdentifierName());
			case OnEntryNotFound::RETURN_NULL:
			default:
				return nullptr;
			}
		}
		current_set = entry->Cast<QuackSchemaCatalogEntry>().Schemas();
	}
	if (!entry) {
		return nullptr;
	}
	return entry->Cast<SchemaCatalogEntry>();
}

unique_ptr<ColumnDataCollection> QuackCatalog::ExecuteCommandInternal(ClientContext &context,
                                                                      const QuackClientConnection &connection,
                                                                      const string &query) {
	auto chunk_collection = make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator());
	// get a client to query
	auto client = connection.Checkout(context);
	auto response = client.Request<PrepareResponseMessage>(
	    context, make_uniq<PrepareRequestMessage>(connection.ConnectionId(), query, 0));
	chunk_collection->Initialize(response->Types());
	for (auto &chunk : response->MutableResults()) {
		chunk_collection->Append(chunk->Chunk());
	}
	// The PREPARE response only carries the leading batches (up to quack_prepare_inline_rows rows).
	// These commands load the catalog, so anything left behind is not a truncated result set - it
	// is a schema, table or view that silently ceases to exist. Drain the rest. Internal catalog
	// traffic keeps uuid 0 (see PrepareRequestMessage above), and FETCH names that same uuid.
	auto query_uuid = response->QueryUUID();
	if (response->NeedsMoreFetch()) {
		for (idx_t batch_index = 1;; batch_index++) {
			// ack everything before this batch: we never ask for an earlier batch again
			auto fetch_response = client.Request<FetchResponseMessage>(
			    context,
			    make_uniq<FetchRequestMessage>(connection.ConnectionId(), query_uuid, batch_index, batch_index - 1));
			if (fetch_response->MutableResults().empty()) {
				// an empty FETCH is how the server says the result is exhausted (cf. QuackScan)
				break;
			}
			for (auto &chunk : fetch_response->MutableResults()) {
				chunk_collection->Append(*chunk);
			}
		}
	}
	return chunk_collection;
}

optional_ptr<QuackTransaction> QuackCatalog::FindStartedTransaction(ClientContext &context) {
	// Transaction::Get would add this database to the transaction of the client, which only some statements do
	auto transaction = Transaction::TryGet(context, GetAttached());
	if (!transaction || !transaction->Cast<QuackTransaction>().IsStarted()) {
		return nullptr;
	}
	return transaction->Cast<QuackTransaction>();
}

shared_ptr<QuackClientConnection> QuackCatalog::GetClientConnection(ClientContext &context, bool needs_own_session) {
	if (connection_pool->ServesConnection(context)) {
		// the server would run every statement in the next session, without an end
		throw InvalidInputException("A statement cannot route back through its own connection (database %s is "
		                            "attached through the connection this statement runs for)",
		                            connection_pool->Endpoint().Address().ToString());
	}
	if (auto transaction = FindStartedTransaction(context)) {
		return transaction->GetConnection(context, needs_own_session);
	}
	return connection_pool->GetConnection(context);
}

void QuackCatalog::Refresh(ClientContext &context) {
	MarkChanged(context);
	auto transaction = FindStartedTransaction(context);
	if (transaction) {
		Invalidate();
	}
	GetSchemas(context);
	if (!transaction) {
		// the committed catalog, also for the statements that the server runs for a connection and that cannot load it
		AcquireSnapshot(context);
	}
}

void QuackCatalog::Invalidate() {
	++*invalidated_version;
}

idx_t QuackCatalog::InvalidatedVersion() const {
	return *invalidated_version;
}

void QuackCatalog::MarkChanged(ClientContext &context) {
	if (connection_pool->GetStatementUse(context) == QuackStatementUse::CATALOG) {
		// a statement does not go on without its own changes
		connection_pool->SetStatementUse(context, QuackStatementUse::SESSION);
	}
	if (auto transaction = FindStartedTransaction(context)) {
		// the others see the change after the COMMIT
		transaction->MarkCatalogChanged();
		return;
	}
	Invalidate();
	auto connection = connection_pool->FindConnection(context);
	if (connection && !connection->IsClean()) {
		connection->SetChangedCatalog(connection->InTransaction());
	}
}

void QuackCatalog::UseSession(ClientContext &context, const QuackClientConnection &connection) {
	if (connection_pool->GetStatementUse(context) == QuackStatementUse::CATALOG) {
		return;
	}
	bool is_current;
	if (auto transaction = FindStartedTransaction(context)) {
		is_current = transaction->IsCurrent();
	} else {
		is_current = GetSnapshot(connection).version == optional_idx(InvalidatedVersion());
	}
	connection_pool->SetStatementUse(context, is_current ? QuackStatementUse::CATALOG : QuackStatementUse::SESSION);
}

QuackSnapshot QuackCatalog::GetSnapshot(const QuackClientConnection &connection) {
	auto own_snapshot = connection.GetSnapshot();
	lock_guard<mutex> guard(snapshot_lock);
	return own_snapshot.schemas ? own_snapshot : snapshot;
}

bool QuackCatalog::InvalidateSession(ClientContext &context, QuackClientConnection &connection,
                                     bool joins_transaction) {
	auto own_snapshot = connection.GetSnapshot();
	if (joins_transaction || own_snapshot.in_transaction) {
		connection.SetSnapshot({own_snapshot.schemas, optional_idx()});
	}
	// the others can see the changes of the session now, and the transaction those of the others
	bool changes_catalog = connection.ChangedCatalog() || FindStartedTransaction(context);
	if (changes_catalog) {
		Invalidate();
	}
	if (!connection.InTransaction()) {
		connection.SetChangedCatalog(false);
	}
	return changes_catalog;
}

QuackSchemaSet &QuackCatalog::GetSchemas(ClientContext &context) {
	auto &transaction = QuackTransaction::Get(context, *this);
	// a load of the transaction can wait for a statement that the server runs for one of the connections
	if (!connection_pool->ServesConnection(context)) {
		if (auto own_schemas = transaction.GetOwnSchemas(context)) {
			return *own_schemas;
		}
	}
	auto current = AcquireSnapshot(context);
	auto &result = *current;
	transaction.Retain(std::move(current));
	return result;
}

shared_ptr<QuackSchemaSet> QuackCatalog::AcquireSnapshot(ClientContext &context) {
	auto uses_published = connection_pool->ServesConnection(context);
	unique_lock<mutex> guard(snapshot_lock);
	// a lookup does not wait for later changes
	auto needed_version = InvalidatedVersion();
	while (snapshot.version.GetIndex() < needed_version && !uses_published) {
		if (is_loading) {
			if (loading_thread == ThreadUtil::GetThreadId()) {
				// the load looks up entries in the former catalog
				return snapshot.schemas;
			}
			snapshot_loaded.wait(guard);
			continue;
		}
		auto target_version = InvalidatedVersion();
		is_loading = true;
		loading_thread = ThreadUtil::GetThreadId();
		guard.unlock();
		shared_ptr<QuackSchemaSet> fresh;
		std::exception_ptr failure;
		try {
			auto connection = connection_pool->FindConnection(context);
			auto use = connection_pool->GetStatementUse(context);
			if (connection && connection->IsFree() && use == QuackStatementUse::NONE) {
				fresh = LoadSnapshot(context, *connection);
			} else {
				// the session can see another catalog, or have a query that the load would end
				connection = connection_pool->OpenConnection(context);
				fresh = LoadSnapshot(context, *connection);
				connection_pool->CloseConnection(std::move(connection));
			}
		} catch (...) {
			failure = std::current_exception();
		}
		guard.lock();
		is_loading = false;
		snapshot_loaded.notify_all();
		if (failure) {
			std::rethrow_exception(failure);
		}
		snapshot = {std::move(fresh), target_version};
	}
	if (!uses_published) {
		connection_pool->SetStatementUse(context, QuackStatementUse::CATALOG);
	}
	return snapshot.schemas;
}

QuackCatalog &QuackCatalog::GetQuackCatalog(ClientContext &context, Value &catalog_name) {
	if (catalog_name.IsNull()) {
		throw BinderException("Catalog cannot be NULL");
	}
	// look up the database to query
	auto db_name = catalog_name.GetValue<string>();
	auto &db_manager = DatabaseManager::Get(context);
	auto db = db_manager.GetDatabase(context, Identifier(db_name));
	if (!db) {
		throw BinderException("Failed to find attached database \"%s\"", db_name);
	}
	auto &catalog = db->GetCatalog();
	if (catalog.GetCatalogType() != "quack") {
		throw BinderException("Attached database \"%s\" does not refer to a Quack database", db_name);
	}
	return catalog.Cast<QuackCatalog>();
}

optional_ptr<CatalogEntry> QuackCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	// find the set the schema goes in - the catalog itself for a top-level schema, the deepest parent for a
	// nested one. This runs before the schema is created on the server so a bad path does not leave the
	// server and the local catalog out of sync
	reference<QuackCatalogSet> target_set = GetSchemas(transaction.GetContext());
	optional_ptr<QuackSchemaCatalogEntry> parent;
	for (auto &parent_name : info.ParentSchemas()) {
		auto parent_entry = target_set.get().GetEntry(parent_name.GetIdentifierName());
		if (!parent_entry) {
			throw CatalogException("Cannot create nested schema \"%s\": parent schema \"%s\" does not exist",
			                       info.SchemaName().GetIdentifierName(), parent_name.GetIdentifierName());
		}
		parent = &parent_entry->Cast<QuackSchemaCatalogEntry>();
		target_set = parent->Schemas();
	}

	// create the schema remotely - the local schema path is exactly how the server sees it, so the statement
	// only needs the local catalog name (the ATTACH alias) removed
	auto remote_info = unique_ptr_cast<CreateInfo, CreateSchemaInfo>(info.Copy());
	remote_info->StripCatalogQualification();
	auto &quack_transaction = QuackTransaction::Get(transaction);
	quack_transaction.Query(transaction.GetContext(), remote_info->ToString());
	MarkChanged(transaction.GetContext());

	auto existing = target_set.get().GetEntry(info.SchemaName().GetIdentifierName());
	if (existing && info.on_conflict != OnCreateConflict::REPLACE_ON_CONFLICT) {
		return existing;
	}
	return quack_transaction.Retain(make_uniq<QuackSchemaCatalogEntry>(*this, info, parent.get()));
}

//! Report a schema and every schema nested inside it
static void ScanNestedSchemas(QuackSchemaCatalogEntry &schema,
                              const std::function<void(SchemaCatalogEntry &)> &callback) {
	callback(schema);
	for (auto &nested : schema.Schemas().GetAllCatalogEntries()) {
		ScanNestedSchemas(nested.get().Cast<QuackSchemaCatalogEntry>(), callback);
	}
}

void QuackCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	for (auto &schema : GetSchemas(context).GetAllCatalogEntries()) {
		ScanNestedSchemas(schema.get().Cast<QuackSchemaCatalogEntry>(), callback);
	}
}

PhysicalOperator &QuackCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
                                           PhysicalOperator &plan) {
	throw NotImplementedException("PlanDelete not implemented yet");
}
PhysicalOperator &QuackCatalog::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
                                           PhysicalOperator &plan) {
	throw NotImplementedException("PlanUpdate not implemented yet");
}

unique_ptr<LogicalOperator> QuackCatalog::BindCreateIndex(Binder &binder, CreateStatement &stmt,
                                                          TableCatalogEntry &table, unique_ptr<LogicalOperator> plan) {
	throw NotImplementedException("BindCreateIndex not implemented yet");
}

DatabaseSize QuackCatalog::GetDatabaseSize(ClientContext &context) {
	// the data is stored on the server and takes no local disk space
	return DatabaseSize();
}

unique_ptr<TableRef> QuackCatalog::RemoteExecute(ClientContext &context, unique_ptr<QueryNode> node) {
	// attached-catalog path: a read of this catalog, so it joins the local transaction
	return CreateRemoteQueryRef(node->ToString(), false, true);
}

unique_ptr<TableRef> QuackCatalog::RemoteExecute(ClientContext &context, unique_ptr<SQLStatement> statement) {
	// a statement pushed down as a whole is DDL - it changes the catalog on the server, so the local
	// snapshot of the remote catalog has to be reloaded once the statement has run
	return CreateRemoteQueryRef(statement->ToString(), true);
}

unique_ptr<TableRef> QuackCatalog::RemoteExecute(ClientContext &context, const string &sql) {
	// CONNECT forwards statements verbatim - no synthesized transaction, or a forwarded BEGIN would
	// land inside it and COMMIT/ROLLBACK arrive after it has closed
	return CreateRemoteQueryRef(sql, false, false);
}

unique_ptr<TableRef> QuackCatalog::CreateRemoteQueryRef(const string &sql, bool refresh_catalog,
                                                        bool use_transaction_p) {
	vector<unique_ptr<ParsedExpression>> args;
	args.push_back(ConstantExpression::FromValue(Value(GetName())));
	args.push_back(ConstantExpression::FromValue(Value(sql)));
	auto use_transaction = ConstantExpression::FromValue(Value::BOOLEAN(use_transaction_p));
	use_transaction->SetAlias("use_transaction");
	args.push_back(std::move(use_transaction));
	if (refresh_catalog) {
		auto refresh = ConstantExpression::FromValue(Value::BOOLEAN(true));
		refresh->SetAlias("refresh_catalog");
		args.push_back(std::move(refresh));
	}
	auto func_ref = make_uniq<TableFunctionRef>();
	func_ref->function = make_uniq<FunctionExpression>("quack_query_by_name", std::move(args));
	return std::move(func_ref);
}

bool QuackCatalog::InMemory() {
	return false;
}
string QuackCatalog::GetDBPath() {
	return connection_pool->Endpoint().Address().ToString();
}

void QuackCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	// the resolved path is [catalog, parent schemas..., schema]; drop it remotely under the name the server
	// knows it by - the local schema path is exactly the remote qualification, only the ATTACH alias is local
	auto remote_name = info.GetQualifiedName();
	remote_name.StripCatalog();
	auto &schema_path = remote_name.Path();
	if (schema_path.empty()) {
		throw InternalException("DropSchema called without a schema name");
	}
	auto drop_info = info.Copy();
	drop_info->SetQualifiedName(remote_name);
	QuackTransaction::Get(context, *this).Query(context, drop_info->ToString());
	MarkChanged(context);
}

bool QuackCatalog::SupportsPushdown(const TableRef &ref) {
	if (ref.type != TableReferenceType::TABLE_FUNCTION) {
		return true;
	}
	auto &table_func_ref = ref.Cast<TableFunctionRef>();
	if (table_func_ref.function->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return true;
	}
	auto &func_expr = table_func_ref.function->Cast<FunctionExpression>();
	if (func_expr.FunctionName() == "query") {
		return false;
	}
	return true;
}

} // namespace duckdb
