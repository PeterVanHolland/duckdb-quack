//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/quack_catalog.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/thread.hpp"
#include "storage/quack_connection_pool.hpp"
#include "storage/quack_schema.hpp"

#include <condition_variable>

namespace duckdb {

class QuackCatalog : public Catalog {
public:
	QuackCatalog(AttachedDatabase &db_p, const QuackClientEndpoint &endpoint, ClientContext &context,
	             const string &token, string client_id, idx_t heartbeat_timeout_seconds);
	~QuackCatalog() override;

public:
	string GetCatalogType() override {
		return "quack";
	}
	bool SupportsNestedSchemas() const override {
		return true;
	}
	static QuackCatalog &GetQuackCatalog(ClientContext &context, Value &catalog_name);
	static bool IsQuackScan(const string &name);
	bool SupportsPushdown(const TableRef &ref) override;
	void Initialize(bool load_builtin) override;

	optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) override;

	void ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) override;

	optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup,
	                                              OnEntryNotFound if_not_found) override;

	PhysicalOperator &PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner, LogicalCreateTable &op,
	                                    PhysicalOperator &plan) override;
	PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
	                             optional_ptr<PhysicalOperator> plan) override;
	PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                             PhysicalOperator &plan) override;
	PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                             PhysicalOperator &plan) override;

	unique_ptr<LogicalOperator> BindCreateIndex(Binder &binder, CreateStatement &stmt, TableCatalogEntry &table,
	                                            unique_ptr<LogicalOperator> plan) override;

	DatabaseSize GetDatabaseSize(ClientContext &context) override;
	bool InMemory() override;
	string GetDBPath() override;

	bool Supports(RemoteCapability capability) const override {
		switch (capability) {
		case RemoteCapability::IS_REMOTE:
		case RemoteCapability::EXECUTE_QUERY_NODE:
		case RemoteCapability::EXECUTE_STATEMENT:
		case RemoteCapability::CONNECT:
			return true;
		default:
			return false;
		}
	}
	unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<QueryNode> node) override;
	unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<SQLStatement> statement) override;
	unique_ptr<TableRef> RemoteExecute(ClientContext &context, const string &sql) override;
	string GetConnectDisplay() override {
		return GetDBPath();
	}

	unique_ptr<ColumnDataCollection>
	ExecuteCommandInternal(ClientContext &context, const QuackClientConnection &connection, const string &query);

	QuackConnectionPool &GetConnectionPool() {
		return *connection_pool;
	}
	//! The connection for the next statement of this client context. Fails when a connection that shares the
	//! transaction has settings of its own
	shared_ptr<QuackClientConnection> GetClientConnection(ClientContext &context, bool needs_own_session = false);

	void Refresh(ClientContext &context);
	//! The committed catalog has changed on the server, the next lookup loads it
	void Invalidate();
	idx_t InvalidatedVersion() const;
	//! Counts the changes of the committed catalog, a query can hold it longer than the database lives
	shared_ptr<atomic<idx_t>> VersionCounter() const {
		return invalidated_version;
	}
	//! A statement of this client context has changed the catalog on the server
	void MarkChanged(ClientContext &context);
	//! The running statement sends a query over this connection. It goes on with the catalog that a lookup would find
	//! now, when that one shows every change so far
	void UseSession(ClientContext &context, const QuackClientConnection &connection);
	//! The catalog as this connection sees it
	shared_ptr<QuackSchemaSet> LoadSnapshot(ClientContext &context, const QuackClientConnection &connection);
	//! The catalog that the session of this connection has loaded last, or the committed one when it has none of its
	//! own
	QuackSnapshot GetSnapshot(const QuackClientConnection &connection);
	//! The session of this connection can have left a transaction or joined another one, so it can see another catalog.
	//! Returns whether the committed catalog can have changed with that
	bool InvalidateSession(ClientContext &context, QuackClientConnection &connection, bool joins_transaction = false);

private:
	//! The transaction of this client context when it runs on the server
	optional_ptr<QuackTransaction> FindStartedTransaction(ClientContext &context);

	void DropSchema(ClientContext &context, DropInfo &info) override;

	//! Build the "quack_query_by_name" table function call that runs "sql" on the server. Statements pushed
	//! down by the RemotePushdownOptimizer change the remote catalog, so they ask for a catalog refresh
	unique_ptr<TableRef> CreateRemoteQueryRef(const string &sql, bool refresh_catalog, bool use_transaction = true);

	QuackSchemaSet &GetSchemas(ClientContext &context);
	shared_ptr<QuackSchemaSet> AcquireSnapshot(ClientContext &context);

private:
	shared_ptr<QuackConnectionPool> connection_pool;
	mutex snapshot_lock;
	std::condition_variable snapshot_loaded;
	QuackSnapshot snapshot;
	shared_ptr<atomic<idx_t>> invalidated_version = make_shared_ptr<atomic<idx_t>>(idx_t(0));
	bool is_loading = false;
	thread_id loading_thread;
};

} // namespace duckdb
