#pragma once

#include "duckdb/common/reference_map.hpp"
#include "quack_client.hpp"

namespace duckdb {

//! What the running statement of a client context has used of an attached database
enum class QuackStatementUse : uint8_t {
	NONE,
	//! It can have a query in its session, which the next one there ends
	SESSION,
	//! It has found its catalog, so no load ends the queries in its session any more
	CATALOG
};

//! The connections of an attached database. A server session runs one statement at a time and holds one transaction,
//! so every client context has a connection of its own.
class QuackConnectionPool : public enable_shared_from_this<QuackConnectionPool> {
public:
	//! How many connections of ended client contexts wait for the next one
	static constexpr idx_t MAX_IDLE_CONNECTIONS = 8;

	QuackConnectionPool(ClientContext &context, const QuackClientEndpoint &endpoint, string token_p, string client_id_p,
	                    idx_t heartbeat_timeout_seconds_p);

	const QuackClientEndpoint &Endpoint() const {
		return login->Endpoint();
	}
	//! The connection of this client context, opened on first use
	shared_ptr<QuackClientConnection> GetConnection(ClientContext &context);
	//! The connection of this client context, null when it has none so far
	shared_ptr<QuackClientConnection> FindConnection(ClientContext &context);
	//! A connection that no client context has, CloseConnection takes it back
	shared_ptr<QuackClientConnection> OpenConnection(ClientContext &context);
	void CloseConnection(shared_ptr<QuackClientConnection> connection);
	//! Take back the connection of a client context that ends
	void ReleaseConnection(ClientContext &context);
	QuackStatementUse GetStatementUse(ClientContext &context);
	void SetStatementUse(ClientContext &context, QuackStatementUse use);
	//! Whether the server runs a statement of this context for one of the connections, as an in-process server can
	bool ServesConnection(ClientContext &context);

private:
	struct ContextEntry {
		//! Null until the context sends its first statement
		shared_ptr<QuackClientConnection> connection;
		//! The number of the last statement that used the database
		transaction_t statement = MAXIMUM_QUERY_ID;
		QuackStatementUse use = QuackStatementUse::NONE;
	};

	//! Let the client context tell when it ends
	void AddContext(ClientContext &context);

private:
	string token;
	string client_id;
	idx_t heartbeat_timeout_seconds;
	mutex lock;
	//! The one that logged in, the others are opened from it
	shared_ptr<QuackClientConnection> login;
	reference_map_t<ClientContext, ContextEntry> contexts;
	vector<shared_ptr<QuackClientConnection>> idle_connections;
};

} // namespace duckdb
