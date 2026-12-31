#include "storage/quack_connection_pool.hpp"

#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "quack_session_state.hpp"

#include <algorithm>

namespace duckdb {

//! Gives the connections of a client context back when the context ends
class QuackContextState : public ClientContextState {
public:
	static constexpr const char *KEY = "quack_connections";

	explicit QuackContextState(ClientContext &context_p) : context(context_p) {
	}
	~QuackContextState() override {
		for (auto &entry : pools) {
			if (auto pool = entry.second.lock()) {
				pool->ReleaseConnection(context);
			}
		}
	}

	void AddPool(const shared_ptr<QuackConnectionPool> &pool) {
		lock_guard<mutex> guard(lock);
		for (auto entry = pools.begin(); entry != pools.end();) {
			// forget the databases that were detached
			entry = entry->second.expired() ? pools.erase(entry) : std::next(entry);
		}
		pools[*pool] = pool;
	}

private:
	ClientContext &context;
	mutex lock;
	reference_map_t<QuackConnectionPool, weak_ptr<QuackConnectionPool>> pools;
};

//! The client context that owns the connection, the caller for an internal connection inside of its transaction
static ClientContext &GetOwner(ClientContext &context) {
	auto &caller = context.base_context;
	if (caller && caller->transaction.HasActiveTransaction() && context.transaction.HasActiveTransaction() &&
	    &caller->transaction.ActiveTransaction() == &context.transaction.ActiveTransaction()) {
		return *caller;
	}
	return context;
}

QuackConnectionPool::QuackConnectionPool(ClientContext &context, const QuackClientEndpoint &endpoint, string token_p,
                                         string client_id_p, idx_t heartbeat_timeout_seconds_p)
    : token(std::move(token_p)), client_id(std::move(client_id_p)),
      heartbeat_timeout_seconds(heartbeat_timeout_seconds_p),
      login(QuackClientConnection::Connect(context, endpoint, token, client_id, heartbeat_timeout_seconds)) {
}

shared_ptr<QuackClientConnection> QuackConnectionPool::GetConnection(ClientContext &context) {
	auto &owner = GetOwner(context);
	auto former_connection = FindConnection(owner);
	if (former_connection && !former_connection->HasTransaction()) {
		return former_connection;
	}
	if (former_connection && former_connection->HasSettings()) {
		// a shared transaction goes on without this client context and keeps its connection
		throw BinderException(
		    "The session of this connection on %s still runs a shared transaction. It has settings or "
		    "temporary tables of this connection, so no other session can take its place before that "
		    "transaction ends",
		    Endpoint().Address().ToString());
	}
	auto new_connection = OpenConnection(context);
	AddContext(owner);
	lock_guard<mutex> guard(lock);
	auto &connection = contexts[owner].connection;
	if (connection == former_connection) {
		// no other thread of the client context was faster
		connection = std::move(new_connection);
	}
	return connection;
}

void QuackConnectionPool::AddContext(ClientContext &context) {
	auto &registered_state = context.GetContext().GetRegisteredState();
	registered_state.GetOrCreate<QuackContextState>(QuackContextState::KEY, context)->AddPool(shared_from_this());
}

shared_ptr<QuackClientConnection> QuackConnectionPool::OpenConnection(ClientContext &context) {
	{
		lock_guard<mutex> guard(lock);
		if (!idle_connections.empty()) {
			auto connection = std::move(idle_connections.back());
			idle_connections.pop_back();
			return connection;
		}
		if (login.use_count() == 1 && login->IsFree()) {
			return login;
		}
	}
	return login->OpenSession(context, token, client_id, heartbeat_timeout_seconds);
}

shared_ptr<QuackClientConnection> QuackConnectionPool::FindConnection(ClientContext &context) {
	lock_guard<mutex> guard(lock);
	auto entry = contexts.find(GetOwner(context));
	return entry == contexts.end() ? nullptr : entry->second.connection;
}

QuackStatementUse QuackConnectionPool::GetStatementUse(ClientContext &context) {
	auto &owner = GetOwner(context);
	auto statement = owner.transaction.GetActiveQuery();
	if (statement == MAXIMUM_QUERY_ID) {
		// a statement that is only bound has no number that tells it from the one before
		return QuackStatementUse::SESSION;
	}
	lock_guard<mutex> guard(lock);
	auto entry = contexts.find(owner);
	return entry != contexts.end() && entry->second.statement == statement ? entry->second.use
	                                                                       : QuackStatementUse::NONE;
}

void QuackConnectionPool::SetStatementUse(ClientContext &context, QuackStatementUse use) {
	auto &owner = GetOwner(context);
	AddContext(owner);
	lock_guard<mutex> guard(lock);
	auto &entry = contexts[owner];
	entry.statement = owner.transaction.GetActiveQuery();
	entry.use = use;
}

void QuackConnectionPool::ReleaseConnection(ClientContext &context) {
	shared_ptr<QuackClientConnection> connection;
	{
		lock_guard<mutex> guard(lock);
		connection = std::move(contexts[context].connection);
		contexts.erase(context);
	}
	if (connection) {
		CloseConnection(std::move(connection));
	}
}

void QuackConnectionPool::CloseConnection(shared_ptr<QuackClientConnection> connection) {
	{
		// a session that ends here ends behind the lock
		lock_guard<mutex> guard(lock);
		if (connection->IsFree() && idle_connections.size() < MAX_IDLE_CONNECTIONS) {
			idle_connections.push_back(std::move(connection));
			return;
		}
	}
	if (connection == login && connection->InTransaction() && !connection->HasTransaction()) {
		// this session stays open, but nobody can end its transaction any more
		connection->EndTransaction();
	}
}

bool QuackConnectionPool::ServesConnection(ClientContext &context) {
	// an internal connection works for the statement of its caller
	auto session = QuackSessionState::Get(context.base_context ? *context.base_context : context);
	return session && login->HasSession(session->ConnectionId());
}

} // namespace duckdb
