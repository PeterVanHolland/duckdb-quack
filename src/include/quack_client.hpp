#pragma once

#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"

#include "client/quack_client_endpoint.hpp"
#include "quack_message.hpp"
#include "quack_log.hpp"
#include "quack_periodic_worker.hpp"

namespace duckdb {
class QuackClientConnection;
class QuackLeasedClient;
class QuackSchemaSet;
class QuackTransport;
struct QuackEncodedRequest;

//! The active query's id, for log correlation. Invalid when no query runs (e.g. transaction start).
optional_idx QuackActiveClientQueryId(ClientContext &context);

//! Exchanges Quack messages with one endpoint, over one transport, one at a time. How the bytes travel is the
//! transport's business (see QuackTransport). What an answer means for the session, and for the query that asked,
//! is QuackClientConnection's: a client knows neither, and keeps nothing between two requests.
//!
//! Not thread-safe: a client has one user at a time. That is whoever leased it, the heartbeat thread for its own
//! client, or the cache for a message about a session (see QuackSessionMessage).
class QuackClient {
public:
	//! How long a request waits for the server is up to who sends it: the same message can be worth waiting for
	//! in one place and not in another.
	//!
	//! The default. A statement, a fetch and a batch of data wait this long, because a server that is still
	//! computing or that holds a sender back sends nothing. So does a cancel that a user asks for: the server
	//! answers it when the statement has stopped, and not every statement stops at once. Nothing else bounds
	//! them: a failed heartbeat does not abort a request that is waiting, so against a server that is gone they
	//! wait this long too.
	static constexpr idx_t REQUEST_TIMEOUT_SECONDS = 86400;
	//! The connection request: the server runs its authentication query before it answers.
	static constexpr idx_t CONNECTION_TIMEOUT_SECONDS = 30;
	//! A heartbeat, and the cancel of a statement that its own client gives up. Both are sent from places that
	//! must not wait: the heartbeat thread is joined on DETACH, and such a cancel is sent from a destructor. It
	//! is best effort: when the statement takes longer than this to stop, the server has the cancel all the same.
	static constexpr idx_t CONTROL_TIMEOUT_SECONDS = 5;
	//! A best-effort message about the end of something (see QuackSessionMessage). A server that is gone must not
	//! hold up a destructor or the request of another connection.
	static constexpr idx_t TEARDOWN_TIMEOUT_SECONDS = 2;

public:
	QuackClient(DatabaseInstance &db_p, const QuackClientEndpoint &endpoint_p, unique_ptr<QuackTransport> transport_p);
	~QuackClient();

	//! A client for the endpoint. The settings of the context that decide how it reaches the endpoint are read
	//! here, so call this on the thread of that context. It connects on its first request.
	static unique_ptr<QuackClient> Create(ClientContext &context, const QuackClientEndpoint &endpoint);

	//! Encode a message, to send it now or later. It gets the client_query_id of the active query of `context`, if
	//! there is one. `timeout_seconds` is how long it is going to wait for the server.
	static QuackEncodedRequest Encode(optional_ptr<ClientContext> context, unique_ptr<QuackMessage> message,
	                                  idx_t timeout_seconds = REQUEST_TIMEOUT_SECONDS);

	//! Send a request and return the response, also when that is an error of the server. Throws when there is none.
	//! Needs no context, so an ASYNC-pool thread can call it.
	//!
	//! `logger` is that of the query the request is sent for. Null when it is sent for none (a heartbeat, the
	//! teardown): the Quack log then uses the database's logger, and HTTP is not logged.
	unique_ptr<QuackMessage> Exchange(const QuackEncodedRequest &request, const shared_ptr<Logger> &logger);

	//! Resolve the effective client_id for a new connection
	static string ResolveClientId(ClientContext &context, optional_ptr<const Value> explicit_value);
	//! Resolve the requested heartbeat lease timeout for a new connection
	static idx_t ResolveHeartbeatTimeout(ClientContext &context, optional_ptr<const Value> explicit_value);

	//! Throw unless `client_id` is either empty ("no client_id") or >= 4 characters
	static void ValidateClientId(const string &client_id);
	//! Heartbeat leases must have a positive timeout.
	static void ValidateHeartbeatTimeout(idx_t heartbeat_timeout_seconds);

private:
	//! Write a request and its response to the Quack log.
	void LogRequest(Logger &logger, const QuackMessage &request, const QuackMessage &response, int64_t duration_ms);

private:
	DatabaseInstance &db;
	QuackClientEndpoint endpoint;
	unique_ptr<QuackTransport> transport;
};

//! A request that is serialized before it is sent: built on a thread that has a context, sent from one that has
//! none. Nothing changes it after that, so sending it again sends the same bytes.
struct QuackEncodedRequest {
	//! What the bytes say, for the Quack log. Not serialized again.
	shared_ptr<const QuackMessage> message;
	shared_ptr<MemoryStream> payload;
	//! Where the request starts in the payload, and how long it is.
	idx_t body_start = 0;
	idx_t body_size = 0;
	//! How long it waits for the server, see the constants in QuackClient.
	idx_t timeout_seconds = QuackClient::REQUEST_TIMEOUT_SECONDS;
};

//! Gives a leased client back to its connection, and keeps that connection alive until then.
struct ReturnLeasedClient {
	shared_ptr<const QuackClientConnection> connection;

	void operator()(QuackClient *client) const;
};

//! What the server still has to hear about a session. A later one makes the ones before it needless
enum class QuackSessionMessage : uint8_t {
	NONE,
	//! A query was left before its end
	CANCEL,
	//! The session can still be inside of a transaction that has ended for the client
	ROLLBACK,
	//! No statement follows
	DISCONNECT
};

//! A session on the server. It outlives its connection until the server has heard of its end
struct QuackClientSession {
	explicit QuackClientSession(string connection_id_p) : connection_id(std::move(connection_id_p)) {
	}

	const string connection_id;
	atomic<QuackSessionMessage> pending {QuackSessionMessage::NONE};
	//! The query that a pending CANCEL names
	hugeint_t cancelled_query {0, 0};
	//! Held to change these, and while the pending message is on its way
	mutex lock;
};

//! The clients and the sessions of an attachment. A client is not bound to a session, so all connections share them,
//! and one thread sends the heartbeats of all sessions. Every response passes here, so this is where it is decided
//! what one means for the server.
class QuackClientCache {
public:
	QuackClientCache(ClientContext &context, const QuackClientEndpoint &endpoint_p);
	~QuackClientCache();

	//! Where and how the clients reach their server.
	const QuackClientEndpoint &Endpoint() const {
		return endpoint;
	}
	//! Throws once the server has told us its database is gone (see server_invalidated).
	void VerifyServer() const;

	//! Take out a cached client, or a new one if there is none. A new one needs the settings of a context, so without
	//! a context the result can be null.
	unique_ptr<QuackClient> TakeClient(optional_ptr<ClientContext> context);
	//! Put a client in the cache, or drop it when the cache is full.
	void StoreClient(unique_ptr<QuackClient> client);
	//! Send a request over a client that was taken out. An error of the server is an answer like any other.
	unique_ptr<QuackMessage> Exchange(QuackClient &client, const QuackEncodedRequest &request,
	                                  const shared_ptr<Logger> &logger);
	//! Take a client out for a single message.
	unique_ptr<QuackMessage> Send(optional_ptr<ClientContext> context, unique_ptr<QuackMessage> message,
	                              idx_t timeout_seconds);

	void AddSession(shared_ptr<QuackClientSession> session);
	bool HasSession(const string &connection_id);
	void StartHeartbeat(ClientContext &context, idx_t heartbeat_timeout_seconds);

	//! The next request of the attachment brings this message to the server
	void SetPending(QuackClientSession &session, QuackSessionMessage message, hugeint_t query_uuid = {0, 0});
	//! Try it now, unless the server did not answer the last time
	void Deliver(QuackClientSession &session, QuackSessionMessage message);
	//! Send the pending message of a session, if any. It waits like any other request when the next statement of the
	//! session needs it, that is with a context. The caller holds the lock of the session. Throws without an answer,
	//! returns the error of a server that refuses the ROLLBACK
	ErrorData SendPending(QuackClient &client, QuackClientSession &session, optional_ptr<ClientContext> context);
	//! Send the pending messages of all sessions, up to the first one without an answer
	void DeliverAll(QuackClient &client);
	//! Whether a session can have a pending message
	bool HasPending() const {
		return has_pending;
	}

private:
	void SendHeartbeats();
	vector<shared_ptr<QuackClientSession>> GetSessions();
	//! False when the server does not answer
	bool TrySendPending(QuackClient &client, QuackClientSession &session);

	QuackClientEndpoint endpoint;
	mutex lock;
	//! The server's database is invalidated, so its connections are a dead end - fail fast on them. Reconnecting
	//! would be worse than useless: an invalidated server cannot run its authentication query either, so it
	//! rejects every reconnect with a misleading "Authentication failed".
	atomic<bool> server_invalidated {false};
	//! Bounds cached_clients: each cached client holds a persistent socket that pins a server
	//! connection slot, so an unbounded cache would let one attach starve the server's budget.
	idx_t max_clients_cached;
	vector<unique_ptr<QuackClient>> cached_clients;
	vector<shared_ptr<QuackClientSession>> sessions;
	atomic<bool> has_pending {false};
	//! False from a pending message without an answer until the server answers again
	atomic<bool> server_answers {true};

	//! Only for the heartbeats, and only used on their thread. A heartbeat must get through while statements have
	//! every pooled client checked out, and it must not take one from them.
	unique_ptr<QuackClient> heartbeat_client;
	QuackPeriodicWorker heartbeat;
};

//! The catalog of a server and the version that it was loaded for, see QuackCatalog::InvalidatedVersion
struct QuackSnapshot {
	shared_ptr<QuackSchemaSet> schemas;
	//! Not set when the catalog has to be loaded again
	optional_idx version;
	//! Loaded inside of a transaction, which does not see every change
	bool in_transaction = false;
};

//! A session on a Quack server, and what the client knows about its state.
class QuackClientConnection : public enable_shared_from_this<QuackClientConnection> {
public:
	QuackClientConnection(shared_ptr<QuackClientCache> clients_p, string connection_id_p);
	~QuackClientConnection();

	//! Connects to a resolved endpoint; see QuackClientEndpoint::Resolve for where it and the token come from.
	static shared_ptr<QuackClientConnection> Connect(ClientContext &context, const QuackClientEndpoint &endpoint,
	                                                 string token, string client_id, idx_t heartbeat_timeout_seconds);
	//! Opens another session for the same client. The server knows it by this one, so it does not log in again.
	shared_ptr<QuackClientConnection> OpenSession(ClientContext &context, string token, string client_id,
	                                              idx_t heartbeat_timeout_seconds) const;
	//! Whether this is one of the sessions of the same client, and the server has not closed it yet
	bool HasSession(const string &connection_id) const {
		return clients->HasSession(connection_id);
	}

	//! Stop a query on the server. Without an answer the query counts as left
	void CancelQuery(hugeint_t query_uuid) const;
	//! Leave a query before its end. The next request of the attachment cancels it
	void LeaveQuery(hugeint_t query_uuid) const;

	const string &ConnectionId() const {
		return session->connection_id;
	}
	//! Where and how this connection reaches its server.
	const QuackClientEndpoint &Endpoint() const {
		return clients->Endpoint();
	}

	//! Check out a client: a cached one, or a new one if there is none. It goes back when the result is destroyed.
	//! Until then its requests log under the query of `context`.
	//! Throws once the server has told us its database is gone, or when the pending message of the session fails.
	QuackLeasedClient Checkout(ClientContext &context) const;

	//! Whether a query that was sent as written has made settings or temporary tables in the session
	bool HasSettings() const {
		return has_settings;
	}
	void SetHasSettings() {
		has_settings = true;
	}
	//! The session can hold something that the client does not track
	void SetKeepsState() {
		keeps_state = true;
	}
	//! Whether the session can be inside of a transaction
	bool InTransaction() const {
		return in_transaction;
	}
	void SetInTransaction(bool in_transaction_p) {
		in_transaction = in_transaction_p;
		runs_transaction = false;
	}
	//! Whether reads go on in its transaction, known since the last statement that can have ended it
	bool RunsTransaction() const {
		return runs_transaction;
	}
	void SetRunsTransaction() {
		runs_transaction = true;
	}
	//! Whether the next statement runs in a session that is like a new one
	bool IsClean() const {
		return !keeps_state && !in_transaction;
	}
	//! Whether the session can serve another client context. A clean one can still run the COMMIT of its transaction
	bool IsFree() const {
		return IsClean() && !has_transaction && session->pending == QuackSessionMessage::NONE;
	}
	//! Roll back a transaction that the session can have and that nobody ends any more
	void EndTransaction();
	//! Whether a transaction of an attached database runs its statements over this connection
	bool HasTransaction() const {
		return has_transaction;
	}
	void SetHasTransaction(bool has_transaction_p) {
		has_transaction = has_transaction_p;
	}
	//! The catalog of a session that can see another one than the rest, e.g. in a transaction begun by hand. Empty for
	//! a clean one
	QuackSnapshot GetSnapshot() const;
	void SetSnapshot(QuackSnapshot snapshot_p);
	//! Whether the session changed the catalog, and others can see that only after a transaction begun by hand
	bool ChangedCatalog() const {
		return changed_catalog;
	}
	void SetChangedCatalog(bool changed_catalog_p) {
		changed_catalog = changed_catalog_p;
	}

private:
	friend class QuackLeasedClient;
	friend struct ReturnLeasedClient;

	static shared_ptr<QuackClientConnection> Connect(ClientContext &context, shared_ptr<QuackClientCache> clients,
	                                                 string token, string client_id, idx_t heartbeat_timeout_seconds,
	                                                 string known_session);

	//! Send a request of this session over one of its clients. Throws the error if the server answers with one.
	template <class TARGET>
	unique_ptr<TARGET> Request(QuackClient &client, const QuackEncodedRequest &request,
	                           const shared_ptr<Logger> &logger) const {
		return ExpectResponse<TARGET>(clients->Exchange(client, request, logger));
	}

	template <class TARGET>
	static unique_ptr<TARGET> ExpectResponse(unique_ptr<QuackMessage> response) {
		if (response->Type() != TARGET::TYPE) {
			ThrowUnexpectedResponse(*response, TARGET::TYPE);
		}
		return unique_ptr_cast<QuackMessage, TARGET>(std::move(response));
	}
	//! Throws the error the server answered with, or says that the response is of the wrong type.
	[[noreturn]] static void ThrowUnexpectedResponse(const QuackMessage &response, MessageType expected);

	shared_ptr<QuackClientCache> clients;
	shared_ptr<QuackClientSession> session;
	atomic<bool> has_settings {false};
	atomic<bool> keeps_state {false};
	atomic<bool> in_transaction {false};
	atomic<bool> runs_transaction {false};
	atomic<bool> has_transaction {false};
	atomic<bool> changed_catalog {false};
	mutable mutex snapshot_lock;
	QuackSnapshot snapshot;
};

//! A client that is checked out from a connection for a query: what that query sends its requests with. Destroying
//! it gives the client back.
class QuackLeasedClient {
public:
	//! Holds no client, like one that is moved from.
	QuackLeasedClient() = default;
	QuackLeasedClient(unique_ptr<QuackClient> client, shared_ptr<const QuackClientConnection> connection,
	                  shared_ptr<Logger> logger);

	//! Send a request and wait for the response. Throws the error if the server answers with one.
	template <class TARGET>
	unique_ptr<TARGET> Request(ClientContext &context, unique_ptr<QuackMessage> message,
	                           idx_t timeout_seconds = QuackClient::REQUEST_TIMEOUT_SECONDS) {
		return Request<TARGET>(QuackClient::Encode(context, std::move(message), timeout_seconds));
	}
	//! The same for a request that is already encoded. Needs no context, so an ASYNC-pool thread can call it.
	template <class TARGET>
	unique_ptr<TARGET> Request(const QuackEncodedRequest &request) {
		auto &leased = *client;
		return client.get_deleter().connection->Request<TARGET>(leased, request, logger);
	}

private:
	friend class QuackClientConnection;

	unique_ptr<QuackClient, ReturnLeasedClient> client;
	//! That of the query. A pool thread has no context to take it from.
	shared_ptr<Logger> logger;
};

} // namespace duckdb
