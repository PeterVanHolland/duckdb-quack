#include "duckdb/common/types/value.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

#include "client/quack_http_util_transport.hpp"
#include "client/quack_pinned_transport.hpp"
#include "quack_client.hpp"

#include <algorithm>

namespace duckdb {

static milliseconds HeartbeatInterval(idx_t heartbeat_timeout_seconds, RandomEngine &random) {
	auto interval_ms = heartbeat_timeout_seconds * 1000 / 3;
	return milliseconds(static_cast<int64_t>(interval_ms * random.NextRandom(0.8, 1.2)));
}

void QuackClientConnection::CancelQuery(hugeint_t query_uuid) const {
	try {
		clients->Send(nullptr, make_uniq<CancelRequestMessage>(ConnectionId(), query_uuid),
		              QuackClient::CONTROL_TIMEOUT_SECONDS);
	} catch (...) {
		// the server may already be gone, or the query takes longer to stop
		LeaveQuery(query_uuid);
	}
}

void QuackClientConnection::LeaveQuery(hugeint_t query_uuid) const {
	clients->SetPending(*session, QuackSessionMessage::CANCEL, query_uuid);
}

QuackClient::QuackClient(DatabaseInstance &db_p, const QuackClientEndpoint &endpoint_p,
                         unique_ptr<QuackTransport> transport_p)
    : db(db_p), endpoint(endpoint_p), transport(std::move(transport_p)) {
	D_ASSERT(transport);
}

QuackClient::~QuackClient() {
}

optional_idx QuackActiveClientQueryId(ClientContext &context) {
	if (!context.transaction.HasActiveTransaction()) {
		return optional_idx();
	}
	auto raw_query_id = context.transaction.GetActiveQuery();
	if (raw_query_id == DConstants::INVALID_INDEX) {
		return optional_idx();
	}
	return optional_idx(raw_query_id);
}

QuackEncodedRequest QuackClient::Encode(optional_ptr<ClientContext> context, unique_ptr<QuackMessage> message,
                                        idx_t timeout_seconds) {
	D_ASSERT(message);
	if (context) {
		// Inject client_query_id from the active query so client and server logs correlate.
		auto client_query_id = QuackActiveClientQueryId(*context);
		if (client_query_id.IsValid()) {
			message->SetClientQueryId(client_query_id);
		}
	}
	QuackEncodedRequest result;
	result.payload = make_shared_ptr<MemoryStream>();
	message->ToMemoryStream(*result.payload);
	result.body_size = result.payload->GetPosition();
	result.message = std::move(message);
	result.timeout_seconds = timeout_seconds;
	return result;
}

void QuackClient::LogRequest(Logger &logger, const QuackMessage &request, const QuackMessage &response,
                             int64_t duration_ms) {
	if (!logger.ShouldLog(QuackLogType::NAME, QuackLogType::LEVEL)) {
		return;
	}
	string error;
	if (response.Type() == MessageType::ERROR_RESPONSE) {
		error = response.Cast<ErrorResponse>().ErrorMessage();
	}
	// client_id_hash and client_address are server-side fields, so they are empty here.
	auto msg = QuackLogType::ConstructLogMessage(request.Type(), request.ConnectionId(), string(),
	                                             request.ClientQueryId(), request.LoggableQuery(), endpoint.HttpUrl(),
	                                             duration_ms, response.Type(), error, string());
	logger.WriteLog(QuackLogType::NAME, QuackLogType::LEVEL, msg);
}

unique_ptr<QuackMessage> QuackClient::Exchange(const QuackEncodedRequest &request, const shared_ptr<Logger> &logger) {
	D_ASSERT(request.message && request.payload);
	auto &message = *request.message;
	auto data = request.payload->GetData() + request.body_start;

	auto start_time = QuackNowMillis();
	auto response_body = transport->Post({data, request.body_size, logger, request.timeout_seconds});
	auto duration_ms = QuackNowMillis() - start_time;

	MemoryStream read_stream((data_ptr_t)response_body.data(), response_body.size());
	auto response = QuackMessage::FromMemoryStream(read_stream);
	LogRequest(logger ? *logger : Logger::Get(db), message, *response, duration_ms);
	return response;
}

unique_ptr<QuackClient> QuackClient::Create(ClientContext &context, const QuackClientEndpoint &endpoint) {
	auto &db = *context.db;
	if (!endpoint.SslFingerprint().empty()) {
		// pinned: our own TLS client, nothing from httpfs is involved
		return make_uniq<QuackClient>(db, endpoint, make_uniq<QuackPinnedTransport>(db, endpoint));
	}
	ExtensionHelper::AutoLoadExtension(db, "httpfs");
	if (!db.ExtensionIsLoaded("httpfs")) {
		throw MissingExtensionException("The quack extension requires the httpfs extension to be loaded!");
	}

	return make_uniq<QuackClient>(db, endpoint, make_uniq<QuackHttpUtilTransport>(context, endpoint));
}

QuackClientCache::QuackClientCache(ClientContext &context, const QuackClientEndpoint &endpoint_p)
    : endpoint(endpoint_p),
      // Cache at most one client per async send slot: pending SEND_DATA tasks can check out far more
      // clients than ever POST concurrently, and each cached client pins a server connection slot.
      max_clients_cached(MaxValue<idx_t>(1, (idx_t)TaskScheduler::GetScheduler(context).NumberOfAsyncThreads())) {
}

void QuackClientCache::VerifyServer() const {
	if (server_invalidated) {
		throw InvalidInputException(
		    "The Quack server at %s invalidated its database, so this attached database is gone with it. The "
		    "server has to be restarted; DETACH and ATTACH again to use it afterwards.",
		    endpoint.Address().ToString());
	}
}

unique_ptr<QuackClient> QuackClientCache::TakeClient(optional_ptr<ClientContext> context) {
	{
		lock_guard<mutex> guard(lock);
		if (!cached_clients.empty()) {
			auto client = std::move(cached_clients.back());
			cached_clients.pop_back();
			return client;
		}
	}
	return context ? QuackClient::Create(*context, endpoint) : nullptr;
}

void QuackClientCache::StoreClient(unique_ptr<QuackClient> client) {
	lock_guard<mutex> guard(lock);
	if (cached_clients.size() >= max_clients_cached) {
		// Beyond the cap, drop the client: destroying it closes its persistent socket, freeing the
		// server-side connection slot instead of retaining an idle keep-alive the server must carry.
		return;
	}
	cached_clients.push_back(std::move(client));
}

unique_ptr<QuackMessage> QuackClientCache::Exchange(QuackClient &client, const QuackEncodedRequest &request,
                                                    const shared_ptr<Logger> &logger) {
	auto response = client.Exchange(request, logger);
	server_answers = true;
	if (response->Type() == MessageType::ERROR_RESPONSE && response->Cast<ErrorResponse>().MustInvalidate()) {
		server_invalidated = true;
	}
	return response;
}

unique_ptr<QuackMessage> QuackClientCache::Send(optional_ptr<ClientContext> context, unique_ptr<QuackMessage> message,
                                                idx_t timeout_seconds) {
	auto client = TakeClient(context);
	if (!client) {
		throw IOException("Other requests use all connections to %s", endpoint.Address().ToString());
	}
	auto request = QuackClient::Encode(context, std::move(message), timeout_seconds);
	unique_ptr<QuackMessage> response;
	try {
		response = Exchange(*client, request, context ? context->GetContext().GetLoggerPtr() : nullptr);
	} catch (...) {
		// it connects again for its next request
		StoreClient(std::move(client));
		throw;
	}
	StoreClient(std::move(client));
	return response;
}

void QuackClientCache::AddSession(shared_ptr<QuackClientSession> session) {
	lock_guard<mutex> guard(lock);
	sessions.push_back(std::move(session));
}

vector<shared_ptr<QuackClientSession>> QuackClientCache::GetSessions() {
	lock_guard<mutex> guard(lock);
	return sessions;
}

bool QuackClientCache::HasSession(const string &connection_id) {
	auto current_sessions = GetSessions();
	return std::any_of(
	    current_sessions.begin(), current_sessions.end(),
	    [&](const shared_ptr<QuackClientSession> &session) { return session->connection_id == connection_id; });
}

void QuackClientCache::StartHeartbeat(ClientContext &context, idx_t heartbeat_timeout_seconds) {
	// made here, for the context that connects: the thread that sends the heartbeats has none
	heartbeat_client = QuackClient::Create(context, endpoint);
	auto random = make_shared_ptr<RandomEngine>();
	heartbeat.Start(
	    [heartbeat_timeout_seconds, random] { return HeartbeatInterval(heartbeat_timeout_seconds, *random); },
	    [this] { SendHeartbeats(); });
}

//! A failed attempt is not terminal: the worker swallows the throw and retries next interval.
void QuackClientCache::SendHeartbeats() {
	// one is enough, but an older server has a lease for each session
	for (auto &session : GetSessions()) {
		auto request = QuackClient::Encode(nullptr, make_uniq<HeartbeatRequestMessage>(session->connection_id),
		                                   QuackClient::CONTROL_TIMEOUT_SECONDS);
		Exchange(*heartbeat_client, request, nullptr);
	}
}

void QuackClientCache::SetPending(QuackClientSession &session, QuackSessionMessage message, hugeint_t query_uuid) {
	lock_guard<mutex> guard(session.lock);
	if (message >= session.pending) {
		session.pending = message;
		session.cancelled_query = query_uuid;
	}
	has_pending = true;
}

void QuackClientCache::Deliver(QuackClientSession &session, QuackSessionMessage message) {
	SetPending(session, message);
	auto client = server_answers ? TakeClient(nullptr) : nullptr;
	if (client) {
		{
			lock_guard<mutex> guard(session.lock);
			TrySendPending(*client, session);
		}
		StoreClient(std::move(client));
	}
}

ErrorData QuackClientCache::SendPending(QuackClient &client, QuackClientSession &session,
                                        optional_ptr<ClientContext> context) {
	auto pending = session.pending.load();
	unique_ptr<QuackMessage> message;
	switch (pending) {
	case QuackSessionMessage::CANCEL:
		message = make_uniq<CancelRequestMessage>(session.connection_id, session.cancelled_query);
		break;
	case QuackSessionMessage::ROLLBACK:
		message = make_uniq<PrepareRequestMessage>(session.connection_id, "ROLLBACK", 0);
		break;
	case QuackSessionMessage::DISCONNECT:
		message = make_uniq<DisconnectMessage>(session.connection_id);
		break;
	default:
		// another thread was faster
		return ErrorData();
	}
	auto timeout_seconds = context ? QuackClient::REQUEST_TIMEOUT_SECONDS : QuackClient::TEARDOWN_TIMEOUT_SECONDS;
	auto response = Exchange(client, QuackClient::Encode(context, std::move(message), timeout_seconds),
	                         context ? context->GetContext().GetLoggerPtr() : nullptr);
	if (pending == QuackSessionMessage::ROLLBACK && response->Type() == MessageType::ERROR_RESPONSE) {
		auto error = response->Cast<ErrorResponse>().Error();
		// this type tells that there was no transaction
		if (error.Type() != ExceptionType::TRANSACTION) {
			return error;
		}
	}
	session.pending = QuackSessionMessage::NONE;
	if (pending == QuackSessionMessage::DISCONNECT) {
		lock_guard<mutex> guard(lock);
		auto is_closed = [&](const shared_ptr<QuackClientSession> &entry) {
			return entry.get() == &session;
		};
		sessions.erase(std::remove_if(sessions.begin(), sessions.end(), is_closed), sessions.end());
	}
	return ErrorData();
}

bool QuackClientCache::TrySendPending(QuackClient &client, QuackClientSession &session) {
	try {
		SendPending(client, session, nullptr);
	} catch (...) {
		// neither a destructor nor a request of another session fails with this
		server_answers = false;
		has_pending = true;
		return false;
	}
	return true;
}

void QuackClientCache::DeliverAll(QuackClient &client) {
	has_pending = false;
	for (auto &session : GetSessions()) {
		if (session->pending == QuackSessionMessage::NONE) {
			continue;
		}
		unique_lock<mutex> session_guard(session->lock, std::try_to_lock);
		if (!session_guard.owns_lock()) {
			// a statement of that session sends it already, this one must not wait for the answer
			has_pending = true;
			continue;
		}
		if (!TrySendPending(client, *session)) {
			// the others come first the next time
			lock_guard<mutex> guard(lock);
			auto entry = std::find(sessions.begin(), sessions.end(), session);
			if (entry != sessions.end()) {
				std::rotate(entry, entry + 1, sessions.end());
			}
			return;
		}
	}
}

QuackClientCache::~QuackClientCache() {
	heartbeat.Stop();
	// no request follows that would bring these messages to the server
	auto client = TakeClient(nullptr);
	if (client) {
		DeliverAll(*client);
	}
}

QuackClientConnection::QuackClientConnection(shared_ptr<QuackClientCache> clients_p, string connection_id_p)
    : clients(std::move(clients_p)), session(make_shared_ptr<QuackClientSession>(std::move(connection_id_p))) {
	clients->AddSession(session);
}

QuackClientConnection::~QuackClientConnection() {
	if (clients.use_count() == 1) {
		// the clients end here too, and that is their last attempt
		clients->SetPending(*session, QuackSessionMessage::DISCONNECT);
	} else {
		clients->Deliver(*session, QuackSessionMessage::DISCONNECT);
	}
}

QuackSnapshot QuackClientConnection::GetSnapshot() const {
	if (IsClean()) {
		return QuackSnapshot();
	}
	lock_guard<mutex> guard(snapshot_lock);
	return snapshot;
}

void QuackClientConnection::SetSnapshot(QuackSnapshot snapshot_p) {
	lock_guard<mutex> guard(snapshot_lock);
	snapshot = std::move(snapshot_p);
}

void QuackClientConnection::EndTransaction() {
	// the next statement comes behind the ROLLBACK
	in_transaction = false;
	changed_catalog = false;
	clients->Deliver(*session, QuackSessionMessage::ROLLBACK);
}

void QuackClient::ValidateClientId(const string &client_id) {
	// An empty client_id means "no client_id" (opt-out); anything non-empty must carry a little entropy,
	// mirroring the >= 4 minimum the server enforces on its token.
	if (!client_id.empty() && client_id.size() < 4) {
		throw InvalidInputException("client_id must be at least 4 characters long");
	}
}

string QuackClient::ResolveClientId(ClientContext &context, optional_ptr<const Value> explicit_value) {
	if (explicit_value) {
		if (explicit_value->IsNull()) {
			throw InvalidInputException("client_id cannot be null");
		}
		return explicit_value->GetValue<string>();
	}
	// No explicit value -> fall back to the precomputed default (set from $QUACK_CLIENT_ID or a random
	// per-instance id at load time). An empty setting means the deployment opted out of a default.
	Value setting_val;
	if (context.TryGetCurrentSetting("quack_default_client_id", setting_val) && !setting_val.IsNull()) {
		return setting_val.GetValue<string>();
	}
	return string();
}

void QuackClient::ValidateHeartbeatTimeout(idx_t heartbeat_timeout_seconds) {
	if (heartbeat_timeout_seconds == 0) {
		throw InvalidInputException("heartbeat_timeout must be greater than zero");
	}
	if (heartbeat_timeout_seconds > MAX_HEARTBEAT_TIMEOUT_SECONDS) {
		throw InvalidInputException("heartbeat_timeout is too large");
	}
}

idx_t QuackClient::ResolveHeartbeatTimeout(ClientContext &context, optional_ptr<const Value> explicit_value) {
	Value timeout_value;
	if (explicit_value) {
		if (explicit_value->IsNull()) {
			throw InvalidInputException("heartbeat_timeout cannot be null");
		}
		timeout_value = *explicit_value;
	} else if (!context.TryGetCurrentSetting("quack_default_heartbeat_timeout", timeout_value) ||
	           timeout_value.IsNull()) {
		throw InternalException("quack_default_heartbeat_timeout is not registered");
	}
	auto timeout_seconds = timeout_value.GetValue<idx_t>();
	ValidateHeartbeatTimeout(timeout_seconds);
	return timeout_seconds;
}

shared_ptr<QuackClientConnection> QuackClientConnection::Connect(ClientContext &context,
                                                                 const QuackClientEndpoint &endpoint, string token,
                                                                 string client_id, idx_t heartbeat_timeout_seconds) {
	auto clients = make_shared_ptr<QuackClientCache>(context, endpoint);
	return Connect(context, std::move(clients), std::move(token), std::move(client_id), heartbeat_timeout_seconds,
	               string());
}

shared_ptr<QuackClientConnection> QuackClientConnection::OpenSession(ClientContext &context, string token,
                                                                     string client_id,
                                                                     idx_t heartbeat_timeout_seconds) const {
	clients->VerifyServer();
	return Connect(context, clients, std::move(token), std::move(client_id), heartbeat_timeout_seconds, ConnectionId());
}

shared_ptr<QuackClientConnection> QuackClientConnection::Connect(ClientContext &context,
                                                                 shared_ptr<QuackClientCache> clients, string token,
                                                                 string client_id, idx_t heartbeat_timeout_seconds,
                                                                 string known_session) {
	// Single choke point for every connection path (ATTACH + quack_query), so a malformed client_id is
	// rejected here regardless of where it came from.
	QuackClient::ValidateClientId(client_id);
	QuackClient::ValidateHeartbeatTimeout(heartbeat_timeout_seconds);
	if (token.empty()) {
		throw InvalidInputException("Could not find a Quack authentication token");
	}

	// submit the connection request
	auto is_login = known_session.empty();
	auto connection_request = make_uniq<ConnectionRequestMessage>(token, std::move(client_id),
	                                                              heartbeat_timeout_seconds, std::move(known_session));
	auto connection_request_response = ExpectResponse<ConnectionResponseMessage>(
	    clients->Send(context, std::move(connection_request), QuackClient::CONNECTION_TIMEOUT_SECONDS));
	// Validate the server's selected protocol version before trusting the connection (client speaks QUACK_VERSION).
	if (connection_request_response->QuackVersion() != QUACK_VERSION) {
		throw IOException("Incompatible Quack protocol version: server uses %llu, client supports %llu",
		                  connection_request_response->QuackVersion(), QUACK_VERSION);
	}
	auto accepted_heartbeat_timeout_seconds = connection_request_response->HeartbeatTimeoutSeconds();
	QuackClient::ValidateHeartbeatTimeout(accepted_heartbeat_timeout_seconds);
	// success! we got a connection id
	auto connection = make_shared_ptr<QuackClientConnection>(clients, connection_request_response->ConnectionId());
	if (is_login) {
		clients->StartHeartbeat(context, accepted_heartbeat_timeout_seconds);
	}
	return connection;
}

QuackLeasedClient QuackClientConnection::Checkout(ClientContext &context) const {
	clients->VerifyServer();
	QuackLeasedClient result(clients->TakeClient(context), shared_from_this(), context.GetContext().GetLoggerPtr());
	if (session->pending != QuackSessionMessage::NONE) {
		lock_guard<mutex> guard(session->lock);
		auto error = clients->SendPending(*result.client, *session, context);
		if (error.HasError()) {
			error.Throw();
		}
	}
	if (clients->HasPending()) {
		// e.g. the rows that a lost ROLLBACK keeps locked are in the way of this request
		clients->DeliverAll(*result.client);
	}
	return result;
}

void QuackClientConnection::ThrowUnexpectedResponse(const QuackMessage &response, MessageType expected) {
	if (response.Type() != MessageType::ERROR_RESPONSE) {
		throw IOException("Expected %s message, got %s instead", MessageTypeToString(expected),
		                  MessageTypeToString(response.Type()));
	}
	response.Cast<ErrorResponse>().Error().Throw();
}

QuackLeasedClient::QuackLeasedClient(unique_ptr<QuackClient> client_p,
                                     shared_ptr<const QuackClientConnection> connection_p, shared_ptr<Logger> logger_p)
    : client(client_p.release(), ReturnLeasedClient {std::move(connection_p)}), logger(std::move(logger_p)) {
}

void ReturnLeasedClient::operator()(QuackClient *client) const {
	connection->clients->StoreClient(unique_ptr<QuackClient>(client));
}

} // namespace duckdb
