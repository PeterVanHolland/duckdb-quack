#include "duckdb/function/table_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/filter/conjunction_filter.hpp"
#include "duckdb/planner/table_filter.hpp"

#include "quack_scan.hpp"
#include "quack_client.hpp"
#include "quack_fetch_ahead.hpp"
#include "storage/quack_catalog.hpp"
#include "storage/quack_table.hpp"
#include "storage/quack_transaction.hpp"

#include <exception>
#include <queue>
namespace duckdb {

//! A longer query is checked only up to here for what it leaves in the session
static constexpr idx_t MAX_CHECKED_QUERY_SIZE = 65536;

static unique_ptr<FunctionData> QuackScanBind(ClientContext &context, TableFunctionBindInput &input,
                                              vector<LogicalType> &return_types, vector<Identifier> &names) {
	// Set logging to be pretty verbose (everything except message payloads)
	if (input.inputs.empty()) {
		throw InternalException("No input to quack scan?");
	}
	if (input.inputs[0].IsNull() || input.inputs[1].IsNull()) {
		throw BinderException("quack_query URI and query parameters cannot be NULL");
	}

	auto query = input.inputs[1].GetValue<string>();
	QuackAddress address(input.inputs[0].GetValue<string>());

	QuackClientParameters parameters;
	for (auto &[name, value] : input.named_parameters) {
		parameters.ParseOption(name, value);
	}
	string token;
	auto endpoint = QuackClientEndpoint::Resolve(context, address, parameters, token);

	auto bind_data = make_uniq<QuackScanBindData>();
	auto client_id_entry = input.named_parameters.find("client_id");
	auto client_id = QuackClient::ResolveClientId(
	    context, client_id_entry != input.named_parameters.end() ? &client_id_entry->second : nullptr);
	auto heartbeat_timeout_entry = input.named_parameters.find("heartbeat_timeout");
	auto heartbeat_timeout = QuackClient::ResolveHeartbeatTimeout(
	    context, heartbeat_timeout_entry != input.named_parameters.end() ? &heartbeat_timeout_entry->second : nullptr);
	bind_data->client_connection =
	    QuackClientConnection::Connect(context, endpoint, token, std::move(client_id), heartbeat_timeout);
	auto &client_connection = *bind_data->client_connection;

	auto client = client_connection.Checkout(context);

	bind_data->query_uuid = UUID::GenerateRandomUUID();
	auto bind_response = client.Request<PrepareResponseMessage>(
	    context, make_uniq<PrepareRequestMessage>(client_connection.ConnectionId(), query, bind_data->query_uuid));

	return_types = bind_response->Types();
	for (auto &col_name : bind_response->Names()) {
		names.push_back(Identifier(col_name));
	}
	// the remote query may produce duplicate column names (e.g. SELECT 1 AS x, 2 AS x) - a table
	// function binding requires unique names, so rename the repeats (x, x_1, ...). Columns are
	// referenced positionally everywhere below, so this is purely the name we expose to the binder.
	QueryResult::DeduplicateColumns(names);

	bind_data->results = std::move(bind_response->MutableResults());
	bind_data->needs_more_fetch = bind_response->NeedsMoreFetch();
	bind_data->query_uuid = bind_response->QueryUUID();

	return bind_data;
}

//! What a query does to the session that runs it
struct QuackSessionChanges {
	//! It changes a setting or creates a temporary table
	bool has_settings = false;
	//! It can leave something in the session that the client does not track
	bool keeps_state = false;
	bool has_transaction_statement = false;
	//! The session can be inside of a transaction afterwards
	bool leaves_transaction = false;
	//! It is inside of one for sure once the query has succeeded
	bool runs_transaction = false;
	//! The session leaves a transaction or joins another one, so it can see another catalog
	bool ends_transaction = false;
	bool joins_transaction = false;
};

//! The word or quoted name that starts at this position in lower case, or another character
static string GetWord(const string &text, idx_t start) {
	auto is_word = [&](idx_t pos) {
		return pos < text.size() && (StringUtil::CharacterIsAlphaNumeric(text[pos]) || text[pos] == '_');
	};
	if ((text[start] == '"' || text[start] == '`') && is_word(start + 1)) {
		start++;
	}
	auto end = start + 1;
	while (is_word(start) && is_word(end)) {
		end++;
	}
	return StringUtil::Lower(text.substr(start, end - start));
}

static QuackSessionChanges GetSessionChanges(const string &query, bool is_written_by_user) {
	QuackSessionChanges result;
	auto text = Parser::NormalizeSQLString(query);
	bool is_cut = text.size() > MAX_CHECKED_QUERY_SIZE;
	bool has_rest = false;
	if (is_cut) {
		auto checked_size = MinValue<idx_t>(text.rfind(' ', MAX_CHECKED_QUERY_SIZE), text.size());
		auto separator = text.find(';', checked_size);
		has_rest = text.find_first_not_of("; \t\r\n", separator) != string::npos;
		text.resize(checked_size);
	}
	// a SELECT with one of these functions changes a setting
	static const unordered_set<string> setting_functions {"setseed", "enable_profiling", "disable_profiling"};
	// a SELECT with one of these functions can change the session or run another text
	static const unordered_set<string> session_functions {"add_grammar_extension", "remove_grammar_extension",
	                                                      "share_transaction",     "query",
	                                                      "quack_query_by_name",   "json_execute_serialized_sql"};
	static const unordered_set<string> harmless_statements {
	    "select", "from",   "with",     "values", "table",  "describe", "desc", "show",   "summarize",
	    "insert", "update", "truncate", "merge",  "delete", "alter",    "drop", "create", "comment"};
	static const unordered_set<string> setting_statements {"pragma", "use", "$", "connect", "disconnect", "prepare"};
	static const unordered_set<string> explain_words {"explain", "analyze", "analyse"};
	idx_t option_depth = 0;
	bool is_explained = false;
	string first_word;
	string last_word;
	for (auto &token : Parser::Tokenize(text)) {
		if (token.type == SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT ||
		    token.type == SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT) {
			continue;
		}
		auto word = GetWord(text, token.start);
		bool is_bracket = word == "(" || word == ")";
		if (option_depth == 1 && last_word == "(" && (is_bracket || harmless_statements.count(word) > 0)) {
			// the brackets behind the EXPLAIN hold its statement
			option_depth = 0;
		}
		if (option_depth > 0 || (first_word.empty() && word == "(" && explain_words.count(last_word) > 0)) {
			// the options of an EXPLAIN stand in front of its statement
			option_depth += word == "(";
			option_depth -= word == ")";
		} else if (word == ";") {
			first_word.clear();
			is_explained = false;
		} else if (first_word.empty() && explain_words.count(word) > 0) {
			is_explained = true;
		} else if (first_word.empty() && !is_bracket) {
			// the first word tells the type of a statement
			first_word = word;
			bool begins_transaction = word == "begin" || word == "start";
			if (begins_transaction || word == "join" || word == "commit" || word == "end" || word == "rollback" ||
			    word == "abort") {
				// only some forms of EXPLAIN run the statement
				result.has_transaction_statement = true;
				result.runs_transaction = (begins_transaction || word == "join") && !is_explained;
				result.leaves_transaction = result.runs_transaction || is_explained;
				result.ends_transaction = result.ends_transaction || !begins_transaction;
				result.joins_transaction = result.joins_transaction || word == "join";
			} else if (harmless_statements.count(word) == 0) {
				result.keeps_state = true;
				result.has_settings = result.has_settings || setting_statements.count(word) > 0;
				// the session goes on in another server, which can have a transaction for it
				result.leaves_transaction = result.leaves_transaction || word == "connect" || word == "disconnect";
			}
		} else if (word == "(") {
			result.has_settings = result.has_settings || setting_functions.count(last_word) > 0;
			result.keeps_state = result.keeps_state || session_functions.count(last_word) > 0;
		} else if (first_word == "set" && last_word == "set") {
			result.has_settings = result.has_settings || word != "global";
		} else if (word == "pivot" || word == "pivot_wider" || StringUtil::Contains(word, "rejects")) {
			// they leave a temporary type, or a temporary table with the rejected rows
			result.keeps_state = true;
		} else if (first_word == "create" && (word == "temp" || word == "temporary")) {
			// anywhere else it can be an ordinary name
			result.has_settings = result.has_settings || last_word == "create" || last_word == "replace";
			result.keeps_state = true;
		}
		last_word = std::move(word);
	}
	if (is_cut && is_written_by_user) {
		result.keeps_state = true;
		if (has_rest || first_word.empty()) {
			// a statement begins behind the checked words
			result.leaves_transaction = true;
			result.ends_transaction = true;
			result.joins_transaction = true;
		}
	}
	result.keeps_state = result.keeps_state || result.has_settings;
	result.runs_transaction = result.runs_transaction && !result.keeps_state;
	return result;
}

static bool GetBooleanOption(const TableFunctionBindInput &input, const Identifier &name) {
	auto entry = input.named_parameters.find(name);
	if (entry == input.named_parameters.end()) {
		return false;
	}
	if (entry->second.IsNull()) {
		throw InvalidInputException("%s cannot be null", name.GetIdentifierName());
	}
	return BooleanValue::Get(entry->second);
}

static unique_ptr<FunctionData> QuackScanBindCatalogName(ClientContext &context, TableFunctionBindInput &input,
                                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	if (input.inputs[0].IsNull() || input.inputs[1].IsNull()) {
		throw BinderException("catalog_name and query parameters cannot be NULL");
	}
	auto use_transaction = GetBooleanOption(input, "use_transaction");
	auto use_explicit_transaction = GetBooleanOption(input, "use_explicit_transaction");
	auto refresh_catalog = GetBooleanOption(input, "refresh_catalog");

	auto &catalog = QuackCatalog::GetQuackCatalog(context, input.inputs[0]);
	if (use_transaction) {
		// start a transaction if "use_transaction" is specified
		auto &transaction = QuackTransaction::Get(context, catalog);
		transaction.ForceStart(context);
	} else if (use_explicit_transaction) {
		QuackTransaction::Get(context, catalog).StartForRead(context);
	}

	// TODO some of this stuff below is duplicated af
	auto query = input.inputs[1].GetValue<string>();
	auto changes = GetSessionChanges(query, !use_transaction);
	auto bind_data = make_uniq<QuackScanBindData>();
	bind_data->client_connection =
	    catalog.GetClientConnection(context, changes.has_settings || changes.has_transaction_statement);
	auto &connection = *bind_data->client_connection;
	catalog.UseSession(context, connection);
	auto client = connection.Checkout(context);
	bind_data->query_uuid = UUID::GenerateRandomUUID();
	if (changes.keeps_state || changes.leaves_transaction) {
		// from now on the session loads the catalog for itself
		connection.SetSnapshot(catalog.GetSnapshot(connection));
	}
	if (changes.has_settings) {
		connection.SetHasSettings();
	}
	if (changes.keeps_state) {
		connection.SetKeepsState();
	}
	if (changes.has_transaction_statement || changes.leaves_transaction) {
		connection.SetInTransaction(true);
	}
	unique_ptr<PrepareResponseMessage> bind_response;
	std::exception_ptr failure;
	try {
		bind_response = client.Request<PrepareResponseMessage>(
		    context, make_uniq<PrepareRequestMessage>(connection.ConnectionId(), query, bind_data->query_uuid));
		// with rows left the server can still run statements of the query
		bool is_finished = !bind_response->NeedsMoreFetch();
		if (is_finished && changes.runs_transaction) {
			connection.SetRunsTransaction();
		} else if (is_finished && changes.has_transaction_statement && !changes.leaves_transaction) {
			connection.SetInTransaction(false);
		}
	} catch (...) {
		failure = std::current_exception();
	}
	bool changes_catalog = refresh_catalog;
	if (refresh_catalog) {
		// the PREPARE has run the query, so our snapshot of the remote catalog is out of date
		catalog.MarkChanged(context);
	}
	if (changes.ends_transaction && catalog.InvalidateSession(context, connection, changes.joins_transaction)) {
		changes_catalog = true;
	}
	if (failure) {
		std::rethrow_exception(failure);
	}
	if (changes_catalog && bind_response->NeedsMoreFetch()) {
		// the statements behind the first rows still run
		bind_data->catalog_version = catalog.VersionCounter();
	}

	return_types = bind_response->Types();
	for (auto &col_name : bind_response->Names()) {
		names.push_back(Identifier(col_name));
	}
	QueryResult::DeduplicateColumns(names);

	// new stuff
	bind_data->results = std::move(bind_response->MutableResults());
	bind_data->needs_more_fetch = bind_response->NeedsMoreFetch();
	bind_data->query_uuid = bind_response->QueryUUID();
	return bind_data;
}

enum class ChunkResultPushdownType { REQUIRES_PUSHDOWN, PUSHDOWN_ALREADY_APPLIED };

class ChunkResult {
public:
	explicit ChunkResult(DataChunk &chunk_p, ChunkResultPushdownType pushdown_type_p) : pushdown_type(pushdown_type_p) {
		chunk = make_uniq<DataChunk>();
		chunk->InitializeEmpty(chunk_p.GetTypes());
		chunk->Reference(chunk_p);
	}
	DataChunk &Chunk() {
		return *chunk;
	}
	bool RequiresPushdown() const {
		return pushdown_type == ChunkResultPushdownType::REQUIRES_PUSHDOWN;
	}

private:
	unique_ptr<DataChunk> chunk;
	ChunkResultPushdownType pushdown_type;
};

struct QuackScanLocalState : public LocalTableFunctionState {
	explicit QuackScanLocalState() {
	}
	~QuackScanLocalState() override {
	}

	//! Claimed FETCH index of the batch currently being drained; surfaced via get_partition_data
	//! so order-preserving operators (CTAS, COPY TO) can run the scan in parallel without losing order.
	optional_idx current_batch_index;

	//! This thread's outstanding batch claim; persists across BLOCKED yields until the batch arrives.
	optional_idx fetch_claim;
	//! The stream ended below this thread's claim; no more batches for this thread.
	bool fetch_exhausted = false;
	//! This thread already reported its completion to the global scanner countdown.
	bool finish_reported = false;

	queue<ChunkResult> results;
	ColumnDataScanState scan_state;
};

struct QuackScanGlobalState : GlobalTableFunctionState {
	explicit QuackScanGlobalState(vector<ColumnIndex> column_ids_p, vector<idx_t> projection_id_p,
	                              vector<ChunkResult> results_p, bool needs_more_fetch_p, hugeint_t query_uuid_p,
	                              bool reconnects_enabled_p, ChunkResultPushdownType fetch_pushdown_type_p)
	    : max_threads(needs_more_fetch_p ? MAX_THREADS : 1), column_ids(std::move(column_ids_p)),
	      projection_ids(std::move(projection_id_p)), query_uuid(query_uuid_p),
	      reconnects_enabled(reconnects_enabled_p), fetch_pushdown_type(fetch_pushdown_type_p),
	      results(std::move(results_p)) {
	}
	idx_t MaxThreads() const override {
		return max_threads;
	}
	idx_t max_threads;
	vector<ColumnIndex> column_ids;
	vector<idx_t> projection_ids;
	hugeint_t query_uuid;
	//! FETCH read-ahead pipeline; set when the PREPARE response signals more batches to fetch.
	shared_ptr<QuackFetcher> fetcher;
	bool reconnects_enabled;
	//! How every chunk of this scan must be treated, initial batch and fetched continuations
	//! alike. Derived in QuackScanInitGlobal.
	ChunkResultPushdownType fetch_pushdown_type;
	//! Number of active scanners
	atomic<idx_t> active_scanners {0};
	atomic<bool> ack_sent {false};

	vector<ChunkResult> TryGetResults() {
		lock_guard<mutex> guard(lock);
		return std::move(results);
	}

private:
	mutex lock;
	vector<ChunkResult> results;
};

static string BuildPushdownQuery(const QuackScanBindData &bind_data, const TableFunctionInitInput &input) {
	string query;

	// Projection: select only the columns DuckDB actually needs in the output.
	if (!input.column_indexes.empty()) {
		for (auto &col_id : input.column_indexes) {
			if (!query.empty()) {
				query += ", ";
			}
			if (col_id.IsVirtualColumn()) {
				auto virtual_column = col_id.GetPrimaryIndex();
				if (virtual_column == COLUMN_IDENTIFIER_EMPTY) {
					// count(*) marker: the value is never read, so any NULL will do - but it must
					// match the type we declared for it in QuackGetVirtualColumns.
					query += "NULL::BOOLEAN";
				} else if (virtual_column == COLUMN_IDENTIFIER_ROW_ID) {
					throw NotImplementedException("quack does not support rowid on remote tables");
				} else {
					throw InternalException("Unsupported virtual column index");
				}
			} else {
				query += "#" + to_string(col_id.GetPrimaryIndex() + 1);
			}
		}
		query = "SELECT " + query + " ";
	}
	query += StringUtil::Format("FROM %s", bind_data.qualified_table_name.ToString());
	return query;
}

static bool ReconnectsEnabled(ClientContext &context) {
	Value val;
	if (!context.TryGetCurrentSetting("quack_enable_reconnects", val)) {
		return false;
	}
	return val.GetValue<bool>();
}

unique_ptr<GlobalTableFunctionState> QuackScanInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->CastNoConst<QuackScanBindData>();

	// For the catalog path (ATTACH), LookupEntry only prepares without executing
	// to avoid the server-side result being overwritten by subsequent lookups.
	// We execute the query here, right before scanning, so the result is fresh.
	vector<ChunkResult> results;
	bool needs_more_fetch = bind_data.needs_more_fetch;
	hugeint_t query_uuid;
	// The chunks are already projected only if the query we send carries the projection, which is
	// exactly when BuildPushdownQuery emits a SELECT list - it degrades to a full-width
	// "FROM <table>" on an empty column_indexes.
	auto fetch_pushdown_type = ChunkResultPushdownType::REQUIRES_PUSHDOWN;
	if (!bind_data.qualified_table_name.Path().empty()) {
		// apply pushdown to the query
		auto query = BuildPushdownQuery(bind_data, input);
		if (!input.column_indexes.empty()) {
			fetch_pushdown_type = ChunkResultPushdownType::PUSHDOWN_ALREADY_APPLIED;
		}
		auto &table = bind_data.table_entry->Cast<QuackTableCatalogEntry>();
		auto &catalog = table.ParentCatalog().Cast<QuackCatalog>();
		QuackTransaction::Get(context, catalog).StartForRead(context);
		// the transaction can have another connection than the one from the time of the bind
		bind_data.client_connection = catalog.GetClientConnection(context);
		auto &client_connection = *bind_data.client_connection;
		auto client = client_connection.Checkout(context);
		query_uuid = UUID::GenerateRandomUUID();
		bind_data.query_uuid = query_uuid;
		auto message = make_uniq<PrepareRequestMessage>(client_connection.ConnectionId(), query, query_uuid);
		auto response_message = table.SelectColumns(context, client, std::move(message), input.column_indexes);
		needs_more_fetch = response_message->NeedsMoreFetch();
		bind_data.completed = !needs_more_fetch;
		// fetch the result
		for (auto &chunk_ref : response_message->MutableResults()) {
			auto &chunk = chunk_ref->Chunk();
			results.emplace_back(chunk, fetch_pushdown_type);
		}
	} else {
		for (auto &chunk_ref : bind_data.results) {
			auto &chunk = chunk_ref->Chunk();
			results.emplace_back(chunk, fetch_pushdown_type);
		}
		query_uuid = bind_data.query_uuid;
	}
	// we only multithread if there is more to fetch
	auto global_state =
	    make_uniq<QuackScanGlobalState>(input.column_indexes, input.projection_ids, std::move(results),
	                                    needs_more_fetch, query_uuid, ReconnectsEnabled(context), fetch_pushdown_type);
	if (needs_more_fetch) {
		// start pipelining FETCH requests on the ASYNC pool before the first scan call
		global_state->fetcher = make_shared_ptr<QuackFetcher>(context, *bind_data.client_connection, query_uuid,
		                                                      QuackFetcher::GetReadAheadDepth(context));
	}
	return std::move(global_state);
}

unique_ptr<LocalTableFunctionState> QuackScanInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                       GlobalTableFunctionState *global_state_p) {
	auto &bind_data = input.bind_data->Cast<QuackScanBindData>();
	auto &global_state = global_state_p->Cast<QuackScanGlobalState>();
	auto local_state = make_uniq<QuackScanLocalState>();

	global_state.active_scanners++;
	auto results = global_state.TryGetResults();
	for (auto &chunk : results) {
		local_state->results.push(std::move(chunk));
	}
	return local_state;
}

static void SendAcknowledgement(ClientContext &context, QuackScanGlobalState &global_state,
                                QuackScanBindData &bind_data) {
	if (global_state.ack_sent.exchange(true)) {
		return;
	}
	try {
		auto client = bind_data.client_connection->Checkout(context);
		client.Request<SuccessResponse>(
		    context,
		    make_uniq<AcknowledgementMessage>(bind_data.client_connection->ConnectionId(), global_state.query_uuid));
	} catch (const std::exception &e) {
		// The query is already complete, so we swallow the failure rather than fail the query
		DUCKDB_LOG_WARNING(
		    context, StringUtil::Format("Quack: acknowledgement failed and was ignored (query already completed): %s",
		                                e.what()));
	}
}

static void FinishScan(ClientContext &context, QuackScanGlobalState &global_state, QuackScanLocalState &local_state,
                       QuackScanBindData &bind_data) {
	bind_data.SetCompleted();
	if (local_state.finish_reported) {
		return;
	}
	local_state.finish_reported = true;
	if (global_state.active_scanners.fetch_sub(1) != 1) {
		return;
	}
	if (!global_state.reconnects_enabled) {
		return;
	}
	if (global_state.fetcher) {
		global_state.fetcher->StopAndDrain();
	}
	SendAcknowledgement(context, global_state, bind_data);
}

static void QuackScan(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &bind_data = input.bind_data->CastNoConst<QuackScanBindData>();
	auto &global_state = input.global_state->Cast<QuackScanGlobalState>();
	auto &local_state = input.local_state->Cast<QuackScanLocalState>();

	while (true) {
		// first we try to scan from our local results buffer if we have any
		while (!local_state.results.empty()) {
			auto chunk = std::move(local_state.results.front());
			local_state.results.pop();

			auto &response_chunk = chunk.Chunk();
			if (response_chunk.size() > 0) {
				if (!chunk.RequiresPushdown()) {
					output.Reference(response_chunk);
				} else {
					// With filter_prune, projection_ids indexes into column_ids and lists only the
					// columns that reach the output - filter-only columns stay in column_ids but are
					// not emitted. Without it, projection_ids is empty and the output IS column_ids.
					// filter_prune is currently disabled, so the projection_ids branch is not reachable
					// yet; it is written now so that enabling it cannot silently reintroduce the
					// full-width overrun this loop exists to prevent.
					auto &projection_ids = global_state.projection_ids;
					auto output_columns =
					    projection_ids.empty() ? global_state.column_ids.size() : projection_ids.size();
					for (idx_t i = 0; i < output_columns; i++) {
						auto &index = projection_ids.empty() ? global_state.column_ids[i]
						                                     : global_state.column_ids[projection_ids[i]];
						if (index.IsVirtualColumn()) {
							// Handled exactly as BuildPushdownQuery does for the server-side path - keep
							// the two in step: the count(*) marker materializes as NULL, rowid is an error.
							// Note `continue`, not `return`: returning here skipped SetCardinality, and a
							// cardinality of 0 reads to DuckDB as end-of-scan, i.e. a silently EMPTY result.
							auto virtual_column = index.GetPrimaryIndex();
							if (virtual_column == COLUMN_IDENTIFIER_ROW_ID) {
								throw NotImplementedException("quack does not support rowid on remote tables");
							}
							if (virtual_column != COLUMN_IDENTIFIER_EMPTY) {
								throw InternalException("Unsupported virtual column index");
							}
							output.data[i].Reference(Value(output.data[i].GetType()), count_t(response_chunk.size()));
							continue;
						}
						auto col_idx = index.GetPrimaryIndex();
						output.data[i].Reference(response_chunk.data[col_idx]);
					}
					output.CheckCardinality(response_chunk.size());
				}
				return;
			}
		}

		// if that did not work, we consume this thread's claimed batch from the fetcher
		if (local_state.results.empty() && global_state.fetcher && !local_state.fetch_exhausted) {
			idx_t batch_index;
			vector<unique_ptr<DataChunk>> chunks;
			switch (global_state.fetcher->GetBatch(context, input, local_state.fetch_claim, batch_index, chunks)) {
			case QuackFetchResult::BATCH: {
				// tag fetched chunks exactly like the initial batch (see QuackScanInitGlobal)
				for (auto &chunk : chunks) {
					local_state.results.emplace(*chunk, global_state.fetch_pushdown_type);
				}
				local_state.current_batch_index = batch_index;
				continue;
			}
			case QuackFetchResult::FINISHED:
				// server is done, this thread is done
				local_state.fetch_exhausted = true;
				FinishScan(context, global_state, local_state, bind_data);
				return;
			case QuackFetchResult::BLOCKED:
				return;
			}
		}
		// we did not have anything cached and then request to the server did not yield anything - we are done
		FinishScan(context, global_state, local_state, bind_data);
		break;
	}
}

static OperatorPartitionData QuackScanGetPartitionData(ClientContext &, TableFunctionGetPartitionInput &input) {
	auto &local_state = input.local_state->Cast<QuackScanLocalState>();
	// If we haven't received a batch yet, fall back to 0 so downstream doesn't choke; the
	// planner only calls this after QuackScan has returned rows, by which point the current
	// batch index is always set.
	auto idx = local_state.current_batch_index.IsValid() ? local_state.current_batch_index.GetIndex() : 0;
	return OperatorPartitionData(idx);
}

InsertionOrderPreservingMap<string> QuackScanToString(TableFunctionToStringInput &input) {
	auto &bind_data = input.bind_data->Cast<QuackScanBindData>();
	InsertionOrderPreservingMap<string> result;
	result["Server"] = bind_data.client_connection->Endpoint().Address().ToString();
	return result;
}

void QuackScanSerialize(Serializer &serializer, const optional_ptr<const FunctionData> bind_data,
                        const BoundTableFunction &function) {
	throw NotImplementedException("Quack scans cannot be serialized (yet?)");
}

unique_ptr<FunctionData> QuackScanDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
	throw NotImplementedException("Quack scans cannot be deserialized (yet?)");
}

//! Declare the EMPTY virtual column - the "give me any column, I just need the row count" marker
//! DuckDB uses for count(*); without it count(*) would pick rowid. rowid is declared too, so a
//! query that binds it (one planned locally, not pushed down whole) reaches the scan and gets a
//! clean NotImplemented error rather than an INTERNAL "failed to find referenced virtual column".
static virtual_column_map_t QuackGetVirtualColumns(ClientContext &, optional_ptr<FunctionData>) {
	virtual_column_map_t result;
	result.insert(make_pair(COLUMN_IDENTIFIER_EMPTY, TableColumn("", LogicalType::BOOLEAN)));
	result.insert(make_pair(COLUMN_IDENTIFIER_ROW_ID, TableColumn("rowid", LogicalType::ROW_TYPE)));
	return result;
}

optional_ptr<TableCatalogEntry> QuackScanGetTableEntry(optional_ptr<const FunctionData> bind_data_p) {
	auto &bind_data = bind_data_p->Cast<QuackScanBindData>();
	return bind_data.table_entry;
}

TableFunction QuackScanFunction::GetFunction() {
	FunctionSignature signature;
	signature.AddParameter("uri", LogicalType::VARCHAR)
	    .AddParameter("query", LogicalType::VARCHAR)
	    .WithTypedKwargs("options", [&](TypedKwargs &options) {
		    options.Add("disable_ssl", LogicalType::BOOLEAN)
		        .Add("ssl_fingerprint", LogicalType::VARCHAR)
		        .Add("token", LogicalType::VARCHAR)
		        .Add("client_id", LogicalType::VARCHAR)
		        .Add("heartbeat_timeout", LogicalType::UBIGINT);
	    });
	auto fun = TableFunction("quack_query", std::move(signature), QuackScan, QuackScanBind, QuackScanInitGlobal,
	                         QuackScanInitLocal);

	fun.projection_pushdown = true;
	fun.get_partition_data = QuackScanGetPartitionData;
	fun.to_string = QuackScanToString;
	fun.serialize = QuackScanSerialize;
	fun.deserialize = QuackScanDeserialize;
	fun.get_virtual_columns = QuackGetVirtualColumns;
	fun.get_table_entry = QuackScanGetTableEntry;
	// fun.filter_pushdown = true;
	// fun.filter_prune = true;
	return fun;
}

TableFunction QuackScanByNameFunction::GetFunction() {
	FunctionSignature signature;
	signature.AddParameter("catalog", LogicalType::VARCHAR)
	    .AddParameter("query", LogicalType::VARCHAR)
	    .WithTypedKwargs("options", [&](TypedKwargs &options) {
		    options.Add("use_transaction", LogicalType::BOOLEAN)
		        .Add("use_explicit_transaction", LogicalType::BOOLEAN)
		        .Add("refresh_catalog", LogicalType::BOOLEAN);
	    });
	auto fun = TableFunction("quack_query_by_name", std::move(signature), QuackScan, QuackScanBindCatalogName,
	                         QuackScanInitGlobal, QuackScanInitLocal);
	fun.projection_pushdown = true;
	fun.get_partition_data = QuackScanGetPartitionData;
	fun.to_string = QuackScanToString;
	fun.serialize = QuackScanSerialize;
	fun.deserialize = QuackScanDeserialize;
	fun.get_virtual_columns = QuackGetVirtualColumns;
	fun.get_table_entry = QuackScanGetTableEntry;
	// fun.filter_pushdown = true;
	// fun.filter_prune = true;
	return fun;
}

bool QuackCatalog::IsQuackScan(const string &name) {
	return name == "quack_query" || name == "quack_query_by_name";
}

} // namespace duckdb
