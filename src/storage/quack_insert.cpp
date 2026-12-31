#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"

#include "duckdb/common/types/uuid.hpp"

#include "quack_client.hpp"
#include "quack_message.hpp"
#include "quack_send_data.hpp"
#include "quack_settings.hpp"
#include "storage/quack_catalog.hpp"
#include "storage/quack_insert.hpp"
#include "storage/quack_schema.hpp"
#include "storage/quack_table.hpp"
#include "storage/quack_transaction.hpp"

using namespace duckdb;

namespace {

//! The scan takes its schema from a prototype value, so the statement can be planned before any
//! batch arrives: NULL::STRUCT(col0 INTEGER, col1 VARCHAR).
string StructPrototype(const vector<LogicalType> &types) {
	string result = "STRUCT(";
	for (idx_t i = 0; i < types.size(); i++) {
		if (i > 0) {
			result += ", ";
		}
		result += StringUtil::Format("col%llu %s", i, types[i].ToString());
	}
	return result + ")";
}

//! Throws when the columns that the rows were made for are not the same any more. An empty list stands for all columns
//! of the table in their order.
void VerifyColumns(ClientContext &context, QuackLeasedClient &client, const QuackTableCatalogEntry &table,
                   const string &connection_id, const string &query, const vector<ColumnIndex> &columns) {
	try {
		table.SelectColumns(context, client, make_uniq<PrepareRequestMessage>(connection_id, query, 0), columns);
	} catch (std::exception &ex) {
		// the server can refuse to show the table to a client that is only allowed to insert
		if (ErrorData(ex).Type() != ExceptionType::INVALID_INPUT) {
			throw;
		}
	}
}

} // namespace

QuackInsert::QuackInsert(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table,
                         vector<ColumnIndex> columns_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(&table),
      columns(std::move(columns_p)), schema(nullptr) {
}

QuackInsert::QuackInsert(PhysicalPlan &physical_plan, LogicalOperator &op, SchemaCatalogEntry &schema,
                         unique_ptr<BoundCreateTableInfo> info)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(nullptr), schema(&schema),
      info(std::move(info)) {
}

//===--------------------------------------------------------------------===//
// Sink interface
//===--------------------------------------------------------------------===//
// The shared rebalancer does the work. This operator only supplies the send emitter.
unique_ptr<GlobalSinkState> QuackInsert::GetGlobalSinkState(ClientContext &context) const {
	optional_ptr<QuackTableCatalogEntry> table_entry;
	if (table) {
		table_entry = &table.get_mutable()->Cast<QuackTableCatalogEntry>();
	} else {
		auto &quack_schema = schema.get_mutable()->Cast<QuackSchemaCatalogEntry>();
		auto &quack_catalog = quack_schema.catalog.Cast<QuackCatalog>();
		// another thread of the statement does not load the catalog that this changes, which would end the INSERT
		auto guard = QuackTransaction::Get(context, quack_catalog).LockCatalog();
		auto entry = quack_schema.CreateTable(CatalogTransaction(quack_catalog, context), *info);
		quack_catalog.GetConnectionPool().SetStatementUse(context, QuackStatementUse::CATALOG);
		table_entry = &entry->Cast<QuackTableCatalogEntry>();
	}

	auto debug_delay_ms = QuackGetUBigintSetting(context, "quack_debug_send_delay_ms", 0);
	auto debug_duplicate_sends = QuackGetUBigintSetting(context, "quack_debug_duplicate_sends", 0) > 0;
	auto debug_drop_batch = QuackGetUBigintSetting(context, "quack_debug_drop_batch", 0);
	auto &quack_catalog = table_entry->catalog.Cast<QuackCatalog>();
	auto &types = children[0].get().GetTypes();

	// The client names the statement, so the server composes no SQL. The stream id only needs to be
	// unique inside this connection: the connection id is the secret.
	auto stream_id = UUID::ToString(UUID::GenerateRandomUUID());
	auto query_uuid = UUID::GenerateRandomUUID();
	// The remote name carries the full nested-schema path, so the server resolves the same table.
	auto remote_name = table_entry->schema.Cast<QuackSchemaCatalogEntry>().GetRemoteName(table_entry->name).ToString();
	auto column_names = StringUtil::Join(columns, ", ", [&](const ColumnIndex &column) {
		return SQLQuotedIdentifier::ToString(table->GetColumn(LogicalIndex(column.GetPrimaryIndex())).Name());
	});
	auto sql =
	    StringUtil::Format("INSERT INTO %s%s SELECT * FROM scan_data_from_quack_client(%s, NULL::%s, ordered := %s)",
	                       remote_name, table ? " (" + column_names + ")" : "", SQLString(stream_id),
	                       StructPrototype(types), order_mode != AppendOrderMode::UNORDERED ? "true" : "false");

	if (!context.transaction.IsAutoCommit()) {
		QuackTransaction::Get(context, quack_catalog).ForceStart(context);
	}

	// inline_rows = 0, because the statement waits for our batches and has no row to answer with. The
	// scan registers the stream while it binds, so PREPARE must land before the first batch.
	auto connection = quack_catalog.GetClientConnection(context);
	auto prepare = make_uniq<PrepareRequestMessage>(connection->ConnectionId(), sql, query_uuid);
	prepare->SetInlineRows(optional_idx(0));
	unique_ptr<QuackBatchEmitter> emitter;
	{
		auto client = connection->Checkout(context);
		if (table) {
			// a statement that writes all columns can go by their order
			auto has_all_columns = columns.size() == table->GetColumns().PhysicalColumnCount();
			auto query =
			    StringUtil::Format("SELECT %s FROM %s LIMIT 0", has_all_columns ? "*" : column_names, remote_name);
			VerifyColumns(context, client, *table_entry, connection->ConnectionId(), query,
			              has_all_columns ? vector<ColumnIndex>() : columns);
		}
		// it cancels the statement when the PREPARE fails, over this client, which goes back first
		emitter = MakeQuackSendDataEmitter(context, connection, std::move(stream_id), query_uuid, debug_delay_ms,
		                                   debug_duplicate_sends, debug_drop_batch);
		client.Request<PrepareResponseMessage>(context, std::move(prepare));
	}
	return MakeQuackRebalancerGlobalState(context, types, order_mode, std::move(emitter));
}

unique_ptr<LocalSinkState> QuackInsert::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<QuackRebalancerLocalState>();
}

SinkResultType QuackInsert::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	return QuackRebalancerSink(context, chunk, input);
}

SinkNextBatchType QuackInsert::NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &input) const {
	return QuackRebalancerNextBatch(context, input);
}

SinkCombineResultType QuackInsert::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	return QuackRebalancerCombine(context, input);
}

SinkFinalizeType QuackInsert::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                       OperatorSinkFinalizeInput &input) const {
	// The terminal SEND_DATA then carries the batch count, so the server can check the stream is complete.
	return QuackRebalancerFinalize(pipeline, event, context, input.global_state.Cast<QuackRebalancerGlobalState>());
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType QuackInsert::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                              OperatorSourceInput &input) const {
	auto &gstate = sink_state->Cast<QuackRebalancerGlobalState>();
	chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(gstate.row_count.load())));
	chunk.CheckCardinality(1);
	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
string QuackInsert::GetName() const {
	return table ? "QUACK_INSERT" : "QUACK_CREATE_TABLE_AS";
}

InsertionOrderPreservingMap<string> QuackInsert::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table Name"] = table ? table->name.GetIdentifierName() : info->Base().GetTableName().GetIdentifierName();
	return result;
}

// The order strategy, chosen at plan time. It mirrors core's plan_insert.cpp:
//  - no preserve_insertion_order -> UNORDERED.
//  - preserve order, and the source has an executor batch index -> PARALLEL_ORDERED.
//  - preserve order, and no batch index -> SERIAL_ORDERED.
static void ConfigureOrdering(ClientContext &context, QuackInsert &insert, PhysicalOperator &source) {
	if (!PhysicalPlanGenerator::PreserveInsertionOrder(context, source)) {
		insert.order_mode = AppendOrderMode::UNORDERED;
	} else if (PhysicalPlanGenerator::UseBatchIndex(context, source)) {
		insert.order_mode = AppendOrderMode::PARALLEL_ORDERED;
	} else {
		insert.order_mode = AppendOrderMode::SERIAL_ORDERED;
	}
}

//! Removes the columns that the statement leaves out from its rows, so that the server fills in its default values.
//! Returns the others.
static vector<ColumnIndex> RemoveDefaultValues(PhysicalPlanGenerator &planner, LogicalInsert &op,
                                               optional_ptr<PhysicalOperator> &plan) {
	auto &defaults = op.bound_defaults;
	// the plan has taken the default value of each column that the statement leaves out, DEFAULT VALUES keeps them
	auto has_values = std::any_of(defaults.begin(), defaults.end(),
	                              [](const unique_ptr<Expression> &default_value) { return default_value != nullptr; });
	auto projection = plan->type == PhysicalOperatorType::PROJECTION ? &plan->Cast<PhysicalProjection>() : nullptr;
	vector<ColumnIndex> columns;
	vector<LogicalType> types;
	vector<unique_ptr<Expression>> select_list;
	for (auto &column : op.table.GetColumns().Physical()) {
		auto index = column.StorageOid();
		if (has_values && !defaults[index]) {
			continue;
		}
		columns.emplace_back(column.Oid());
		types.push_back(column.Type());
		select_list.push_back(projection ? std::move(projection->select_list[index])
		                                 : make_uniq<BoundReferenceExpression>(column.Type(), index));
	}
	if (projection) {
		projection->types = std::move(types);
		projection->select_list = std::move(select_list);
	} else if (columns.size() < defaults.size()) {
		auto &source = *plan;
		plan = planner.Make<PhysicalProjection>(std::move(types), std::move(select_list), source.estimated_cardinality);
		plan->children.push_back(source);
	}
	return columns;
}

PhysicalOperator &QuackCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                           optional_ptr<PhysicalOperator> plan) {
	if (op.return_chunk) {
		throw NotImplementedException("RETURNING not yet supported for QUACK_INSERT");
	}
	D_ASSERT(plan);
	if (!op.column_index_map.empty()) {
		plan = planner.ResolveDefaultsProjection(op, *plan);
	}
	auto columns = RemoveDefaultValues(planner, op, plan);
	auto &insert = planner.Make<QuackInsert>(op, op.table, std::move(columns));
	insert.children.push_back(*plan);
	ConfigureOrdering(context, insert.Cast<QuackInsert>(), *plan);
	return insert;
}

PhysicalOperator &QuackCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                  LogicalCreateTable &op, PhysicalOperator &plan) {
	auto &insert = planner.Make<QuackInsert>(op, op.schema, std::move(op.info));
	insert.children.push_back(plan);
	ConfigureOrdering(context, insert.Cast<QuackInsert>(), plan);
	return insert;
}
