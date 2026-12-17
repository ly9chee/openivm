#include "core/published_view.hpp"
#include "core/attachment_uses.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/refresh_metadata.hpp"
#include "core/sql_utils.hpp"
#include "rules/column_hider.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_subquery_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/parser/statement/call_statement.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner_extension.hpp"

#include <algorithm>

namespace duckdb {

string PublishedViewName(const string &view_name) {
	return string(openivm::VISIBLE_TABLE_PREFIX) + view_name;
}

static bool IsPublicationView(ClientContext &context, const string &catalog, const string &schema, const string &name) {
	bool is_view = false;
	auto lookup = [&]() {
		auto entry = SqlUtils::TryGetEntry(context, CatalogType::VIEW_ENTRY, catalog, schema, name);
		is_view = entry && entry->type == CatalogType::VIEW_ENTRY;
	};
	if (context.transaction.HasActiveTransaction()) {
		lookup();
	} else {
		context.RunFunctionInTransaction(lookup);
	}
	return is_view;
}

bool IsSnapshotPublication(ClientContext &context, const string &catalog, const string &schema,
                           const string &view_name) {
	return IsPublicationView(context, catalog, schema, PublishedViewName(view_name));
}

bool SharesNativePublicationStorage(ClientContext &context, const string &catalog, const string &schema,
                                    const string &view_name) {
	return IsPublicationView(context, catalog, schema, IncrementalTableNames::DataTableName(view_name));
}

static string PinnedPublicationSQL(const string &published, const string &data_table, const string &query,
                                   int64_t snapshot_id) {
	auto pinned = SqlUtils::ReplaceTableReferences(query, data_table,
	                                               data_table + " AT (VERSION => " + to_string(snapshot_id) + ")");
	if (pinned == query) {
		throw InternalException("Snapshot publication query does not reference its maintenance table");
	}
	return "CREATE OR REPLACE VIEW " + published + " AS " + pinned;
}

static int64_t SingleSnapshotId(Connection &con, const string &sql, const string &what) {
	auto result = SqlUtils::QueryOrThrow(con, sql, "Could not read %s: %s", what);
	if (result->RowCount() != 1 || result->Collection().GetValue(0, 0).IsNull()) {
		throw CatalogException("Could not read %s", what);
	}
	return result->Collection().GetValue(0, 0).GetValue<int64_t>();
}

// A catalog name can be detached and attached again as another lake, whose snapshot ids start over. The
// attachment's id is never reused in this database.
static idx_t AttachmentId(DatabaseInstance &db, const string &catalog) {
	auto attached = DatabaseManager::Get(db).GetDatabase(Identifier(catalog));
	if (!attached) {
		throw CatalogException("DuckLake catalog '%s' is not attached", catalog);
	}
	return attached->oid;
}

PublicationPins::CatalogPins &PublicationPins::Pins(DatabaseInstance &db, idx_t catalog) {
	// Read the attachments under `lock`: an entry is created under it while its attachment is attached, so one
	// missing from this read was detached since. A read taken before `lock` could miss a later attachment's entry.
	unordered_set<idx_t> attached;
	for (auto &database : DatabaseManager::Get(db).GetDatabases()) {
		attached.insert(database->oid);
	}
	for (auto it = catalogs.begin(); it != catalogs.end();) {
		if (it->first != catalog && it->second.reserved.empty() && !attached.count(it->first)) {
			it = catalogs.erase(it);
		} else {
			++it;
		}
	}
	return catalogs[catalog];
}

idx_t PublicationPins::CatalogCount() {
	lock_guard<mutex> guard(lock);
	return catalogs.size();
}

bool PublicationPins::TryReserve(DatabaseInstance &db, idx_t catalog, int64_t snapshot) {
	lock_guard<mutex> guard(lock);
	auto &pins = Pins(db, catalog);
	if (snapshot <= pins.expiring_through) {
		return false;
	}
	pins.reserved.push_back(snapshot);
	return true;
}

void PublicationPins::Release(idx_t catalog, int64_t snapshot) {
	lock_guard<mutex> guard(lock);
	auto entry = catalogs.find(catalog);
	if (entry == catalogs.end()) {
		return;
	}
	auto &reserved = entry->second.reserved;
	auto position = std::find(reserved.begin(), reserved.end(), snapshot);
	if (position != reserved.end()) {
		reserved.erase(position);
	}
}

vector<int64_t> PublicationPins::ReservedBeforeExpiry(DatabaseInstance &db, idx_t catalog,
                                                      const vector<int64_t> &selection) {
	lock_guard<mutex> guard(lock);
	auto &pins = Pins(db, catalog);
	for (auto id : selection) {
		pins.expiring_through = MaxValue<int64_t>(pins.expiring_through, id);
	}
	return pins.reserved;
}

PublicationPinReservation::~PublicationPinReservation() {
	for (auto &entry : reserved) {
		pins->Release(entry.first, entry.second);
	}
}

bool PublicationPinReservation::TryReserve(DatabaseInstance &db, idx_t attachment, int64_t snapshot) {
	if (!pins) {
		pins = db.GetObjectCache().GetOrCreate<PublicationPins>(PublicationPins::ObjectType());
	}
	if (!pins->TryReserve(db, attachment, snapshot)) {
		return false;
	}
	reserved.emplace_back(attachment, snapshot);
	return true;
}

static constexpr const char *EXPIRE_SNAPSHOTS_FUNCTION = "ducklake_expire_snapshots";
// DuckLake's function by its full name: a schema of the search path can hold another of that name.
static constexpr const char *EXPIRE_SNAPSHOTS_CALL = "system.main.ducklake_expire_snapshots";

// The DuckLake versions the scans of a publication view read. They come from the parsed definition: its text
// can spell a pin without containing one, for instance in a quoted schema name.
static void AppendPinnedVersions(ClientContext &context, const string &view_sql, vector<int64_t> &pins) {
	Parser parser(SqlUtils::BuiltinParserOptions(context));
	parser.ParseQuery(view_sql);
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::CREATE_STATEMENT ||
	    parser.statements[0]->Cast<CreateStatement>().info->type != CatalogType::VIEW_ENTRY) {
		throw CatalogException("Could not read the snapshot a publication pins from its definition: %s", view_sql);
	}
	auto &view = parser.statements[0]->Cast<CreateStatement>().info->Cast<CreateViewInfo>();
	SqlUtils::VisitSourceReferences(*view.query, [&](BaseTableRef &ref) {
		if (!ref.at_clause || !StringUtil::CIEquals(ref.at_clause->Unit().GetIdentifierName(), "version")) {
			return;
		}
		auto &version = *ref.at_clause->Expression();
		if (version.GetExpressionClass() != ExpressionClass::CONSTANT) {
			return;
		}
		auto snapshot = version.Cast<ConstantExpression>().GetLiteral().ToValue();
		if (snapshot.type().IsIntegral()) {
			pins.push_back(snapshot.GetValue<int64_t>());
		}
	});
}

int64_t PublishedSnapshot(ClientContext &context, const string &catalog, const string &schema,
                          const string &view_name) {
	vector<int64_t> pins;
	auto lookup = [&]() {
		auto entry =
		    SqlUtils::TryGetEntry(context, CatalogType::VIEW_ENTRY, catalog, schema, PublishedViewName(view_name));
		if (entry && entry->type == CatalogType::VIEW_ENTRY) {
			AppendPinnedVersions(context, entry->ToSQL(), pins);
		}
	};
	if (context.transaction.HasActiveTransaction()) {
		lookup();
	} else {
		context.RunFunctionInTransaction(lookup);
	}
	return pins.empty() ? -1 : pins.front();
}

// A ducklake_expire_snapshots call as the binder resolved it: its arguments are evaluated, converted to the
// parameter types and checked (a duplicate or unknown name fails the bind), and its catalog is the attachment
// the caller's transaction resolved the name to. A transaction keeps that attachment for the name, however
// another connection detaches and attaches lakes under it meanwhile.
struct BoundExpiry {
	// The attachment's name and id.
	string catalog;
	idx_t attachment;
	// ", name => value" for every option the call gives but dry_run.
	string options;
	// NULL when the call does not give dry_run.
	Value dry_run;

	bool IsDryRun() const {
		return !dry_run.IsNull() && dry_run.GetValue<bool>();
	}
};

static BoundExpiry ReadBoundExpiry(ClientContext &context, const LogicalGet &get) {
	D_ASSERT(!get.parameters.empty());
	auto name = get.parameters[0].ToString();
	auto attached = DatabaseManager::Get(context).GetDatabase(context, Identifier(name));
	if (!attached) {
		throw CatalogException("DuckLake catalog '%s' is not attached", name);
	}
	BoundExpiry expiry;
	expiry.catalog = attached->GetName().GetIdentifierName();
	expiry.attachment = attached->oid;
	for (auto &parameter : get.named_parameters) {
		auto option = parameter.first.GetIdentifierName();
		if (StringUtil::CIEquals(option, "dry_run")) {
			expiry.dry_run = parameter.second;
		} else if (!parameter.second.IsNull()) {
			expiry.options += ", " + SqlUtils::QuoteIdentifier(option) + " => " + parameter.second.ToSQLString();
		}
	}
	return expiry;
}

// Calls `visit` for every ducklake_expire_snapshots scan of `plan`.
static void VisitExpiryScans(LogicalOperator &plan, const std::function<void(LogicalGet &)> &visit) {
	for (auto &child : plan.children) {
		VisitExpiryScans(*child, visit);
	}
	// Subqueries not yet planned into joins keep their plans inside expressions.
	LogicalOperatorVisitor::EnumerateExpressions(plan, [&](unique_ptr<Expression> *root) {
		ExpressionIterator::VisitExpression<BoundSubqueryExpression>(**root, [&](const BoundSubqueryExpression &sub) {
			if (sub.Subquery().plan) {
				VisitExpiryScans(*sub.Subquery().plan, visit);
			}
		});
	});
	if (plan.type == LogicalOperatorType::LOGICAL_GET &&
	    StringUtil::CIEquals(plan.Cast<LogicalGet>().function.GetName().GetIdentifierName(),
	                         EXPIRE_SNAPSHOTS_FUNCTION)) {
		visit(plan.Cast<LogicalGet>());
	}
}

// Resolves the catalog of `expiry` in the transaction of `con`, which keeps that attachment for the rest of
// the transaction, and refuses another attachment than the one the call bound to.
static AttachedDatabase &RequireBoundAttachment(Connection &con, const BoundExpiry &expiry) {
	auto attached = DatabaseManager::Get(*con.context).GetDatabase(*con.context, Identifier(expiry.catalog));
	if (!attached || attached->oid != expiry.attachment) {
		throw CatalogException("DuckLake catalog '%s' was detached or attached again while %s selected its snapshots. "
		                       "Retry the statement.",
		                       expiry.catalog, EXPIRE_SNAPSHOTS_FUNCTION);
	}
	return *attached;
}

// The snapshots OpenIVM publication views in `attached` read, as its catalog holds them in the transaction of
// `context`. Read from the catalog itself: neither a hidden attachment nor a function or macro that shadows a
// system table function can hide one.
static vector<int64_t> PinnedPublicationSnapshots(ClientContext &context, AttachedDatabase &attached) {
	vector<string> definitions;
	attached.GetCatalog().ScanSchemas(context, [&](SchemaCatalogEntry &schema) {
		schema.Scan(context, CatalogType::VIEW_ENTRY, [&](CatalogEntry &entry) {
			if (entry.type == CatalogType::VIEW_ENTRY &&
			    StringUtil::StartsWith(entry.name.GetIdentifierName(), openivm::VISIBLE_TABLE_PREFIX)) {
				definitions.push_back(entry.ToSQL());
			}
		});
	});
	vector<int64_t> pins;
	for (auto &definition : definitions) {
		AppendPinnedVersions(context, definition, pins);
	}
	return pins;
}

// The snapshots `expiry` selects, and those of them that publications read.
struct ExpirySelection {
	vector<int64_t> selected;
	unordered_set<int64_t> pinned;
};

// DuckLake selects the snapshots itself, so this runs the call as a dry run. The pins are read after the
// selection: a publication that chooses its snapshot after that read does not choose one from the selection,
// and one that chose it before is read here, from its reservation or its committed view. Waiting on the
// mutation gate instead could deadlock a CHECKPOINT run inside a transaction that refreshed.
// Every read resolves the catalog to the attachment the call bound to, or fails: the selection of one lake
// must neither expire snapshots of another attached under its name nor hold back that lake's publications.
static ExpirySelection SelectExpiredSnapshots(ClientContext &context, const BoundExpiry &expiry) {
	ExpirySelection result;
	Connection con(*context.db);
	SqlUtils::CopyTimeZone(context, *con.context);
	con.BeginTransaction();
	RequireBoundAttachment(con, expiry);
	auto selected =
	    SqlUtils::QueryOrThrow(con,
	                           "SELECT snapshot_id FROM " + string(EXPIRE_SNAPSHOTS_CALL) + "(" +
	                               Value(expiry.catalog).ToSQLString() + expiry.options + ", dry_run => true)",
	                           "Could not list the snapshots DuckLake would expire: %s");
	for (auto &row : selected->Collection().Rows()) {
		result.selected.push_back(row.GetValue(0).GetValue<int64_t>());
	}
	con.Commit();
	if (result.selected.empty()) {
		return result;
	}
	MetadataLocator::ConcurrentCommit(context, "concurrent_commit_after_expiry_selection");
	// Read the reservations before the committed views: a publication releases its reservation once its view
	// has committed, so one that is in neither read chose its snapshot after the reservations were read, and
	// that snapshot is not in the selection. A dry run expires nothing and holds back no publication.
	auto pins = context.db->GetObjectCache().GetOrCreate<PublicationPins>(PublicationPins::ObjectType());
	auto reserved = pins->ReservedBeforeExpiry(*context.db, expiry.attachment,
	                                           expiry.IsDryRun() ? vector<int64_t>() : result.selected);
	result.pinned.insert(reserved.begin(), reserved.end());
	con.BeginTransaction();
	for (auto id : PinnedPublicationSnapshots(*con.context, RequireBoundAttachment(con, expiry))) {
		result.pinned.insert(id);
	}
	con.Commit();
	return result;
}

// Keeps the attachment `expiry` bound to until the end of the query that calls it: it selects snapshots and reads
// pins on other connections, by the catalog's name, before the call itself runs. Outside a query, the returned use
// holds it, for as long as the caller keeps it.
static unique_ptr<AttachmentUse> UseExpiryAttachment(ClientContext &context, const BoundExpiry &expiry) {
	unique_ptr<AttachmentUse> local;
	QueryAttachmentUses::Use(context, "run " + string(EXPIRE_SNAPSHOTS_FUNCTION) + " on it", local)
	    .Add(expiry.catalog, expiry.attachment);
	return local;
}

// Whether a call binds to DuckLake's ducklake_expire_snapshots, resolved as the binder resolves it. A
// schema-qualified name, or a macro in a schema of the search path, names another function.
static bool IsExpireSnapshotsCall(ClientContext &context, const ParsedExpression &expression) {
	if (expression.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	auto &function = expression.Cast<FunctionExpression>();
	if (!StringUtil::CIEquals(function.FunctionName().GetIdentifierName(), EXPIRE_SNAPSHOTS_FUNCTION)) {
		return false;
	}
	try {
		auto binder = Binder::CreateBinder(context);
		EntryLookupInfo lookup(CatalogType::TABLE_FUNCTION_ENTRY, binder->BindTableName(function.GetQualifiedName()));
		auto entry = binder->GetCatalogEntry(lookup, OnEntryNotFound::RETURN_NULL);
		return entry && entry->type == CatalogType::TABLE_FUNCTION_ENTRY && entry->internal &&
		       entry->ParentCatalog().IsSystemCatalog();
	} catch (std::exception &) {
		return false; // The binder reports a name that does not resolve.
	}
}

void RetainPublicationSnapshotsBeforeExpiry(PlannerExtensionInput &input, SQLStatement &statement) {
	if (statement.type != StatementType::CALL_STATEMENT) {
		return;
	}
	auto &call = statement.Cast<CallStatement>();
	if (!call.function || !IsExpireSnapshotsCall(input.context, *call.function)) {
		return;
	}
	// A call with parameters keeps its form: their values are the planner's to supply, and a binder of its own
	// could resolve one from a variable of the same name instead. The post-bind check refuses it if it would
	// expire a pinned snapshot.
	if (!statement.named_param_map.empty()) {
		return;
	}
	// Bind a copy in the caller's transaction and session, as the call itself binds: its arguments can read
	// them (getvariable, the transaction's now(), a cutoff without a zone). A call that does not bind here
	// keeps its form, and the binder reports the error.
	unique_ptr<BoundExpiry> expiry;
	try {
		auto binder = Binder::CreateBinder(input.context);
		auto copy = call.Copy();
		auto bound = binder->Bind(*copy);
		VisitExpiryScans(*bound.plan, [&](LogicalGet &get) {
			if (!expiry) {
				expiry = make_uniq<BoundExpiry>(ReadBoundExpiry(input.context, get));
			}
		});
	} catch (std::exception &) {
		return;
	}
	if (!expiry) {
		return;
	}
	// Until the call has run, DETACH of the attachment it bound to is refused.
	auto planning_use = UseExpiryAttachment(input.context, *expiry);
	// Expire DuckLake's selection minus the pinned snapshots, in the attachment the call bound to: the caller's
	// transaction resolves the name to it again.
	auto selection = SelectExpiredSnapshots(input.context, *expiry);
	vector<Value> retained_selection;
	for (auto id : selection.selected) {
		if (!selection.pinned.count(id)) {
			retained_selection.push_back(Value::BIGINT(id));
		}
	}
	// An explicitly empty version list expires nothing. Parse the replacement so its named argument has the
	// form the table-function binder reads.
	Parser parser(SqlUtils::BuiltinParserOptions(input.context));
	parser.ParseQuery("CALL " + string(EXPIRE_SNAPSHOTS_CALL) + "(" + Value(expiry->catalog).ToSQLString() +
	                  ", versions => " + Value::LIST(LogicalType::BIGINT, std::move(retained_selection)).ToSQLString() +
	                  (expiry->dry_run.IsNull() ? "" : ", dry_run => " + expiry->dry_run.ToSQLString()) + ")");
	// The replacement binds to the function the call named.
	auto function_name = call.function->Cast<FunctionExpression>().GetQualifiedName();
	call.function = std::move(parser.statements[0]->Cast<CallStatement>().function);
	call.function->Cast<FunctionExpression>().SetQualifiedName(std::move(function_name));
	OPENIVM_DEBUG_PRINT("[PUBLISH] Expiry of %s retains %zu pinned publication snapshots\n", expiry->catalog.c_str(),
	                    selection.pinned.size());
}

void VerifyExpiryRetainsPublications(PlannerExtensionInput &input, BoundStatement &statement) {
	if (!statement.plan) {
		return;
	}
	// Only expiry removes snapshots. File cleanup deletes files no surviving snapshot references; compaction
	// keeps per-row snapshot ids, so a retained pin reads its rows from the compacted files.
	// The call as bound: a form the planner hook did not rewrite (a prepared or nested call) must not expire a
	// pinned snapshot either.
	VisitExpiryScans(*statement.plan, [&](LogicalGet &get) {
		auto expiry = ReadBoundExpiry(input.context, get);
		if (expiry.IsDryRun()) {
			return;
		}
		auto planning_use = UseExpiryAttachment(input.context, expiry);
		auto selection = SelectExpiredSnapshots(input.context, expiry);
		for (auto id : selection.selected) {
			if (selection.pinned.count(id)) {
				throw CatalogException("%s would expire snapshot %lld of DuckLake catalog '%s', which an OpenIVM "
				                       "materialized view publishes. Call it as CALL %s('%s', ...) with constant "
				                       "arguments, which retains the snapshots materialized views read.",
				                       EXPIRE_SNAPSHOTS_FUNCTION, id, expiry.catalog, EXPIRE_SNAPSHOTS_FUNCTION,
				                       expiry.catalog);
			}
		}
	});
}

string BuildSnapshotPublicationSQL(Connection &con, const string &catalog, const string &published,
                                   const string &data_table, const string &query,
                                   PublicationPinReservation &reservation, optional_idx committed_attachment) {
	idx_t attachment;
	if (committed_attachment.IsValid()) {
		// The transaction keeps the attachment it resolves the name to here, and its reads and the publication
		// all go to it. Without a transaction, the name must name it now.
		auto &manager = DatabaseManager::Get(*con.context);
		shared_ptr<AttachedDatabase> current;
		optional_ptr<AttachedDatabase> attached;
		if (con.context->transaction.HasActiveTransaction()) {
			attached = manager.GetDatabase(*con.context, Identifier(catalog));
		} else {
			current = manager.GetDatabase(Identifier(catalog));
			attached = current.get();
		}
		if (!attached || attached->oid != committed_attachment.GetIndex()) {
			throw CatalogException("Could not publish '%s': DuckLake catalog '%s' was detached or attached again "
			                       "after the refresh committed its data. The next refresh recomputes the view.",
			                       published, catalog);
		}
		attachment = attached->oid;
	} else {
		attachment = AttachmentId(*con.context->db, catalog);
	}
	// The newest snapshot committed to the catalog from this database: the refresh's own commit, or a later
	// one in which its maintenance table is unchanged, since refreshes of one view are serialized. An empty
	// refresh can have no commit of its own; its maintenance is unchanged.
	auto quoted_catalog = SqlUtils::QuoteIdentifier(catalog);
	auto current_snapshot = "(SELECT id FROM " + quoted_catalog + ".current_snapshot())";
	auto what = "the committed snapshot for publication '" + published + "'";
	auto snapshot = SingleSnapshotId(con,
	                                 "SELECT COALESCE((SELECT id FROM " + quoted_catalog +
	                                     ".last_committed_snapshot()), " + current_snapshot + ")",
	                                 what);
	while (!reservation.TryReserve(*con.context->db, attachment, snapshot)) {
		// An expiry selected snapshots through this one while it was not pinned yet, and may still remove it.
		// The snapshot current now holds the same maintenance table, and no expiry has selected it: DuckLake
		// never selects the newest snapshot.
		auto newest = SingleSnapshotId(con, "SELECT " + current_snapshot, what);
		if (newest <= snapshot) {
			throw CatalogException("Could not publish '%s': snapshot %lld of DuckLake catalog '%s' is being "
			                       "expired and this transaction reads no later one. Retry the statement.",
			                       published, snapshot, catalog);
		}
		OPENIVM_DEBUG_PRINT("[PUBLISH] Snapshot %s is expiring; pinning %s to snapshot %s\n",
		                    to_string(snapshot).c_str(), published.c_str(), to_string(newest).c_str());
		snapshot = newest;
	}
	OPENIVM_DEBUG_PRINT("[PUBLISH] Pinning %s to committed maintenance snapshot\n", published.c_str());
	return PinnedPublicationSQL(published, data_table, query, snapshot);
}

string PublishedSourceViewName(string source_name) {
	if (StringUtil::StartsWith(source_name, openivm::DELTA_PREFIX)) {
		source_name = source_name.substr(strlen(openivm::DELTA_PREFIX));
	}
	for (auto prefix : {openivm::DATA_TABLE_PREFIX, openivm::VISIBLE_TABLE_PREFIX}) {
		if (StringUtil::StartsWith(source_name, prefix)) {
			return source_name.substr(strlen(prefix));
		}
	}
	return source_name;
}

bool PublishedDeltaHasConsumers(Connection &con, const string &view_name, const string &prefix,
                                const string &metadata_table, const vector<string> &delta_metadata_tables) {
	auto delta_name = SqlUtils::DeltaName(PublishedViewName(view_name));
	auto consumers = RefreshMetadata::BuildDeltaConsumersSQL(prefix + SqlUtils::QuoteIdentifier(delta_name), delta_name,
	                                                         metadata_table, delta_metadata_tables);
	auto probe = SqlUtils::QueryOrThrow(con, "SELECT EXISTS (" + consumers + ")",
	                                    "Could not read consumers of published view '%s': %s", view_name);
	return probe->Collection().GetValue(0, 0).GetValue<bool>();
}

string BuildPublishViewSQL(const string &view_name, const string &prefix, const string &query,
                           const vector<string> &columns, const vector<LogicalType> &column_types, bool ducklake,
                           const string &metadata_table, const vector<string> &scope_columns,
                           const string &timestamp_sql, SqlDialect dialect, const string &appended_rows,
                           const string &scope_rows, const vector<string> &delta_metadata_tables, bool consumers_absent,
                           bool direct_native_refresh, const RowIdentity &identity, const string &previous_rows) {
	auto quote = [&](const string &name) {
		return DialectQuoteIdent(name, dialect);
	};
	auto visible = prefix + quote(PublishedViewName(view_name));
	auto delta_name = SqlUtils::DeltaName(PublishedViewName(view_name));
	auto delta = prefix + quote(delta_name);
	// A direct native refresh already checked for consumers under the mutation gate.
	// Reusable programs must still check when they execute.
	string consumer_filter;
	if (!ducklake && !direct_native_refresh) {
		consumer_filter = " WHERE EXISTS (" +
		                  RefreshMetadata::BuildDeltaConsumersSQL(delta, delta_name, metadata_table,
		                                                          delta_metadata_tables, "", "", dialect) +
		                  ")";
	}
	const bool shared_storage = !previous_rows.empty();
	D_ASSERT(!shared_storage || (scope_columns.empty() && appended_rows.empty()));
	auto next = shared_storage
	                ? visible
	                : (dialect == SqlDialect::SPARK ? prefix : "") + quote("openivm_publish_next_" + view_name);
	auto changes = (dialect == SqlDialect::SPARK ? prefix : "") + quote("openivm_publish_changes_" + view_name);
	// Without consumers the guarded delta INSERT writes nothing and the cleanup deletes every
	// row, which a plain DELETE does without either statement's work.
	string clear_delta = consumers_absent && !ducklake ? "DELETE FROM " + delta + ";\n" : "";
	bool write_delta = !ducklake && clear_delta.empty();
	vector<string> quoted_columns;
	for (auto &column : columns) {
		quoted_columns.push_back(quote(column));
	}
	auto column_list = StringUtil::Join(quoted_columns, ", ");
	if (!appended_rows.empty()) {
		// The projection compiler supplies the exact rows appended to maintenance
		// state, including bag expansion and the refresh timestamp filter. Reuse
		// them instead of scanning and diffing the entire published relation.
		auto projection = StringUtil::Join(columns, ", ", [&](const string &column) {
			return column == openivm::PUBLISHED_ORDINAL_COL ? "CAST(0 AS BIGINT) AS " + quote(column) : quote(column);
		});
		auto rows = "SELECT " + projection + " FROM (" + appended_rows + ") appended_rows";
		string sql = "INSERT INTO " + visible + " " + rows + ";\n";
		if (write_delta) {
			auto timestamp = timestamp_sql.empty() ? openivm::UTC_NOW_SQL : timestamp_sql;
			sql += "INSERT INTO " + delta + " (" + column_list +
			       ", openivm_multiplicity, openivm_timestamp) SELECT *, 1::INTEGER, " + timestamp + " FROM (" + rows +
			       ") published_rows" + consumer_filter + ";\n";
			sql +=
			    RefreshMetadata::BuildDeltaCleanupSQL(delta, delta_name, metadata_table, nullptr, delta_metadata_tables,
			                                          "", "", "", dialect == SqlDialect::DUCKDB, dialect);
		}
		OPENIVM_DEBUG_PRINT("[PUBLISH] Appending visible projection delta for %s\n", view_name.c_str());
		return sql + clear_delta;
	}
	D_ASSERT(columns.size() == column_types.size());
	case_insensitive_map_t<string> output_collations;
	if (ducklake && dialect == SqlDialect::DUCKDB) {
		for (idx_t i = 0; i < columns.size(); i++) {
			if (SqlUtils::IsCollatedString(column_types[i], "")) {
				output_collations.emplace(columns[i], StringType::GetCollation(column_types[i]));
			}
		}
	}
	auto null_safe_match = [&](const vector<string> &match_columns, bool scope_keys) {
		return StringUtil::Join(match_columns, match_columns.size(), " AND ", [&](const string &column) {
			auto quoted = quote(column);
			auto left = "v." + quoted;
			auto right = "d." + quoted;
			auto match = output_collations.find(column);
			if (match != output_collations.end()) {
				// Scope by the logical partition collation, then replace the exact physical spelling.
				auto collate = " COLLATE " + quote(scope_keys ? match->second : "binary");
				left += collate;
				right += collate;
			}
			return left + " IS NOT DISTINCT FROM " + right;
		});
	};
	string equality = shared_storage ? string() : null_safe_match(columns, false);
	string scope = null_safe_match(scope_columns, true);
	string scoped_query = query;
	const auto &old_relation = previous_rows.empty() ? visible : previous_rows;
	string old_query = "SELECT * FROM " + old_relation;
	if (!scope.empty()) {
		OPENIVM_DEBUG_PRINT("[PUBLISH] Scoping %s by %zu affected columns\n", view_name.c_str(), scope_columns.size());
		auto raw_delta = scope_rows.empty() ? prefix + quote(SqlUtils::DeltaName(view_name)) : scope_rows;
		// The native executor disables deliminator for deeply nested maintenance
		// SQL. Express the semijoin directly to avoid grouping all target rows
		// merely to decorrelate an EXISTS predicate.
		auto predicate = dialect == SqlDialect::DUCKDB
		                     ? " SEMI JOIN " + raw_delta + " d ON " + scope
		                     : " WHERE EXISTS (SELECT 1 FROM " + raw_delta + " d WHERE " + scope + ")";
		scoped_query = "SELECT v.* FROM (" + query + ") v" + predicate;
		old_query = "SELECT v.* FROM " + old_relation + " v" + predicate;
	}
	// Diff the visible output, not the base query. In particular LIMIT refill and
	// HAVING threshold crossings must retract the previously published rows.
	string create = dialect == SqlDialect::SPARK ? "CREATE TABLE " : "CREATE TEMP TABLE ";
	string sql;
	if (!shared_storage) {
		sql = create + next + " AS " + scoped_query + ";\n";
	}
	auto weight = quote("openivm_publish_weight");
	// Keep sign-only and spelling-only changes when computing the published delta.
	vector<string> encoded_columns;
	vector<string> encoded_keys;
	vector<string> decoded_columns;
	string witnesses;
	idx_t representation_keys = 0;
	for (idx_t index = 0; index < columns.size(); index++) {
		const auto &column = quoted_columns[index];
		const auto &type = column_types[index];
		if (dialect == SqlDialect::SPARK && !type.IsFloating()) {
			auto encoded = SqlUtils::SparkFloatingValueSQL(column, type);
			if (encoded != column) {
				// Spark normalizes nested floating values in GROUP BY keys and in the returned rows.
				if (encoded_columns.empty()) {
					encoded_columns = encoded_keys = decoded_columns = quoted_columns;
				}
				encoded_columns[index] = encoded + " AS " + column;
				encoded_keys[index] = std::move(encoded);
				decoded_columns[index] = SqlUtils::SparkFloatingValueSQL(column, type, true) + " AS " + column;
			}
		}
		if (identity.KeySQL(column, type).empty()) {
			auto key = SqlUtils::ComparisonIdentitySQL(column, type, dialect, identity.collation);
			if (!key.empty()) {
				witnesses += ", " + key;
				representation_keys++;
			}
		}
	}
	OPENIVM_DEBUG_PRINT("[PUBLISH] Retained %zu representation grouping keys (collation '%s') for %s\n",
	                    representation_keys, identity.collation.c_str(), view_name.c_str());
	const bool encode = !encoded_columns.empty();
	auto group_list =
	    (encode ? StringUtil::Join(encoded_keys, ", ") : identity.KeyList(columns, column_types, "", quote)) +
	    witnesses;
	auto group_columns =
	    encode ? StringUtil::Join(encoded_columns, ", ") : identity.GroupedSelect(columns, column_types, "", quote);
	auto grouped = "SELECT " + group_columns + ", SUM(" + weight + ") AS " + weight +
	               " FROM (SELECT *, CAST(-1 AS BIGINT) AS " + weight + " FROM (" + old_query +
	               ") old_rows UNION ALL SELECT *, CAST(1 AS BIGINT) FROM " + next + ") signed_rows GROUP BY " +
	               group_list + " HAVING SUM(" + weight + ") <> 0";
	if (encode) {
		grouped = "SELECT " + StringUtil::Join(decoded_columns, ", ") + ", " + weight + " FROM (" + grouped +
		          ") openivm_encoded_rows";
	}
	if (!shared_storage) {
		sql += create + changes + " AS " + grouped + ";\n";
	}
	if (write_delta) {
		string timestamp = timestamp_sql.empty() ? openivm::UTC_NOW_SQL : timestamp_sql;
		auto delta_columns = StringUtil::Join(quoted_columns, ", ", [](const string &column) { return "c." + column; });
		auto expansion = SqlUtils::BuildRowRepetitionSQL("abs(c." + weight + ")", "repetitions", dialect);
		sql += "INSERT INTO " + delta + " (" + column_list + ", openivm_multiplicity, openivm_timestamp) SELECT " +
		       delta_columns + ", CAST(sign(c." + weight + ") AS INTEGER), " + timestamp + " FROM " +
		       (shared_storage ? "(" + grouped + ")" : changes) + " c" + expansion + consumer_filter + ";\n";
	}
	// Shared storage already contains the new rows. A separate publication
	// replaces only affected bags, preserving its physical relation identity.
	if (!shared_storage) {
		if (dialect == SqlDialect::DUCKDB) {
			sql += "DELETE FROM " + visible + " AS v USING " + changes + " d WHERE " + equality + ";\n";
			sql += "INSERT INTO " + visible + " SELECT v.* FROM " + next + " v SEMI JOIN " + changes + " d ON " +
			       equality + ";\n";
		} else {
			sql += "DELETE FROM " + visible + " AS v WHERE EXISTS (SELECT 1 FROM " + changes + " d WHERE " + equality +
			       ");\n";
			sql += "INSERT INTO " + visible + " SELECT v.* FROM " + next + " v WHERE EXISTS (SELECT 1 FROM " + changes +
			       " d WHERE " + equality + ");\n";
		}
	}
	if (!shared_storage && !direct_native_refresh) {
		// A private refresh connection discards its temporary stages when it closes.
		sql += "DROP TABLE " + changes + ";\nDROP TABLE " + next + ";\n";
	}
	if (write_delta) {
		sql += RefreshMetadata::BuildDeltaCleanupSQL(delta, delta_name, metadata_table, nullptr, delta_metadata_tables,
		                                             "", "", "", dialect == SqlDialect::DUCKDB, dialect);
	}
	OPENIVM_DEBUG_PRINT("[PUBLISH] Compiled visible-row publication for %s\n", view_name.c_str());
	return sql + clear_delta;
}

string BuildSharedProjectionDeltaSQL(const string &view_name, const string &prefix, const string &appended_rows,
                                     const vector<string> &publication_columns, const string &metadata_table,
                                     const vector<string> &delta_metadata_tables, const string &net_table,
                                     bool consumers_absent) {
	auto name = SqlUtils::DeltaName(PublishedViewName(view_name));
	auto target = prefix + SqlUtils::QuoteIdentifier(name);
	if (consumers_absent) {
		return "DELETE FROM " + target + ";\n";
	}
	auto columns = SqlUtils::JoinQuotedColumns(publication_columns);
	auto consumers = RefreshMetadata::BuildDeltaConsumersSQL(target, name, metadata_table, delta_metadata_tables);
	string source;
	if (net_table.empty()) {
		D_ASSERT(!appended_rows.empty());
		// Downstream row-based consumers need one signed record per appended copy.
		source = "SELECT *, CAST(1 AS INTEGER) AS openivm_multiplicity FROM (" + appended_rows + ") openivm_appended";
	} else {
		auto repeats = SqlUtils::BuildRowRepetitionSQL("abs(n._net)", "repetitions", SqlDialect::DUCKDB);
		source = "SELECT n.*, CAST(sign(n._net) AS INTEGER) AS openivm_multiplicity FROM " + net_table + " n" + repeats;
	}
	auto sql = "INSERT INTO " + target + " (" + columns + ", openivm_multiplicity, openivm_timestamp) SELECT " +
	           columns + ", openivm_multiplicity, " + openivm::UTC_NOW_SQL + " FROM (SELECT *, CAST(0 AS BIGINT) AS " +
	           openivm::PUBLISHED_ORDINAL_COL + " FROM (" + source + ") signed_rows) openivm_pending WHERE EXISTS (" +
	           consumers + ");\n";
	if (!net_table.empty()) {
		sql += "DROP TABLE " + net_table + ";\n";
	}
	return sql + RefreshMetadata::BuildDeltaCleanupSQL(target, name, metadata_table, nullptr, delta_metadata_tables, "",
	                                                   "", "", true);
}

} // namespace duckdb
