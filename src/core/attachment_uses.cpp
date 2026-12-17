#include "core/attachment_uses.hpp"
#include "core/openivm_debug.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/database_path_and_type.hpp"
#include "duckdb/parser/parsed_data/alter_database_info.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_alter.hpp"
#include "duckdb/planner/operator/logical_attach.hpp"
#include "duckdb/planner/operator/logical_detach.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"

#include <algorithm>

namespace duckdb {

static optional_idx AttachedId(DatabaseInstance &db, const string &catalog) {
	auto attached = DatabaseManager::Get(db).GetDatabase(Identifier(catalog));
	return attached ? optional_idx(attached->oid) : optional_idx();
}

shared_ptr<AttachmentUseRegistry> AttachmentUseRegistry::Get(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<AttachmentUseRegistry>(ObjectType());
}

optional_idx AttachmentUseRegistry::Acquire(DatabaseInstance &db, const string &catalog, const string &operation,
                                            optional_idx expected) {
	lock_guard<mutex> guard(lock);
	if (detaching.count(catalog)) {
		throw CatalogException("Cannot %s: a DETACH, ATTACH OR REPLACE or rename of catalog '%s' is running. Retry "
		                       "after it has finished.",
		                       operation, catalog);
	}
	// Read under the lock: a statement that changes what the name holds marks it under the lock first.
	auto attachment = AttachedId(db, catalog);
	if (attachment.IsValid() && (!expected.IsValid() || expected.GetIndex() == attachment.GetIndex())) {
		users[attachment.GetIndex()].push_back(operation);
		name_users[catalog].push_back(operation);
	}
	return attachment;
}

template <class MAP, class KEY>
static void RemoveUse(MAP &map, const KEY &key, const string &operation) {
	auto entry = map.find(key);
	if (entry == map.end()) {
		return;
	}
	auto &operations = entry->second;
	auto position = std::find(operations.begin(), operations.end(), operation);
	if (position != operations.end()) {
		operations.erase(position);
	}
	if (operations.empty()) {
		map.erase(entry);
	}
}

void AttachmentUseRegistry::Release(idx_t attachment, const string &catalog, const string &operation) {
	lock_guard<mutex> guard(lock);
	RemoveUse(users, attachment, operation);
	RemoveUse(name_users, catalog, operation);
}

void AttachmentUseRegistry::BeginDetach(DatabaseInstance &db, const vector<string> &catalogs, const string &statement) {
	lock_guard<mutex> guard(lock);
	for (auto &catalog : catalogs) {
		auto attachment = AttachedId(db, catalog);
		// The attachment the name holds, and the name itself: an operation keeps using it by name.
		auto by_attachment = attachment.IsValid() ? users.find(attachment.GetIndex()) : users.end();
		auto by_name = name_users.find(catalog);
		const string *operation = nullptr;
		if (by_attachment != users.end() && !by_attachment->second.empty()) {
			operation = &by_attachment->second.front();
		} else if (by_name != name_users.end() && !by_name->second.empty()) {
			operation = &by_name->second.front();
		}
		if (operation) {
			throw CatalogException("Cannot %s '%s': OpenIVM is using it to %s. Retry after that has finished.",
			                       statement, catalog, *operation);
		}
	}
	for (auto &catalog : catalogs) {
		detaching[catalog]++;
	}
}

void AttachmentUseRegistry::EndDetach(const vector<string> &catalogs) {
	lock_guard<mutex> guard(lock);
	for (auto &catalog : catalogs) {
		auto entry = detaching.find(catalog);
		if (entry != detaching.end() && --entry->second == 0) {
			detaching.erase(entry);
		}
	}
}

AttachmentUse::AttachmentUse(DatabaseInstance &db_p, string operation_p)
    : db(db_p), registry(AttachmentUseRegistry::Get(db_p)), operation(std::move(operation_p)) {
}

AttachmentUse::~AttachmentUse() {
	for (auto &attachment : attachments) {
		registry->Release(attachment.second, attachment.first, operation);
	}
}

optional_idx AttachmentUse::Add(const string &catalog, optional_idx expected) {
	if (catalog.empty()) {
		return optional_idx();
	}
	auto stale = [&]() {
		return CatalogException("Cannot %s: catalog '%s' was detached or attached again meanwhile. Retry the "
		                        "statement.",
		                        operation, catalog);
	};
	auto held = Attachment(catalog);
	if (held.IsValid()) {
		auto current = AttachedId(db, catalog);
		if (!current.IsValid() || current.GetIndex() != held.GetIndex() ||
		    (expected.IsValid() && expected.GetIndex() != held.GetIndex())) {
			throw stale();
		}
		return held;
	}
	auto attachment = registry->Acquire(db, catalog, operation, expected);
	if (!attachment.IsValid()) {
		if (expected.IsValid()) {
			throw stale();
		}
		// Nothing to keep: the operation fails where it reads the name.
		return optional_idx();
	}
	if (expected.IsValid() && attachment.GetIndex() != expected.GetIndex()) {
		throw stale();
	}
	attachments.emplace_back(catalog, attachment.GetIndex());
	return attachment;
}

bool AttachmentUse::Unchanged() const {
	for (auto &attachment : attachments) {
		auto current = AttachedId(db, attachment.first);
		if (!current.IsValid() || current.GetIndex() != attachment.second) {
			return false;
		}
	}
	return true;
}

void AttachmentUse::Require() const {
	for (auto &attachment : attachments) {
		auto current = AttachedId(db, attachment.first);
		if (!current.IsValid() || current.GetIndex() != attachment.second) {
			throw CatalogException("Cannot %s: catalog '%s' was detached or attached again meanwhile. Retry the "
			                       "statement.",
			                       operation, attachment.first);
		}
	}
}

optional_idx AttachmentUse::TransactionAttachment(ClientContext &context, const string &catalog) {
	if (catalog.empty() || !context.transaction.HasActiveTransaction()) {
		return optional_idx();
	}
	auto database = MetaTransaction::Get(context).GetReferencedDatabase(Identifier(catalog));
	// The connection's temporary database and the system catalog are not attached by name: nothing to compare.
	if (!database || database->IsTemporary() || database->IsSystem()) {
		return optional_idx();
	}
	return database->oid;
}

optional_idx AttachmentUse::Attachment(const string &catalog) const {
	for (auto &attachment : attachments) {
		if (StringUtil::CIEquals(attachment.first, catalog)) {
			return attachment.second;
		}
	}
	return optional_idx();
}

static constexpr const char *QUERY_ATTACHMENT_USES = "openivm_query_attachment_uses";

QueryAttachmentUses &QueryAttachmentUses::Get(ClientContext &context) {
	return *context.registered_state->GetOrCreate<QueryAttachmentUses>(QUERY_ATTACHMENT_USES);
}

optional_ptr<QueryAttachmentUses> QueryAttachmentUses::TryGet(ClientContext &context) {
	return context.registered_state->Get<QueryAttachmentUses>(QUERY_ATTACHMENT_USES).get();
}

// Whether a statement of a query runs: planning outside one (ExtractPlan, Prepare, a pragma's expansion) has no
// query end to release a use at.
static bool InQuery(ClientContext &context) {
	return context.transaction.HasActiveTransaction() && context.transaction.GetActiveQuery() != MAXIMUM_QUERY_ID;
}

AttachmentUse &QueryAttachmentUses::Use(ClientContext &context, const string &operation,
                                        unique_ptr<AttachmentUse> &local) {
	if (!InQuery(context)) {
		local = make_uniq<AttachmentUse>(*context.db, operation);
		return *local;
	}
	auto &state = Get(context);
	state.uses.push_back(make_uniq<AttachmentUse>(*context.db, operation));
	return *state.uses.back();
}

idx_t QueryAttachmentUses::AddProgram(ClientContext &context, const AttachmentUse &compiled, const string &operation) {
	auto &state = Get(context);
	auto id = state.next_program++;
	state.programs[id] = Program {operation, compiled.Attachments()};
	return id;
}

void QueryAttachmentUses::StartProgram(ClientContext &context, idx_t id) {
	auto &state = Get(context);
	auto entry = state.programs.find(id);
	if (entry == state.programs.end() || !InQuery(context)) {
		throw InvalidInputException("OpenIVM refresh program %d is not running in this transaction", id);
	}
	auto program = std::move(entry->second);
	state.programs.erase(entry);
	state.uses.push_back(make_uniq<AttachmentUse>(*context.db, program.operation));
	auto &use = *state.uses.back();
	for (auto &attachment : program.attachments) {
		// Throws if the name was detached or attached again since the program was compiled.
		if (!use.Add(attachment.first, attachment.second).IsValid()) {
			throw CatalogException("Cannot %s: catalog '%s' was detached meanwhile. Retry the statement.",
			                       program.operation, attachment.first);
		}
	}
}

void QueryAttachmentUses::TransactionCommit(MetaTransaction &transaction, ClientContext &context) {
	programs.clear();
}

void QueryAttachmentUses::TransactionRollback(MetaTransaction &transaction, ClientContext &context) {
	programs.clear();
}

optional_idx QueryAttachmentUses::Attachment(const string &catalog) const {
	for (auto &use : uses) {
		auto attachment = use->Attachment(catalog);
		if (attachment.IsValid()) {
			return attachment;
		}
	}
	return optional_idx();
}

bool QueryAttachmentUses::Unchanged() const {
	return std::all_of(uses.begin(), uses.end(), [](const unique_ptr<AttachmentUse> &use) { return use->Unchanged(); });
}

void QueryAttachmentUses::QueryEnd() {
	uses.clear();
}

namespace {

struct AttachmentGuardState : public GlobalSourceState {
	bool finished = false;
};

// Runs the statement's own operator between BeginDetach and EndDetach, so the check and the change of the name
// happen while no operation can start to use it. A statement that is only planned marks nothing.
class PhysicalAttachmentGuard : public PhysicalOperator {
public:
	PhysicalAttachmentGuard(PhysicalPlan &physical_plan, PhysicalOperator &statement_p, vector<string> catalogs_p,
	                        string kind_p)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, statement_p.GetTypes(), 1),
	      statement(statement_p), catalogs(std::move(catalogs_p)), kind(std::move(kind_p)) {
	}

	bool IsSource() const override {
		return true;
	}

	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override {
		return make_uniq<AttachmentGuardState>();
	}

	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override {
		auto &state = input.global_state.Cast<AttachmentGuardState>();
		if (state.finished) {
			return SourceResultType::FINISHED;
		}
		state.finished = true;
		auto &db = *context.client.db;
		auto registry = AttachmentUseRegistry::Get(db);
		registry->BeginDetach(db, catalogs, kind);
		OPENIVM_DEBUG_PRINT("[ATTACHMENT] %s of %s admitted\n", kind.c_str(), catalogs.front().c_str());
		try {
			auto statement_state = statement.GetGlobalSourceState(context.client);
			auto statement_local = statement.GetLocalSourceState(context, *statement_state);
			InterruptState interrupt;
			OperatorSourceInput statement_input {*statement_state, *statement_local, interrupt};
			while (statement.GetData(context, chunk, statement_input) == SourceResultType::HAVE_MORE_OUTPUT) {
				chunk.Reset();
			}
		} catch (...) {
			registry->EndDetach(catalogs);
			throw;
		}
		registry->EndDetach(catalogs);
		return SourceResultType::FINISHED;
	}

	vector<const_reference<PhysicalOperator>> GetSources() const override {
		return {*this};
	}

private:
	PhysicalOperator &statement;
	const vector<string> catalogs;
	const string kind;
};

class LogicalAttachmentGuard : public LogicalExtensionOperator {
public:
	LogicalAttachmentGuard(unique_ptr<LogicalOperator> statement_p, vector<string> catalogs_p, string kind_p)
	    : statement(std::move(statement_p)), catalogs(std::move(catalogs_p)), kind(std::move(kind_p)) {
	}

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		return planner.Make<PhysicalAttachmentGuard>(planner.CreatePlan(*statement), catalogs, kind);
	}

	vector<ColumnBinding> GetColumnBindings() override {
		return statement->GetColumnBindings();
	}

	bool RequireOptimizer() const override {
		return false;
	}

	bool SupportSerialization() const override {
		return false;
	}

	string GetName() const override {
		return "OPENIVM_ATTACHMENT_GUARD";
	}

protected:
	void ResolveTypes() override {
		statement->ResolveOperatorTypes();
		types = statement->types;
	}

private:
	unique_ptr<LogicalOperator> statement;
	const vector<string> catalogs;
	const string kind;
};

} // namespace

// Wraps `plan`, or the operator under it that changes which database a name holds (as under EXPLAIN ANALYZE), in a
// LogicalAttachmentGuard.
static void GuardNameChanges(ClientContext &context, unique_ptr<LogicalOperator> &plan) {
	vector<string> catalogs;
	string kind;
	if (plan->type == LogicalOperatorType::LOGICAL_DETACH) {
		catalogs.push_back(plan->Cast<LogicalDetach>().info->name.GetIdentifierName());
		kind = "DETACH";
	} else if (plan->type == LogicalOperatorType::LOGICAL_ATTACH) {
		auto &info = *plan->Cast<LogicalAttach>().info;
		auto catalog = info.name.GetIdentifierName();
		if (catalog.empty()) {
			// The name ATTACH derives from the path, as PhysicalAttach derives it: a type prefix of the path (such as
			// `duckdb:`) is stripped only when no TYPE option is given.
			auto path = info.path;
			AttachOptions options(info.options, DBConfig::GetConfig(context).options.access_mode);
			if (options.db_type.empty()) {
				DBPathAndType::ExtractExtensionPrefix(path, options.db_type);
			}
			catalog =
			    AttachedDatabase::ExtractDatabaseName(path, FileSystem::GetFileSystem(context)).GetIdentifierName();
		}
		catalogs.push_back(catalog);
		// Also a plain ATTACH of a name that holds a database: that database can be an uncommitted ATTACH, whose
		// rollback detaches it before this ATTACH installs its own.
		kind = info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? "ATTACH OR REPLACE" : "ATTACH";
	} else if (plan->type == LogicalOperatorType::LOGICAL_ALTER) {
		auto &info = *plan->Cast<LogicalAlter>().info;
		if (info.type != AlterType::ALTER_DATABASE ||
		    info.Cast<AlterDatabaseInfo>().alter_database_type != AlterDatabaseType::RENAME_DATABASE) {
			return;
		}
		auto &rename = info.Cast<RenameDatabaseInfo>();
		// Both names: the old one loses its database, and the new one must not be taken up meanwhile.
		catalogs.push_back(rename.GetQualifiedName().Catalog().GetIdentifierName());
		catalogs.push_back(rename.new_name.GetIdentifierName());
		kind = "rename";
	} else {
		for (auto &child : plan->children) {
			GuardNameChanges(context, child);
		}
		return;
	}
	plan = make_uniq<LogicalAttachmentGuard>(std::move(plan), std::move(catalogs), std::move(kind));
}

void QueryAttachmentUses::GuardDetach(PlannerExtensionInput &input, BoundStatement &statement) {
	if (statement.plan) {
		GuardNameChanges(input.context, statement.plan);
	}
}

} // namespace duckdb
