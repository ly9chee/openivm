#include "core/attachment_uses.hpp"
#include "core/openivm_debug.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/database_path_and_type.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_attach.hpp"
#include "duckdb/planner/operator/logical_detach.hpp"

#include <algorithm>

namespace duckdb {

static optional_idx AttachedId(DatabaseInstance &db, const string &catalog) {
	auto attached = DatabaseManager::Get(db).GetDatabase(Identifier(catalog));
	return attached ? optional_idx(attached->oid) : optional_idx();
}

shared_ptr<AttachmentUseRegistry> AttachmentUseRegistry::Get(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<AttachmentUseRegistry>(ObjectType());
}

void AttachmentUseRegistry::Acquire(idx_t attachment, const string &catalog, const string &operation) {
	lock_guard<mutex> guard(lock);
	if (detaching.count(catalog)) {
		throw CatalogException("Cannot %s: a DETACH or ATTACH OR REPLACE of catalog '%s' is running. Retry after it "
		                       "has finished.",
		                       operation, catalog);
	}
	users[attachment].push_back(operation);
}

void AttachmentUseRegistry::Release(idx_t attachment, const string &operation) {
	lock_guard<mutex> guard(lock);
	auto entry = users.find(attachment);
	if (entry == users.end()) {
		return;
	}
	auto &operations = entry->second;
	auto position = std::find(operations.begin(), operations.end(), operation);
	if (position != operations.end()) {
		operations.erase(position);
	}
	if (operations.empty()) {
		users.erase(entry);
	}
}

void AttachmentUseRegistry::BeginDetach(optional_idx attachment, const string &catalog, const string &statement) {
	lock_guard<mutex> guard(lock);
	auto entry = attachment.IsValid() ? users.find(attachment.GetIndex()) : users.end();
	if (entry != users.end() && !entry->second.empty()) {
		throw CatalogException("Cannot %s '%s': OpenIVM is using it to %s. Retry after that has finished.", statement,
		                       catalog, entry->second.front());
	}
	detaching[catalog]++;
}

void AttachmentUseRegistry::EndDetach(const string &catalog) {
	lock_guard<mutex> guard(lock);
	auto entry = detaching.find(catalog);
	if (entry != detaching.end() && --entry->second == 0) {
		detaching.erase(entry);
	}
}

AttachmentUse::AttachmentUse(DatabaseInstance &db, string operation_p)
    : db(db), registry(AttachmentUseRegistry::Get(db)), operation(std::move(operation_p)) {
}

AttachmentUse::~AttachmentUse() {
	for (auto &attachment : attachments) {
		registry->Release(attachment.second, operation);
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
	while (true) {
		auto current = AttachedId(db, catalog);
		if (!current.IsValid()) {
			// Nothing to keep: the operation fails where it reads the name.
			return optional_idx();
		}
		if (expected.IsValid() && current.GetIndex() != expected.GetIndex()) {
			throw stale();
		}
		registry->Acquire(current.GetIndex(), catalog, operation);
		// The name may have moved to another attachment between the lookup and the use. Once the use is recorded
		// no DETACH of the attachment succeeds, so the name keeps it.
		auto confirmed = AttachedId(db, catalog);
		if (confirmed.IsValid() && confirmed.GetIndex() == current.GetIndex()) {
			attachments.emplace_back(catalog, current.GetIndex());
			return current;
		}
		registry->Release(current.GetIndex(), operation);
		if (expected.IsValid()) {
			throw stale();
		}
	}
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

QueryAttachmentUses::~QueryAttachmentUses() {
	QueryAttachmentUses::QueryEnd();
}

AttachmentUse &QueryAttachmentUses::Use(ClientContext &context, const string &operation) {
	uses.push_back(make_uniq<AttachmentUse>(*context.db, operation));
	return *uses.back();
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
	for (auto &catalog : detaching) {
		registry->EndDetach(catalog);
	}
	detaching.clear();
}

void QueryAttachmentUses::GuardDetach(PlannerExtensionInput &input, BoundStatement &statement) {
	if (!statement.plan) {
		return;
	}
	auto &context = input.context;
	string catalog;
	string kind;
	if (statement.plan->type == LogicalOperatorType::LOGICAL_DETACH) {
		catalog = statement.plan->Cast<LogicalDetach>().info->name.GetIdentifierName();
		kind = "DETACH";
	} else if (statement.plan->type == LogicalOperatorType::LOGICAL_ATTACH) {
		auto &info = *statement.plan->Cast<LogicalAttach>().info;
		if (info.on_conflict != OnCreateConflict::REPLACE_ON_CONFLICT) {
			// A plain ATTACH can only take a name no database holds; it cannot replace one in use.
			return;
		}
		catalog = info.name.GetIdentifierName();
		if (catalog.empty()) {
			// The name ATTACH derives from the path, as PhysicalAttach derives it.
			auto path = info.path;
			string db_type;
			DBPathAndType::ExtractExtensionPrefix(path, db_type);
			catalog =
			    AttachedDatabase::ExtractDatabaseName(path, FileSystem::GetFileSystem(context)).GetIdentifierName();
		}
		kind = "ATTACH OR REPLACE";
	} else {
		return;
	}
	// The mark lasts until the end of this query; a prepared statement checks again when it executes.
	input.binder.GetStatementProperties().always_require_rebind = true;
	auto &state = Get(context);
	if (!state.registry) {
		state.registry = AttachmentUseRegistry::Get(*context.db);
	}
	state.registry->BeginDetach(AttachedId(*context.db, catalog), catalog, kind);
	state.detaching.push_back(catalog);
	OPENIVM_DEBUG_PRINT("[ATTACHMENT] %s of %s admitted\n", kind.c_str(), catalog.c_str());
}

} // namespace duckdb
