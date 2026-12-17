#pragma once

#include "duckdb.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "duckdb/storage/object_cache.hpp"

namespace duckdb {

// A refresh, CREATE MATERIALIZED VIEW and snapshot expiry read and write the databases their catalogs name in
// several transactions, on several connections. Another connection could detach such a name and attach another
// database under it in between, so that a later step reads, writes or cleans up in that other database. While an
// operation uses an attachment, DETACH of it and ATTACH OR REPLACE of its name are refused; an operation does not
// start to use an attachment that is being detached. Neither waits for the other. An attachment is its id, which
// this database never reuses.
class AttachmentUseRegistry : public ObjectCacheEntry {
public:
	static string ObjectType() {
		return "openivm_attachment_uses";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx(); // Uses must never be evicted.
	}
	static shared_ptr<AttachmentUseRegistry> Get(DatabaseInstance &db);

	// Records that `operation` uses `attachment`, which `catalog` names. Throws when a statement is detaching
	// that name.
	void Acquire(idx_t attachment, const string &catalog, const string &operation);
	void Release(idx_t attachment, const string &operation);
	// Throws when an operation uses `attachment`, which `catalog` names now and `statement` (DETACH or ATTACH OR
	// REPLACE) would detach. Otherwise no operation starts to use an attachment under `catalog` until EndDetach: the
	// statement detaches whatever the name holds when it executes.
	void BeginDetach(optional_idx attachment, const string &catalog, const string &statement);
	void EndDetach(const string &catalog);

private:
	mutex lock;
	// The operations using each attachment, one entry per use.
	unordered_map<idx_t, vector<string>> users;
	// The number of statements detaching each name.
	case_insensitive_map_t<idx_t> detaching;
};

// The attachments one operation uses, until it is destroyed.
class AttachmentUse {
public:
	// `operation` completes "OpenIVM is using it to ...", for instance "refresh materialized view 'dl.sales'".
	AttachmentUse(DatabaseInstance &db, string operation);
	~AttachmentUse();
	AttachmentUse(const AttachmentUse &) = delete;
	AttachmentUse &operator=(const AttachmentUse &) = delete;

	// Uses the attachment `catalog` names and returns its id; invalid for an empty name or one not attached. With
	// `expected`, the attachment must be that one. A name this operation already uses must still name the same
	// attachment: the operation stays on the attachment it started with.
	optional_idx Add(const string &catalog, optional_idx expected = optional_idx());
	// Throws unless every catalog this operation uses still names its attachment. The refusal of DETACH makes this
	// hold; checking it costs a lookup per name.
	void Require() const;
	// Whether Require would succeed.
	bool Unchanged() const;
	// The attachment this operation uses under `catalog`; invalid when it uses none.
	optional_idx Attachment(const string &catalog) const;

private:
	DatabaseInstance &db;
	shared_ptr<AttachmentUseRegistry> registry;
	string operation;
	vector<pair<string, idx_t>> attachments;
};

// Uses that last until the end of the current query, as CREATE MATERIALIZED VIEW and snapshot expiry span the
// planning and the execution of their statement. Also ends the DETACH marks of the query's statements.
class QueryAttachmentUses : public ClientContextState {
public:
	static QueryAttachmentUses &Get(ClientContext &context);
	static optional_ptr<QueryAttachmentUses> TryGet(ClientContext &context);
	~QueryAttachmentUses() override;

	// A new use by `operation` until the end of this query.
	AttachmentUse &Use(ClientContext &context, const string &operation);
	// The attachment a use of this query holds under `catalog`; invalid when none does.
	optional_idx Attachment(const string &catalog) const;
	// Whether every use of this query still finds its attachments under their names.
	bool Unchanged() const;
	void QueryEnd() override;

	// Refuses a DETACH or ATTACH OR REPLACE statement bound in this query that would detach an attachment in use, and
	// otherwise keeps operations off that attachment until the end of the query (post-bind hook).
	static void GuardDetach(PlannerExtensionInput &input, BoundStatement &statement);

private:
	vector<unique_ptr<AttachmentUse>> uses;
	shared_ptr<AttachmentUseRegistry> registry;
	vector<string> detaching;
};

} // namespace duckdb
