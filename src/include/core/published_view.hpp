#pragma once

#include "core/metadata_location.hpp"
#include "core/sql_utils.hpp"
#include "duckdb.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "sql_dialect.hpp"

namespace duckdb {

// The public relation is a stable scan boundary. Its schema contains only user
// columns, independent of the maintenance plan's helper columns and filters.
string PublishedViewName(const string &view_name);
string PublishedSourceViewName(string source_name);
// Each snapshot publication pins one DuckLake snapshot. CALL ducklake_expire_snapshots keeps
// DuckLake's selection minus those pins (pre-bind hook); any expiry that would still remove one is refused
// when it is bound (post-bind hook), whether or not the optimizer runs.
void RetainPublicationSnapshotsBeforeExpiry(PlannerExtensionInput &input, SQLStatement &statement);
void VerifyExpiryRetainsPublications(PlannerExtensionInput &input, BoundStatement &statement);
bool IsSnapshotPublication(ClientContext &context, const string &catalog, const string &schema,
                           const string &view_name);
// The DuckLake snapshot the publication of `view_name` pins as the transaction of `context` reads it; -1 when
// the view has no snapshot publication.
int64_t PublishedSnapshot(ClientContext &context, const string &catalog, const string &schema, const string &view_name);
bool SharesNativePublicationStorage(ClientContext &context, const string &catalog, const string &schema,
                                    const string &view_name);

// Coordinates snapshot publication with snapshot expiry in one database. A publication chooses its snapshot
// before the view pinned to it commits, and an expiry selects snapshots before it removes them, so neither
// can read the other's choice from the catalog. A catalog is the attachment's id, not its name: a name
// attached again can be another lake. The state of a detached attachment is dropped once its reservations are
// released: its id is never used again.
class PublicationPins : public ObjectCacheEntry {
public:
	static string ObjectType() {
		return "openivm_publication_pins";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx(); // Reservations must never be evicted.
	}

	// Reserves `snapshot` of `catalog` for a publication. Fails when an expiry has selected that snapshot or
	// a later one: it may remove the snapshot after this call.
	bool TryReserve(DatabaseInstance &db, idx_t catalog, int64_t snapshot);
	void Release(idx_t catalog, int64_t snapshot);
	// The reserved snapshots of `catalog`, for an expiry that selected `selection`. A snapshot reserved after
	// this call is not in `selection`.
	vector<int64_t> ReservedBeforeExpiry(DatabaseInstance &db, idx_t catalog, const vector<int64_t> &selection);
	// The number of attachments with state, for tests.
	idx_t CatalogCount();

private:
	struct CatalogPins {
		vector<int64_t> reserved;
		// The newest snapshot an expiry has selected.
		int64_t expiring_through = -1;
	};
	// The state of `catalog`, after dropping that of detached attachments without reservations. Called under
	// `lock`; `catalog` was attached when the caller resolved it.
	CatalogPins &Pins(DatabaseInstance &db, idx_t catalog);
	mutex lock;
	unordered_map<idx_t, CatalogPins> catalogs;
};

// Keeps the snapshots chosen for publications out of snapshot expiry while it lives. Destroy it after the
// views pinned to them have committed, when expiry reads the pins from the catalog, or have failed to.
class PublicationPinReservation {
public:
	PublicationPinReservation() = default;
	~PublicationPinReservation();
	PublicationPinReservation(const PublicationPinReservation &) = delete;
	PublicationPinReservation &operator=(const PublicationPinReservation &) = delete;

	// Reserves `snapshot` of the attachment with id `attachment`.
	bool TryReserve(DatabaseInstance &db, idx_t attachment, int64_t snapshot);

private:
	shared_ptr<PublicationPins> pins;
	vector<pair<idx_t, int64_t>> reserved;
};

// The statement that pins `published` to a snapshot holding the committed maintenance table. `reservation`
// protects that snapshot from expiry until the statement has committed. With `committed_attachment`, the id of
// the attachment that committed the maintenance table, `con` is in the transaction that runs the statement:
// the snapshot is read from that attachment, which the transaction keeps, and the call fails when `catalog` now
// names another one.
string BuildSnapshotPublicationSQL(Connection &con, const string &catalog, const string &published,
                                   const string &data_table, const string &query,
                                   PublicationPinReservation &reservation,
                                   optional_idx committed_attachment = optional_idx());
string BuildPublishViewSQL(const string &view_name, const string &prefix, const string &query,
                           const vector<string> &columns, const vector<LogicalType> &column_types, bool ducklake,
                           const string &metadata_table, const vector<string> &scope_columns = {},
                           const string &timestamp_sql = "", SqlDialect dialect = SqlDialect::DUCKDB,
                           const string &appended_rows = "", const string &scope_rows = "",
                           const vector<string> &delta_metadata_tables = {}, bool consumers_absent = false,
                           bool direct_native_refresh = false, const RowIdentity &identity = {},
                           const string &previous_rows = "");
// Whether any view consumes the visible delta, read with the predicate the publication SQL embeds.
bool PublishedDeltaHasConsumers(Connection &con, const string &view_name, const string &prefix,
                                const string &metadata_table, const vector<string> &delta_metadata_tables);
string BuildSharedProjectionDeltaSQL(const string &view_name, const string &prefix, const string &appended_rows,
                                     const vector<string> &publication_columns, const string &metadata_table,
                                     const vector<string> &delta_metadata_tables, const string &net_table,
                                     bool consumers_absent);

} // namespace duckdb
