#include "keboola_schema.hpp"
#include "keboola_table.hpp"
#include "keboola_compat.hpp"
#include "http/query_service_client.hpp"
#include "util/sql_generator.hpp"

#include <algorithm>
#include <future>
#include <vector>

#include "duckdb/common/exception.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/parser/parsed_data/create_function_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/create_sequence_info.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/parser/parsed_data/create_copy_function_info.hpp"
#include "duckdb/parser/parsed_data/create_pragma_function_info.hpp"
#include "duckdb/parser/parsed_data/create_collation_info.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/common/enums/on_entry_not_found.hpp"
#include "duckdb/parser/parsed_data/alter_info.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/string_util.hpp"

#include <algorithm>

namespace duckdb {

// ---------------------------------------------------------------------------
// Helper: convert a Keboola column DuckDB type string to LogicalType
// ---------------------------------------------------------------------------

static LogicalType StringToLogicalType(const std::string &type_str) {
    const auto t = StringUtil::Upper(type_str);
    if (t == "VARCHAR")     return LogicalType::VARCHAR;
    if (t == "BIGINT")      return LogicalType::BIGINT;
    if (t == "DOUBLE")      return LogicalType::DOUBLE;
    if (t == "BOOLEAN")     return LogicalType::BOOLEAN;
    if (t == "DATE")        return LogicalType::DATE;
    if (t == "TIMESTAMP")   return LogicalType::TIMESTAMP;
    if (t == "TIMESTAMPTZ") return LogicalType::TIMESTAMP_TZ;
    if (t == "TIME")        return LogicalType::TIME;
    if (t == "BLOB")        return LogicalType::BLOB;
    if (t == "INTEGER")     return LogicalType::INTEGER;
    if (t == "FLOAT")       return LogicalType::FLOAT;

    // DECIMAL(p,s)
    if (t.substr(0, 7) == "DECIMAL") {
        auto lp = t.find('(');
        auto rp = t.find(')');
        if (lp != std::string::npos && rp != std::string::npos) {
            auto inner = t.substr(lp + 1, rp - lp - 1);
            auto comma = inner.find(',');
            if (comma != std::string::npos) {
                try {
                    uint8_t prec = static_cast<uint8_t>(std::stoi(inner.substr(0, comma)));
                    uint8_t scale = static_cast<uint8_t>(std::stoi(inner.substr(comma + 1)));
                    return LogicalType::DECIMAL(prec, scale);
                } catch (...) {}
            }
        }
        return LogicalType::DOUBLE;
    }

    // Fallback
    return LogicalType::VARCHAR;
}

// ---------------------------------------------------------------------------
// Constructor
// ---------------------------------------------------------------------------

KeboolaSchemaEntry::KeboolaSchemaEntry(Catalog &catalog, CreateSchemaInfo &info,
                                       KeboolaBucketInfo bucket,
                                       std::shared_ptr<KeboolaConnection> connection)
    : SchemaCatalogEntry(catalog, info),
      bucket_(std::move(bucket)),
      connection_(std::move(connection)) {
    BuildTableEntries(catalog);
}

// ---------------------------------------------------------------------------
// MakeTableEntry — build a KeboolaTableEntry from KeboolaTableInfo
// ---------------------------------------------------------------------------

unique_ptr<KeboolaTableEntry> KeboolaSchemaEntry::MakeTableEntry(
    Catalog &catalog, const KeboolaTableInfo &tbl) {

    CreateTableInfo create_info;
    // NameToString: Catalog::GetName() returns a plain string on v1.5.x and
    // an Identifier on DuckDB main.
    keboola_compat::SetQualifiedName(create_info, keboola_compat::NameToString(catalog.GetName()),
                                     bucket_.id, tbl.name);

    // Descriptions surface as DuckDB comments (duckdb_tables().comment,
    // information_schema.columns.column_comment); an empty one stays NULL.
    if (!tbl.description.empty()) {
        create_info.comment = Value(tbl.description);
    }

    for (auto &col : tbl.columns) {
        LogicalType dtype = StringToLogicalType(col.duckdb_type);
        auto column = keboola_compat::MakeColumnDefinition(col.name, dtype);
        if (!col.description.empty()) {
            column.SetComment(Value(col.description));
        }
        create_info.columns.AddColumn(std::move(column));
    }

    // Expose Keboola's internal _timestamp column for incremental sync.
    // This system column tracks when each row was last modified and is
    // available in the Query Service workspace.
    // We add it to both CreateTableInfo (DuckDB catalog) and a KeboolaTableInfo
    // copy (scan projection) in a single pass.
    bool has_timestamp = false;
    for (auto &col : tbl.columns) {
        if (col.name == "_timestamp") {
            has_timestamp = true;
            break;
        }
    }

    KeboolaTableInfo tbl_copy = tbl;
    if (!has_timestamp) {
        KeboolaColumnInfo ts_col;
        ts_col.name = "_timestamp";
        ts_col.duckdb_type = "TIMESTAMP";
        ts_col.keboola_type = "TIMESTAMP";
        ts_col.nullable = true;
        ts_col.description = "Row-level modification timestamp (Keboola system column)";

        auto ts_column = keboola_compat::MakeColumnDefinition(ts_col.name, LogicalType::TIMESTAMP);
        ts_column.SetComment(Value(ts_col.description));
        create_info.columns.AddColumn(std::move(ts_column));
        tbl_copy.columns.push_back(std::move(ts_col));
        // Mark the injection so write paths can exclude the column — it is
        // not part of the user-defined schema and typed tables reject it.
        tbl_copy.timestamp_injected = true;
    }

    return make_uniq<KeboolaTableEntry>(catalog, *this, create_info, tbl_copy, connection_);
}

// ---------------------------------------------------------------------------
// BuildTableEntries — creates KeboolaTableEntry objects from bucket metadata
// ---------------------------------------------------------------------------

void KeboolaSchemaEntry::BuildTableEntries(Catalog &catalog) {
    for (auto &tbl : bucket_.tables) {
        auto entry = MakeTableEntry(catalog, tbl);
        std::string lower_name = StringUtil::Lower(tbl.name);
        tables_[lower_name] = std::move(entry);
    }
    // If tables were pre-loaded via ListBuckets at ATTACH time, mark as fresh so
    // Scan does not immediately re-fetch (saves one HTTP round-trip per bucket).
    if (!bucket_.tables.empty()) {
        last_refresh_ = std::chrono::steady_clock::now();
    }
}

// ---------------------------------------------------------------------------
// RefreshTables — per-bucket refresh (faster than full ListBuckets)
// ---------------------------------------------------------------------------

void KeboolaSchemaEntry::RefreshTables() {
    // Throttle: skip if refreshed within the last 2 seconds to avoid API hammering.
    static constexpr int64_t REFRESH_THROTTLE_MS = 2000;
    auto now = std::chrono::steady_clock::now();
    {
        std::lock_guard<std::mutex> guard(tables_mutex_);
        if (last_refresh_ != std::chrono::steady_clock::time_point{}) {
            auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                now - last_refresh_).count();
            if (elapsed_ms < REFRESH_THROTTLE_MS) {
                return;
            }
        }
    }

    std::vector<KeboolaTableInfo> fresh_tables;
    try {
        fresh_tables = connection_->storage_client->FetchBucketTables(bucket_.id);
    } catch (...) {
        return; // leave existing cache intact on network errors
    }

    std::lock_guard<std::mutex> guard(tables_mutex_);
    last_refresh_ = std::chrono::steady_clock::now();

    auto &catalog = ParentCatalog();
    for (auto &tbl : fresh_tables) {
        // Propagate the parent bucket's link/Snowflake metadata onto each
        // table — FetchBucketTables only sees /tables, not the bucket itself.
        tbl.is_linked   = bucket_.is_linked;
        tbl.sf_database = bucket_.sf_database;
        tbl.sf_schema   = bucket_.sf_schema;

        std::string lower_name = StringUtil::Lower(tbl.name);
        if (tables_.find(lower_name) == tables_.end()) {
            bucket_.tables.push_back(tbl);
            tables_[lower_name] = MakeTableEntry(catalog, tbl);
        }
    }
}

// ---------------------------------------------------------------------------
// LookupEntry
// ---------------------------------------------------------------------------

optional_ptr<CatalogEntry> KeboolaSchemaEntry::LookupEntry(
    CatalogTransaction /*transaction*/,
    const EntryLookupInfo &lookup_info) {

    if (lookup_info.GetCatalogType() != CatalogType::TABLE_ENTRY) {
        return nullptr;
    }

    const auto name = StringUtil::Lower(lookup_info.GetEntryName());
    if (auto *entry = ResolveTableTypes(name)) {
        return entry;
    }

    // Table not found — refresh from the Storage API once and retry.
    // This handles tables created after ATTACH (e.g. with module-scoped connections).
    RefreshTables();
    return ResolveTableTypes(name);
}

// ---------------------------------------------------------------------------
// ResolveTableTypes — lazy column types of one table
// ---------------------------------------------------------------------------

//! Table list V2 gives no types for untyped tables and typed tables with a null
//! definition; they are read from the table detail the first time a table is
//! looked up by name. Catalog scans (information_schema, duckdb_tables) list
//! such a table with provisional VARCHAR columns until then, so listing a
//! project never costs a request per table.
KeboolaTableEntry *KeboolaSchemaEntry::ResolveTableTypes(const std::string &lower_name) {
    auto find_raw = [&]() {
        return std::find_if(bucket_.tables.begin(), bucket_.tables.end(),
                            [&](const KeboolaTableInfo &t) { return StringUtil::Lower(t.name) == lower_name; });
    };
    {
        std::lock_guard<std::mutex> guard(tables_mutex_);
        auto it = tables_.find(lower_name);
        if (it == tables_.end()) {
            return nullptr;
        }
        if (!it->second->GetKeboolaTableInfo().types_pending) {
            return it->second.get();
        }
    }

    // One resolution at a time: a second lookup of the same table waits here
    // and then finds it resolved, so its detail is read once.
    std::lock_guard<std::mutex> resolving(resolve_mutex_);
    KeboolaTableInfo resolved;
    const KeboolaTableEntry *pending_entry = nullptr;
    {
        std::lock_guard<std::mutex> guard(tables_mutex_);
        auto it = tables_.find(lower_name);
        if (it == tables_.end()) {
            return nullptr;
        }
        if (!it->second->GetKeboolaTableInfo().types_pending) {
            return it->second.get();
        }
        auto raw = find_raw();
        if (raw == bucket_.tables.end()) {
            return it->second.get();
        }
        resolved = *raw;
        pending_entry = it->second.get();
    }

    // A failed detail request does not fail the lookup: DROP / CREATE ... IF
    // [NOT] EXISTS need no column types. The entry carries the failure instead,
    // and every statement that reads or writes rows reports it.
    const KeboolaTableInfo provisional = resolved;
    std::string failure;
    bool exists = true;
    try {
        exists = connection_->storage_client->ResolveColumnTypes(resolved);
    } catch (const std::exception &e) {
        failure = e.what();
        resolved = provisional;
    }

    std::lock_guard<std::mutex> guard(tables_mutex_);
    auto it = tables_.find(lower_name);
    if (it == tables_.end()) {
        return nullptr; // dropped while the detail was read
    }
    // The name may now belong to another table (dropped and created again
    // while the detail was read): that entry is current, the detail is not.
    // Retired entries stay alive, so the pointer comparison cannot match a
    // recycled address.
    if (it->second.get() != pending_entry) {
        return it->second.get();
    }
    if (!exists) {
        // Dropped since the list was read: report it as not found, as a
        // lookup of any other missing table does.
        retired_entries_.push_back(std::move(it->second));
        tables_.erase(it);
        bucket_.tables.erase(
            std::remove_if(bucket_.tables.begin(), bucket_.tables.end(),
                           [&](const KeboolaTableInfo &t) { return StringUtil::Lower(t.name) == lower_name; }),
            bucket_.tables.end());
        return nullptr;
    }
    if (failure.empty()) {
        auto raw = find_raw();
        if (raw != bucket_.tables.end()) {
            *raw = resolved;
        }
    } else {
        // bucket_.tables keeps the pending row, so the next lookup retries.
        resolved.types_error = failure;
    }
    retired_entries_.push_back(std::move(it->second));
    it->second = MakeTableEntry(ParentCatalog(), resolved);
    return it->second.get();
}

// ---------------------------------------------------------------------------
// Scan
// ---------------------------------------------------------------------------

void KeboolaSchemaEntry::Scan(ClientContext & /*context*/, CatalogType type,
                               const std::function<void(CatalogEntry &)> &callback) {
    Scan(type, callback);
}

void KeboolaSchemaEntry::Scan(CatalogType type,
                               const std::function<void(CatalogEntry &)> &callback) {
    if (type != CatalogType::TABLE_ENTRY) {
        return;
    }
    RefreshTables(); // lazily pick up tables created after ATTACH (throttled)
    // The callback runs on a snapshot, outside the table lock.
    for (auto &named : ListTableEntries()) {
        callback(*named.second);
    }
}

// ---------------------------------------------------------------------------
// DDL: CreateTable
// ---------------------------------------------------------------------------

optional_ptr<CatalogEntry> KeboolaSchemaEntry::CreateTable(
    CatalogTransaction /*transaction*/, BoundCreateTableInfo &info) {

    auto &create_info = info.base->Cast<CreateTableInfo>();

    // Linked buckets are owned by another project — the Storage API rejects
    // table creation in them.
    if (bucket_.is_linked) {
        throw NotImplementedException(
            "CREATE TABLE in linked bucket '%s' is not supported "
            "(linked buckets are read-only — create tables in the source project)",
            bucket_.id);
    }

    // Handle IF NOT EXISTS: if the table already exists, return it silently
    const std::string table_name = keboola_compat::GetTableString(create_info);
    std::string lower_name = StringUtil::Lower(table_name);
    {
        std::lock_guard<std::mutex> guard(tables_mutex_);
        auto existing = tables_.find(lower_name);
        if (existing != tables_.end()) {
            if (create_info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ||
                create_info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
                return existing->second.get();
            }
            throw CatalogException("Table with name \"%s\" already exists in schema \"%s\"",
                                   table_name, bucket_.id);
        }
    }

    // Build column definitions for the Storage API
    std::vector<std::pair<std::string, std::string>> col_defs;
    for (const auto &col : create_info.columns.Logical()) {
        col_defs.push_back({keboola_compat::NameToString(col.GetName()), col.GetType().ToString()});
    }

    // Extract PRIMARY KEY columns from DDL constraints
    std::vector<std::string> primary_keys;
    for (const auto &constraint : create_info.constraints) {
        if (constraint->type == ConstraintType::UNIQUE) {
            const auto &uc = constraint->Cast<UniqueConstraint>();
            if (uc.IsPrimaryKey()) {
                if (uc.HasIndex()) {
                    primary_keys.push_back(keboola_compat::NameToString(
                        create_info.columns.GetColumn(uc.GetIndex()).GetName()));
                } else {
                    primary_keys = keboola_compat::NamesToStrings(uc.GetColumnNames());
                }
                break;
            }
        }
    }

    // Create the table via Storage API
    KeboolaTableInfo table_info = connection_->storage_client->CreateTable(
        bucket_.id, table_name, col_defs, primary_keys);

    std::lock_guard<std::mutex> guard(tables_mutex_);

    // Also update the local bucket_ tables list so it stays in sync
    bucket_.tables.push_back(table_info);

    // Build and store catalog entry
    auto &catalog = ParentCatalog();
    auto entry = MakeTableEntry(catalog, table_info);
    auto *ptr = entry.get();
    tables_[lower_name] = std::move(entry);

    return ptr;
}

// ---------------------------------------------------------------------------
// DDL: DropEntry
// ---------------------------------------------------------------------------

void KeboolaSchemaEntry::DropEntry(ClientContext & /*context*/, DropInfo &info) {
    if (info.type == CatalogType::TABLE_ENTRY) {
        const std::string &table_name = info.GetQualifiedName().Name().GetIdentifierName();
        std::string lower_name = StringUtil::Lower(table_name);
        std::string table_id;
        {
            std::lock_guard<std::mutex> guard(tables_mutex_);
            auto it = tables_.find(lower_name);
            if (it == tables_.end()) {
                if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
                    return; // IF EXISTS — silently do nothing
                }
                throw CatalogException("Table with name \"%s\" not found in schema \"%s\"",
                                       table_name, bucket_.id);
            }
            // The full table ID (e.g. "in.c-crm.contacts")
            table_id = it->second->GetKeboolaTableInfo().id;
        }

        // Drop via Storage API
        connection_->storage_client->DropTable(table_id);

        std::lock_guard<std::mutex> guard(tables_mutex_);
        // Remove from local cache; the entry stays alive in case a binder holds it
        auto it = tables_.find(lower_name);
        if (it != tables_.end()) {
            retired_entries_.push_back(std::move(it->second));
            tables_.erase(it);
        }

        // Also remove from bucket_.tables
        bucket_.tables.erase(
            std::remove_if(bucket_.tables.begin(), bucket_.tables.end(),
                           [&](const KeboolaTableInfo &t) {
                               return StringUtil::Lower(t.name) == lower_name;
                           }),
            bucket_.tables.end());
    }
    // Non-table DROP types (INDEX, VIEW, etc.) are not supported
}

void KeboolaSchemaEntry::Alter(CatalogTransaction /*transaction*/, AlterInfo & /*info*/) {
    throw NotImplementedException("ALTER is not yet supported in the Keboola extension");
}

// ---------------------------------------------------------------------------
// Phase 6: SNAPSHOT — PullTable / PullAllTables
// ---------------------------------------------------------------------------

void KeboolaSchemaEntry::PullTable(ClientContext & /*context*/, const std::string &table_name,
                                    const std::string &filter, const std::string &changed_since) {
    std::string lower_name = StringUtil::Lower(table_name);
    auto *found = ResolveTableTypes(lower_name);
    if (!found) {
        throw CatalogException("Table \"%s\" not found in schema \"%s\"",
                               table_name, bucket_.id);
    }

    KeboolaTableEntry &entry = *found;
    entry.ThrowIfTypesUnresolved();
    const KeboolaTableInfo &tbl_info = entry.GetKeboolaTableInfo();

    // Build SELECT * SQL using the same quoting as the normal scan path.
    std::string sql = KeboolaSqlGenerator::BuildSelectSql(tbl_info, {}, nullptr, -1);

    // Append user-supplied WHERE filter if provided.
    // NOTE: `filter` is raw SQL by design — the caller (keboola_pull) passes user-written
    // WHERE clauses verbatim. This is acceptable because the user already has full SQL
    // access through DuckDB; there is no privilege escalation.
    if (!filter.empty()) {
        sql += " WHERE (" + filter + ")";
    }

    // Append changed_since filter (AND with existing WHERE if both are present).
    if (!changed_since.empty()) {
        if (!filter.empty()) {
            sql += " AND ";
        } else {
            sql += " WHERE ";
        }
        sql += "\"_timestamp\" >= " + KeboolaSqlGenerator::EscapeStringLiteral(changed_since);
    }

    QueryServiceClient qsc(
        connection_->service_urls.query_url,
        connection_->token,
        connection_->branch_id,
        connection_->workspace_id
    );

    QueryServiceResult result;
    try {
        result = qsc.ExecuteQuery(sql);
    } catch (const std::exception &e) {
        throw IOException("keboola_pull: failed to pull table '%s': %s",
                          tbl_info.id, std::string(e.what()));
    }

    entry.SetSnapshotData(std::move(result.rows), std::move(result.null_mask));
}

void KeboolaSchemaEntry::PullAllTables(ClientContext &context) {
    // Pull tables in parallel (up to 8 concurrent HTTP requests) to avoid
    // timing out on large projects.
    static constexpr int MAX_CONCURRENT = 8;

    std::vector<std::string> names;
    for (auto &named : ListTableEntries()) {
        names.push_back(named.second->GetKeboolaTableInfo().name);
    }

    for (size_t i = 0; i < names.size(); i += MAX_CONCURRENT) {
        std::vector<std::future<void>> futures;
        const size_t end = std::min(i + static_cast<size_t>(MAX_CONCURRENT), names.size());
        for (size_t j = i; j < end; j++) {
            std::string name = names[j];  // copy — captured by value in lambda
            futures.push_back(std::async(std::launch::async, [this, &context, name]() {
                try {
                    PullTable(context, name);
                } catch (const std::exception &) {
                    // Skip tables that fail to pull; they remain in live mode.
                }
            }));
        }
        for (auto &f : futures) {
            f.wait();
        }
    }
}

// ---------------------------------------------------------------------------
// Unsupported operations
// ---------------------------------------------------------------------------

optional_ptr<CatalogEntry> KeboolaSchemaEntry::CreateIndex(CatalogTransaction /*transaction*/,
                                                            CreateIndexInfo & /*info*/,
                                                            TableCatalogEntry & /*table*/) {
    throw NotImplementedException("Keboola extension does not support CREATE INDEX");
}

optional_ptr<CatalogEntry> KeboolaSchemaEntry::CreateFunction(CatalogTransaction /*transaction*/,
                                                               CreateFunctionInfo & /*info*/) {
    throw NotImplementedException("Keboola extension does not support CREATE FUNCTION");
}

optional_ptr<CatalogEntry> KeboolaSchemaEntry::CreateView(CatalogTransaction /*transaction*/,
                                                           CreateViewInfo & /*info*/) {
    throw NotImplementedException("Keboola extension does not support CREATE VIEW");
}

optional_ptr<CatalogEntry> KeboolaSchemaEntry::CreateSequence(CatalogTransaction /*transaction*/,
                                                               CreateSequenceInfo & /*info*/) {
    throw NotImplementedException("Keboola extension does not support CREATE SEQUENCE");
}

optional_ptr<CatalogEntry> KeboolaSchemaEntry::CreateTableFunction(
    CatalogTransaction /*transaction*/, CreateTableFunctionInfo & /*info*/) {
    throw NotImplementedException("Keboola extension does not support CREATE TABLE FUNCTION");
}

optional_ptr<CatalogEntry> KeboolaSchemaEntry::CreateCopyFunction(
    CatalogTransaction /*transaction*/, CreateCopyFunctionInfo & /*info*/) {
    throw NotImplementedException("Keboola extension does not support CREATE COPY FUNCTION");
}

optional_ptr<CatalogEntry> KeboolaSchemaEntry::CreatePragmaFunction(
    CatalogTransaction /*transaction*/, CreatePragmaFunctionInfo & /*info*/) {
    throw NotImplementedException("Keboola extension does not support CREATE PRAGMA FUNCTION");
}

optional_ptr<CatalogEntry> KeboolaSchemaEntry::CreateCollation(
    CatalogTransaction /*transaction*/, CreateCollationInfo & /*info*/) {
    throw NotImplementedException("Keboola extension does not support CREATE COLLATION");
}

optional_ptr<CatalogEntry> KeboolaSchemaEntry::CreateType(CatalogTransaction /*transaction*/,
                                                           CreateTypeInfo & /*info*/) {
    throw NotImplementedException("Keboola extension does not support CREATE TYPE");
}

} // namespace duckdb
