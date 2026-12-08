#include "http/storage_api_client.hpp"
#include "http/yyjson_utils.hpp"
#include "keboola_delete.hpp"
#include "util/type_mapper.hpp"

#include "duckdb/common/exception.hpp"

#include <algorithm>
#include <cctype>
#include <stdexcept>
#include <cstring>
#include <string>
#include <vector>
#include <unordered_map>
#include <thread>
#include <chrono>
#include <random>
#include <ctime>
#include <cstdio>

// Key-pair generation backend for snowflake-service-keypair workspaces.
// Windows uses CNG/BCrypt: the vcpkg-built OpenSSL used for HTTPS there is
// MSVC-flavoured, and pulling libcrypto's EVP provider machinery into the
// MinGW-linked extension fails on MSVC-only runtime symbols (__chkstk).
// POSIX reuses OpenSSL, which is already a hard dependency of the HTTPS
// client. WASM has neither — it falls back to the legacy request body.
#if defined(_WIN32)
#include <windows.h>
#include <bcrypt.h>
#define KEBOOLA_CAN_GENERATE_RSA_KEYPAIR 1
#elif defined(CPPHTTPLIB_OPENSSL_SUPPORT)
#include <openssl/evp.h>
#include <openssl/rsa.h>
#include <openssl/pem.h>
#include <openssl/bio.h>
#include <openssl/buffer.h>
#define KEBOOLA_CAN_GENERATE_RSA_KEYPAIR 1
#endif

#ifdef KEBOOLA_CAN_GENERATE_RSA_KEYPAIR
#include "http/rsa_pem.hpp"
#endif

namespace duckdb {

//! Safe helpers that return a default when the value is null or wrong type.
static std::string JsonStrOr(yyjson_val *obj, const char *key, const char *def = "") {
    if (!obj) return def;
    yyjson_val *v = yyjson_obj_get(obj, key);
    if (!v || !yyjson_is_str(v)) return def;
    return yyjson_get_str(v);
}

static bool JsonBoolOr(yyjson_val *obj, const char *key, bool def = false) {
    if (!obj) return def;
    yyjson_val *v = yyjson_obj_get(obj, key);
    if (!v) return def;
    return yyjson_is_true(v);
}

//! Read a field that may be a JSON string OR a JSON integer (e.g. branch/bucket id).
static std::string JsonIdOr(yyjson_val *obj, const char *key, const char *def = "") {
    if (!obj) return def;
    yyjson_val *v = yyjson_obj_get(obj, key);
    if (!v) return def;
    if (yyjson_is_str(v)) return yyjson_get_str(v);
    if (yyjson_is_int(v))  return std::to_string(yyjson_get_sint(v));
    if (yyjson_is_uint(v)) return std::to_string(yyjson_get_uint(v));
    return def;
}

// ---------------------------------------------------------------------------
// Constructor
// ---------------------------------------------------------------------------

StorageApiClient::StorageApiClient(const std::string &url, const std::string &token)
    : http_(url, token) {}

// ---------------------------------------------------------------------------
// VerifyAndDiscover
// ---------------------------------------------------------------------------

KeboolaServiceUrls StorageApiClient::VerifyAndDiscover() {
    std::string body;
    try {
        body = http_.Get("/v2/storage");
    } catch (const std::exception &e) {
        std::string msg(e.what());
        if (msg.find("authentication failed") != std::string::npos ||
            msg.find("HTTP 401") != std::string::npos ||
            msg.find("HTTP 403") != std::string::npos) {
            throw IOException("Keboola authentication failed: invalid token");
        }
        throw IOException("Keboola connection failed: %s", msg);
    }

    auto d = ParseJson(body, "verify-and-discover");
    yyjson_val *root = yyjson_doc_get_root(d.doc);

    KeboolaServiceUrls urls;
    urls.storage_url = JsonStrOr(root, "url");

    // Parse services array
    yyjson_val *services = yyjson_obj_get(root, "services");
    if (services && yyjson_is_arr(services)) {
        size_t idx, max;
        yyjson_val *svc;
        yyjson_arr_foreach(services, idx, max, svc) {
            std::string svc_id  = JsonStrOr(svc, "id");
            std::string svc_url = JsonStrOr(svc, "url");
            if (svc_id == "query") {
                urls.query_url = svc_url;
            } else if (svc_id == "import") {
                urls.importer_url = svc_url;
            }
        }
    }

    return urls;
}

// ---------------------------------------------------------------------------
// ResolveBranch
// ---------------------------------------------------------------------------

KeboolaBranchInfo StorageApiClient::ResolveBranch(const std::string &branch_name) {
    std::string body;
    try {
        body = http_.Get("/v2/storage/dev-branches/");
    } catch (const std::exception &e) {
        throw IOException("Keboola connection failed (list branches): %s", std::string(e.what()));
    }

    auto d = ParseJson(body, "list-branches");
    yyjson_val *root = yyjson_doc_get_root(d.doc);

    if (!yyjson_is_arr(root)) {
        throw IOException("Keboola: unexpected response for dev-branches");
    }

    KeboolaBranchInfo default_branch;
    size_t idx, max;
    yyjson_val *branch;
    yyjson_arr_foreach(root, idx, max, branch) {
        KeboolaBranchInfo info;
        info.id         = JsonIdOr(branch, "id");
        info.name       = JsonStrOr(branch, "name");
        info.is_default = JsonBoolOr(branch, "isDefault");

        if (info.is_default) {
            default_branch = info;
        }

        if (!branch_name.empty()) {
            if (info.name == branch_name || info.id == branch_name) {
                return info;
            }
        }
    }

    if (!branch_name.empty()) {
        throw IOException("Keboola: branch '%s' not found", branch_name);
    }

    if (default_branch.id.empty()) {
        throw IOException("Keboola: no default branch found");
    }
    return default_branch;
}

// ---------------------------------------------------------------------------
// Native table definition (table list V2)
// ---------------------------------------------------------------------------

namespace {

//! One column of a native table definition.
struct NativeColumn {
    std::string description;
    std::string type;
    std::string length;
    std::string basetype;
    bool has_nullable = false;
    bool nullable     = true;
};

//! The parts of a native `definition` object the catalog needs.
struct NativeDefinition {
    std::string description;
    std::unordered_map<std::string, NativeColumn> columns;
};

//! Split a Keboola type length such as "38,9" into precision and scale.
//! Values without a comma leave both at 0, like the type mapper expects.
void ParseTypeLength(const std::string &length, int &precision, int &scale) {
    auto comma = length.find(',');
    if (comma == std::string::npos) {
        return;
    }
    try {
        precision = std::stoi(length.substr(0, comma));
        scale     = std::stoi(length.substr(comma + 1));
    } catch (...) {
        precision = 0;
        scale     = 0;
    }
}

NativeDefinition ParseNativeDefinition(yyjson_val *definition) {
    NativeDefinition result;
    result.description = JsonStrOr(definition, "description");

    yyjson_val *columns = yyjson_obj_get(definition, "columns");
    if (!columns || !yyjson_is_arr(columns)) {
        return result;
    }
    size_t idx, max;
    yyjson_val *column;
    yyjson_arr_foreach(columns, idx, max, column) {
        NativeColumn col;
        yyjson_val *col_def = yyjson_obj_get(column, "definition");
        col.description = JsonStrOr(col_def, "description");
        col.type        = JsonStrOr(col_def, "type");
        col.length      = JsonIdOr(col_def, "length");
        col.basetype    = JsonStrOr(column, "basetype");
        yyjson_val *nullable = col_def ? yyjson_obj_get(col_def, "nullable") : nullptr;
        if (nullable && yyjson_is_bool(nullable)) {
            col.has_nullable = true;
            col.nullable     = yyjson_is_true(nullable);
        }
        result.columns[JsonStrOr(column, "name")] = std::move(col);
    }
    return result;
}

//! Overlay a native definition on a table parsed from a list response.
//! Column types come from the definition for typed tables only; an untyped
//! table's definition carries no types.
void ApplyNativeDefinition(KeboolaTableInfo &table, const NativeDefinition &definition) {
    table.description = definition.description;
    for (auto &col : table.columns) {
        auto it = definition.columns.find(col.name);
        if (it == definition.columns.end()) {
            continue;
        }
        const NativeColumn &native = it->second;
        col.description = native.description;
        // A column with neither a native type nor a base type stays untyped;
        // one with only a base type is typed from it.
        if (!table.is_typed || (native.type.empty() && native.basetype.empty())) {
            continue;
        }
        col.type_known = true;
        int precision = 0;
        int scale     = 0;
        ParseTypeLength(native.length, precision, scale);
        col.keboola_type = native.type;
        if (native.has_nullable) {
            col.nullable = native.nullable;
        }
        col.duckdb_type = MapKeboolaTypeToDuckDB(native.type, native.basetype, precision, scale);
    }
}

//! Percent-encode every byte of a query value that is not an RFC 3986
//! unreserved character.
std::string PercentEncodeQueryValue(const std::string &value) {
    static constexpr char HEX[] = "0123456789ABCDEF";
    std::string out;
    out.reserve(value.size());
    for (unsigned char c : value) {
        if (std::isalnum(c) || c == '-' || c == '.' || c == '_' || c == '~') {
            out += static_cast<char>(c);
        } else {
            out += '%';
            out += HEX[c >> 4];
            out += HEX[c & 0x0F];
        }
    }
    return out;
}

//! Percent-encode the square brackets of a JSON:API query key; every other
//! character of the URLs the server hands back is already URL-safe.
std::string EncodeQueryBrackets(const std::string &path) {
    std::string out;
    out.reserve(path.size() + 8);
    for (char c : path) {
        if (c == '[') {
            out += "%5B";
        } else if (c == ']') {
            out += "%5D";
        } else {
            out += c;
        }
    }
    return out;
}

//! Reduce an absolute `links.next` URL to the path and query the HTTP client takes.
std::string PathFromAbsoluteUrl(const std::string &url) {
    auto scheme = url.find("://");
    if (scheme == std::string::npos) {
        return EncodeQueryBrackets(url);
    }
    auto path_start = url.find('/', scheme + 3);
    if (path_start == std::string::npos) {
        throw IOException("Keboola: table list V2 returned a next link without a path: %s", url);
    }
    return EncodeQueryBrackets(url.substr(path_start));
}

} // namespace

// ---------------------------------------------------------------------------
// Storage-provider type rows of typed tables
// ---------------------------------------------------------------------------

//! Whether a KBC.datatype.nullable row value reads as nullable, the way the
//! table detail reads it: a NULL value is not nullable, and only "1", "true"
//! (any case), true and 1 are.
static bool StorageNullableValue(yyjson_val *value) {
    if (!value || yyjson_is_null(value)) {
        return false;
    }
    if (yyjson_is_bool(value)) {
        return yyjson_is_true(value);
    }
    if (yyjson_is_int(value)) {
        return yyjson_get_sint(value) == 1;
    }
    if (yyjson_is_str(value)) {
        std::string text = yyjson_get_str(value);
        std::transform(text.begin(), text.end(), text.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        return text == "1" || text == "true";
    }
    return false;
}

//! Type a typed-table column from the KBC.datatype.* rows of provider
//! `storage`. The table detail builds a typed table's definition from exactly
//! these rows when its native column fields are incomplete, which is when
//! table list V2 leaves the definition null. A missing nullable row means
//! nullable.
static void ApplyStorageTypeRows(KeboolaColumnInfo &col, yyjson_val *col_meta_arr) {
    std::string kbc_type;
    std::string basetype;
    int precision = 0;
    int scale     = 0;
    col.nullable  = true;

    if (col_meta_arr && yyjson_is_arr(col_meta_arr)) {
        size_t idx, max;
        yyjson_val *row;
        yyjson_arr_foreach(col_meta_arr, idx, max, row) {
            if (JsonStrOr(row, "provider") != "storage") {
                continue;
            }
            std::string key = JsonStrOr(row, "key");
            if (key == "KBC.datatype.type") {
                kbc_type = JsonStrOr(row, "value");
            } else if (key == "KBC.datatype.basetype") {
                basetype = JsonStrOr(row, "value");
            } else if (key == "KBC.datatype.length") {
                ParseTypeLength(JsonIdOr(row, "value"), precision, scale);
            } else if (key == "KBC.datatype.nullable") {
                col.nullable = StorageNullableValue(yyjson_obj_get(row, "value"));
            }
        }
    }

    col.keboola_type = kbc_type;
    col.duckdb_type  = MapKeboolaTypeToDuckDB(kbc_type, basetype, precision, scale);
}

// ---------------------------------------------------------------------------
// ParseTableJsonElement — table detail (ResolveColumnTypes)
// ---------------------------------------------------------------------------

//! Structure, primary key, column names and column types of a table detail. An
//! untyped table reads the KBC.datatype.* rows of any provider; a typed table
//! reads the `storage` rows (of its root source table for an alias that syncs
//! its columns). Descriptions come from table list V2 only.
static KeboolaTableInfo ParseTableJsonElement(yyjson_val *table_json) {
    KeboolaTableInfo table;
    table.id       = JsonStrOr(table_json, "id");
    table.name     = JsonStrOr(table_json, "name");
    table.is_typed = JsonBoolOr(table_json, "isTyped");

    // Derive bucket_id: everything before the last '.' in the table id
    auto last_dot = table.id.rfind('.');
    table.bucket_id = (last_dot != std::string::npos)
                      ? table.id.substr(0, last_dot)
                      : table.id;

    // Primary key
    yyjson_val *pk = yyjson_obj_get(table_json, "primaryKey");
    if (pk && yyjson_is_arr(pk)) {
        size_t pi, pm;
        yyjson_val *pv;
        yyjson_arr_foreach(pk, pi, pm, pv) {
            if (yyjson_is_str(pv)) {
                table.primary_key.push_back(yyjson_get_str(pv));
            }
        }
    }

    // Columns + columnMetadata
    yyjson_val *columns_arr  = yyjson_obj_get(table_json, "columns");
    yyjson_val *col_meta_obj = yyjson_obj_get(table_json, "columnMetadata");

    // An alias that syncs its columns carries its root source table's column
    // metadata in sourceTable.columnMetadata; its column types are the root's.
    yyjson_val *typed_meta_obj = col_meta_obj;
    yyjson_val *source_table   = yyjson_obj_get(table_json, "sourceTable");
    yyjson_val *source_meta    = (source_table && yyjson_is_obj(source_table))
                                     ? yyjson_obj_get(source_table, "columnMetadata")
                                     : nullptr;
    if (source_meta && (yyjson_is_obj(source_meta) || yyjson_is_arr(source_meta))) {
        typed_meta_obj = source_meta;
    }

    if (columns_arr && yyjson_is_arr(columns_arr)) {
        size_t ci, cm;
        yyjson_val *col_name_val;
        yyjson_arr_foreach(columns_arr, ci, cm, col_name_val) {
            if (!yyjson_is_str(col_name_val)) continue;

            KeboolaColumnInfo col;
            col.name = yyjson_get_str(col_name_val);

            if (table.is_typed) {
                ApplyStorageTypeRows(col, (typed_meta_obj && yyjson_is_obj(typed_meta_obj))
                                              ? yyjson_obj_get(typed_meta_obj, col.name.c_str())
                                              : nullptr);
                table.columns.push_back(std::move(col));
                continue;
            }

            std::string kbc_type;
            std::string basetype;
            int precision = 0;
            int scale     = 0;

            if (col_meta_obj && yyjson_is_obj(col_meta_obj)) {
                yyjson_val *col_meta_arr = yyjson_obj_get(col_meta_obj, col.name.c_str());
                if (col_meta_arr && yyjson_is_arr(col_meta_arr)) {
                    size_t cmi, cmm;
                    yyjson_val *cm_entry;
                    yyjson_arr_foreach(col_meta_arr, cmi, cmm, cm_entry) {
                        std::string key   = JsonStrOr(cm_entry, "key");
                        std::string value = JsonStrOr(cm_entry, "value");

                        if (key == "KBC.datatype.type") {
                            kbc_type         = value;
                            col.keboola_type = value;
                        } else if (key == "KBC.datatype.basetype") {
                            basetype = value;
                        } else if (key == "KBC.datatype.length") {
                            ParseTypeLength(value, precision, scale);
                        } else if (key == "KBC.datatype.nullable") {
                            col.nullable = (value != "0" && value != "false");
                        }
                    }
                }
            }

            col.duckdb_type = MapKeboolaTypeToDuckDB(kbc_type, basetype, precision, scale);
            table.columns.push_back(std::move(col));
        }
    }

    return table;
}

// ---------------------------------------------------------------------------
// Table list V2
// ---------------------------------------------------------------------------

//! Items per table list V2 page; the endpoint caps `page[limit]` at 200.
static constexpr int TABLE_LIST_V2_PAGE_LIMIT = 200;

//! Build a table from one table list V2 item. The item carries the structure
//! (`columns`, `primaryKey`) and, through `definition`, descriptions and the
//! native column types. Types stay provisional (VARCHAR, `types_pending`) for
//! an untyped table, whose definition has no types, and for a typed table
//! whose definition is null because not all its column types are native yet.
static KeboolaTableInfo ParseTableListV2Item(yyjson_val *item) {
    KeboolaTableInfo table;
    table.id        = JsonStrOr(item, "id");
    table.name      = JsonStrOr(item, "name");
    table.bucket_id = JsonStrOr(item, "bucketId");
    table.is_typed  = JsonBoolOr(item, "isTyped");
    if (table.bucket_id.empty()) {
        auto last_dot = table.id.rfind('.');
        table.bucket_id = (last_dot != std::string::npos) ? table.id.substr(0, last_dot) : table.id;
    }

    yyjson_val *pk = yyjson_obj_get(item, "primaryKey");
    if (pk && yyjson_is_arr(pk)) {
        size_t pi, pm;
        yyjson_val *pv;
        yyjson_arr_foreach(pk, pi, pm, pv) {
            if (yyjson_is_str(pv)) {
                table.primary_key.push_back(yyjson_get_str(pv));
            }
        }
    }

    yyjson_val *columns = yyjson_obj_get(item, "columns");
    if (columns && yyjson_is_arr(columns)) {
        size_t ci, cm;
        yyjson_val *name;
        yyjson_arr_foreach(columns, ci, cm, name) {
            if (!yyjson_is_str(name)) continue;
            KeboolaColumnInfo col;
            col.name        = yyjson_get_str(name);
            col.duckdb_type = MapKeboolaTypeToDuckDB("", "", 0, 0);
            table.columns.push_back(std::move(col));
        }
    }

    yyjson_val *definition = yyjson_obj_get(item, "definition");
    if (definition && yyjson_is_obj(definition)) {
        ApplyNativeDefinition(table, ParseNativeDefinition(definition));
        // A typed table is final only when the definition types every column;
        // an untyped table's definition never carries types.
        table.types_pending = !table.is_typed ||
            std::any_of(table.columns.begin(), table.columns.end(),
                        [](const KeboolaColumnInfo &col) { return !col.type_known; });
    } else {
        table.description   = JsonStrOr(item, "description");
        table.types_pending = true;
    }
    return table;
}

std::vector<KeboolaTableInfo> StorageApiClient::ListTablesV2(const std::string &bucket_id) {
    std::vector<KeboolaTableInfo> result;
    std::string path = "/v2/storage/branch/default/table-list?include=columns,definition&page%5Blimit%5D=" +
                       std::to_string(TABLE_LIST_V2_PAGE_LIMIT);
    if (!bucket_id.empty()) {
        path += "&filter%5BbucketId%5D=" + PercentEncodeQueryValue(bucket_id);
    }
    while (!path.empty()) {
        std::string body;
        try {
            body = http_.Get(path);
        } catch (const std::exception &e) {
            throw IOException("Keboola connection failed (table list V2): %s", std::string(e.what()));
        }
        auto doc = ParseJson(body, "table-list-v2");
        yyjson_val *root = yyjson_doc_get_root(doc.doc);
        yyjson_val *data = root ? yyjson_obj_get(root, "data") : nullptr;
        if (!data || !yyjson_is_arr(data)) {
            throw IOException("Keboola: unexpected response for table list V2");
        }
        size_t idx, max;
        yyjson_val *item;
        yyjson_arr_foreach(data, idx, max, item) {
            result.push_back(ParseTableListV2Item(item));
        }
        yyjson_val *links = yyjson_obj_get(root, "links");
        yyjson_val *next  = links ? yyjson_obj_get(links, "next") : nullptr;
        path = (next && yyjson_is_str(next)) ? PathFromAbsoluteUrl(yyjson_get_str(next)) : "";
    }
    return result;
}

// ---------------------------------------------------------------------------
// ResolveColumnTypes — types of one table from its detail
// ---------------------------------------------------------------------------

bool StorageApiClient::ResolveColumnTypes(KeboolaTableInfo &table) {
    std::string body;
    try {
        // The detail takes no query parameters; it always carries the column
        // metadata and, for an alias, sourceTable.columnMetadata.
        body = http_.Get("/v2/storage/tables/" + table.id);
    } catch (const KeboolaHttpError &e) {
        if (e.status() == 404) {
            return false; // dropped since it was listed
        }
        throw IOException("Keboola connection failed (table detail '%s'): %s", table.id, std::string(e.what()));
    } catch (const std::exception &e) {
        throw IOException("Keboola connection failed (table detail '%s'): %s", table.id, std::string(e.what()));
    }
    auto doc = ParseJson(body, "table-detail");
    yyjson_val *root = yyjson_doc_get_root(doc.doc);
    if (!root || !yyjson_is_obj(root)) {
        throw IOException("Keboola: unexpected response for table detail '%s'", table.id);
    }

    KeboolaTableInfo detail = ParseTableJsonElement(root);
    std::unordered_map<std::string, const KeboolaColumnInfo *> by_name;
    for (const auto &col : detail.columns) {
        by_name[col.name] = &col;
    }
    for (auto &col : table.columns) {
        auto it = by_name.find(col.name);
        if (col.type_known || it == by_name.end()) {
            continue; // a column the native definition typed keeps its type
        }
        col.keboola_type = it->second->keboola_type;
        col.duckdb_type  = it->second->duckdb_type;
        col.nullable     = it->second->nullable;
    }
    table.types_pending = false;
    return true;
}

// ---------------------------------------------------------------------------
// ListBuckets
// ---------------------------------------------------------------------------

std::vector<KeboolaBucketInfo> StorageApiClient::ListBuckets() {
    // Fetch all buckets in one call
    std::string buckets_body;
    try {
        buckets_body = http_.Get("/v2/storage/buckets");
    } catch (const std::exception &e) {
        throw IOException("Keboola connection failed (list buckets): %s", std::string(e.what()));
    }

    auto bd = ParseJson(buckets_body, "list-buckets");
    yyjson_val *buckets_root = yyjson_doc_get_root(bd.doc);
    if (!yyjson_is_arr(buckets_root)) {
        throw IOException("Keboola: unexpected response for bucket list");
    }

    std::vector<KeboolaBucketInfo> result;
    // Build an index bucket_id → index into result for O(1) lookup when associating tables
    std::unordered_map<std::string, size_t> bucket_idx;

    size_t bidx, bmax;
    yyjson_val *bucket_json;
    yyjson_arr_foreach(buckets_root, bidx, bmax, bucket_json) {
        KeboolaBucketInfo bucket;
        bucket.id          = JsonStrOr(bucket_json, "id");
        bucket.name        = JsonStrOr(bucket_json, "name");
        bucket.stage       = JsonStrOr(bucket_json, "stage");
        bucket.description = JsonStrOr(bucket_json, "description");
        bucket.is_linked   = JsonBoolOr(bucket_json, "isLinkedBucket");

        // backendPath is the Snowflake-side [database, schema] location.
        // For linked buckets it points at the source project's DB; for own
        // buckets it gives the local DB and the bucket's path.  Both forms
        // matter because Snowflake won't resolve linked buckets via their
        // local id — only via the qualified source path.
        yyjson_val *backend_path = yyjson_obj_get(bucket_json, "backendPath");
        if (backend_path && yyjson_is_arr(backend_path) &&
            yyjson_arr_size(backend_path) >= 2) {
            yyjson_val *db_v     = yyjson_arr_get(backend_path, 0);
            yyjson_val *schema_v = yyjson_arr_get(backend_path, 1);
            if (db_v && yyjson_is_str(db_v)) {
                bucket.sf_database = yyjson_get_str(db_v);
            }
            if (schema_v && yyjson_is_str(schema_v)) {
                bucket.sf_schema = yyjson_get_str(schema_v);
            }
        }

        bucket_idx[bucket.id] = result.size();
        result.push_back(std::move(bucket));
    }

    // Table list V2 pages through the whole project in a few requests (no
    // per-bucket N+1) and carries no column metadata.
    // Associate tables with their buckets and propagate the bucket's
    // Snowflake-side metadata onto each table so SQL generators don't need
    // to look up the parent bucket.
    for (auto &table : ListTablesV2("")) {
        auto it = bucket_idx.find(table.bucket_id);
        if (it != bucket_idx.end()) {
            const auto &bucket = result[it->second];
            table.is_linked   = bucket.is_linked;
            table.sf_database = bucket.sf_database;
            table.sf_schema   = bucket.sf_schema;
            result[it->second].tables.push_back(std::move(table));
        }
    }

    return result;
}

// ---------------------------------------------------------------------------
// FetchBucketTables
// ---------------------------------------------------------------------------

std::vector<KeboolaTableInfo> StorageApiClient::FetchBucketTables(const std::string &bucket_id) {
    return ListTablesV2(bucket_id);
}

// ---------------------------------------------------------------------------
// Workspace name prefix for session-scoped workspaces.
// Each ATTACH creates a unique workspace; stale ones are garbage-collected.
// ---------------------------------------------------------------------------

static constexpr const char *WORKSPACE_PREFIX = "duckdb-ext-";

//! Generate a short random hex suffix for workspace names (8 hex chars).
static std::string GenerateSessionSuffix() {
    static thread_local std::mt19937 rng([] {
        std::random_device rd;
        return rd();
    }());
    std::uniform_int_distribution<uint32_t> dist(0, 0xFFFFFFFF);
    uint32_t val = dist(rng);
    char buf[9];
    std::snprintf(buf, sizeof(buf), "%08x", val);
    return std::string(buf);
}

// ---------------------------------------------------------------------------
// GetDefaultBackend
// ---------------------------------------------------------------------------

const StorageApiClient::TokenInfo &StorageApiClient::GetTokenInfo() {
    // The /v2/storage index carries no owner or token info, so this needs the
    // separate token-verify endpoint.
    if (token_info_cached_) {
        return token_info_cache_;
    }
    std::string body = http_.Get("/v2/storage/tokens/verify");
    auto d = ParseJson(body, "verify-token");
    yyjson_val *root  = yyjson_doc_get_root(d.doc);
    yyjson_val *owner = root ? yyjson_obj_get(root, "owner") : nullptr;
    yyjson_val *admin = root ? yyjson_obj_get(root, "admin") : nullptr;
    TokenInfo info;
    info.default_backend = JsonStrOr(owner, "defaultBackend");
    info.token_id        = JsonIdOr(root, "id");
    info.is_limited      = (!admin || yyjson_is_null(admin)) && !JsonBoolOr(root, "canManageBuckets");
    token_info_cache_  = std::move(info);
    token_info_cached_ = true;
    return token_info_cache_;
}

std::string StorageApiClient::GetDefaultBackend() {
    return GetTokenInfo().default_backend;
}

// ---------------------------------------------------------------------------
// CreateSessionWorkspace
// ---------------------------------------------------------------------------

#ifdef KEBOOLA_CAN_GENERATE_RSA_KEYPAIR
//! Escape a string for embedding in a JSON string literal (PEM keys contain
//! newlines, which must become \n inside the request body).
static std::string JsonEscape(const std::string &s) {
    std::string out;
    out.reserve(s.size() + 16);
    for (char c : s) {
        switch (c) {
        case '"':  out += "\\\""; break;
        case '\\': out += "\\\\"; break;
        case '\n': out += "\\n";  break;
        case '\r': out += "\\r";  break;
        case '\t': out += "\\t";  break;
        default:
            if (static_cast<unsigned char>(c) < 0x20) {
                // Remaining control characters need \u00XX to stay valid JSON.
                char hex[8];
                std::snprintf(hex, sizeof(hex), "\\u%04x", static_cast<unsigned char>(c));
                out += hex;
            } else {
                out += c;
            }
            break;
        }
    }
    return out;
}

//! Generate a throwaway RSA-2048 key pair and return the public key as PEM
//! (SubjectPublicKeyInfo). The private key is never serialized or used — the
//! extension talks to the workspace exclusively through the Query Service, so
//! the Snowflake user's own credentials are dead weight. The key material is
//! freed before returning. Returns "" on any failure (caller falls back to
//! the legacy request body).
#if defined(_WIN32)
static std::string GenerateThrowawayRsaPublicKeyPem() {
    std::string pem;
    BCRYPT_ALG_HANDLE alg = nullptr;
    BCRYPT_KEY_HANDLE key = nullptr;
    if (BCryptOpenAlgorithmProvider(&alg, BCRYPT_RSA_ALGORITHM, nullptr, 0) != 0) {
        return pem;
    }
    do {
        if (BCryptGenerateKeyPair(alg, &key, 2048, 0) != 0) {
            break;
        }
        if (BCryptFinalizeKeyPair(key, 0) != 0) {
            break;
        }
        ULONG cb = 0;
        if (BCryptExportKey(key, nullptr, BCRYPT_RSAPUBLIC_BLOB, nullptr, 0, &cb, 0) != 0 || cb == 0) {
            break;
        }
        std::vector<unsigned char> buf(cb);
        if (BCryptExportKey(key, nullptr, BCRYPT_RSAPUBLIC_BLOB, buf.data(), cb, &cb, 0) != 0) {
            break;
        }
        // BCRYPT_RSAPUBLIC_BLOB layout: header, then PublicExponent and
        // Modulus as big-endian byte strings. Validate the buffer is at least
        // header-sized BEFORE reading header fields, and use subtraction (not
        // addition) for the payload bound so the check cannot overflow.
        if (cb < sizeof(BCRYPT_RSAKEY_BLOB)) {
            break;
        }
        auto *hdr = reinterpret_cast<BCRYPT_RSAKEY_BLOB *>(buf.data());
        const ULONG payload_avail = cb - static_cast<ULONG>(sizeof(BCRYPT_RSAKEY_BLOB));
        if (hdr->Magic != BCRYPT_RSAPUBLIC_MAGIC ||
            hdr->cbPublicExp > payload_avail ||
            hdr->cbModulus > payload_avail - hdr->cbPublicExp) {
            break;
        }
        const char *exp = reinterpret_cast<const char *>(buf.data()) + sizeof(BCRYPT_RSAKEY_BLOB);
        const char *mod = exp + hdr->cbPublicExp;
        pem = keboola_rsa::BuildRsaSubjectPublicKeyInfoPem(
            std::string(mod, hdr->cbModulus), std::string(exp, hdr->cbPublicExp));
    } while (false);
    if (key) {
        BCryptDestroyKey(key);
    }
    BCryptCloseAlgorithmProvider(alg, 0);
    return pem;
}
#else
static std::string GenerateThrowawayRsaPublicKeyPem() {
    std::string pem;
    EVP_PKEY *pkey = nullptr;
    EVP_PKEY_CTX *ctx = EVP_PKEY_CTX_new_id(EVP_PKEY_RSA, nullptr);
    if (!ctx) {
        return pem;
    }
    if (EVP_PKEY_keygen_init(ctx) > 0 &&
        EVP_PKEY_CTX_set_rsa_keygen_bits(ctx, 2048) > 0 &&
        EVP_PKEY_keygen(ctx, &pkey) > 0) {
        BIO *bio = BIO_new(BIO_s_mem());
        if (bio) {
            if (PEM_write_bio_PUBKEY(bio, pkey) == 1) {
                BUF_MEM *mem = nullptr;
                BIO_get_mem_ptr(bio, &mem);
                if (mem && mem->data && mem->length > 0) {
                    pem.assign(mem->data, mem->length);
                }
            }
            BIO_free(bio);
        }
    }
    if (pkey) {
        EVP_PKEY_free(pkey);
    }
    EVP_PKEY_CTX_free(ctx);
    return pem;
}
#endif
#endif // KEBOOLA_CAN_GENERATE_RSA_KEYPAIR

//! Connection's 403 for read-only storage access requested by a limited token
//! (DMD-3171): `code` and `params.rule` are its stable contract.
static bool IsReadOnlyStorageRefusal(const KeboolaHttpError &e) {
    if (e.status() != 403 || e.body().empty()) {
        return false;
    }
    yyjson_read_err err;
    yyjson_doc *raw = yyjson_read_opts(const_cast<char *>(e.body().c_str()), e.body().size(),
                                       YYJSON_READ_NOFLAG, nullptr, &err);
    if (!raw) {
        return false;
    }
    YyjsonDoc d(raw);
    yyjson_val *root   = yyjson_doc_get_root(d.doc);
    yyjson_val *params = root ? yyjson_obj_get(root, "params") : nullptr;
    return JsonStrOr(root, "code") == "storage.tokens.customRoleReachRefused" &&
           JsonStrOr(params, "rule") == "workspace.readOnlyStorage";
}

[[noreturn]] static void ThrowReadOnlyStorageRefused() {
    throw IOException(
        "Failed to create Keboola workspace: this Storage API token may not create a workspace with "
        "read-only Storage access (Connection reach rule \"workspace.readOnlyStorage\"), because it has "
        "no admin rights and no \"canManageBuckets\" permission. Use an admin token or a token with "
        "\"canManageBuckets\" to query Storage tables, or ATTACH with READ_ONLY_STORAGE false, which "
        "keeps writes but cannot SELECT from Storage tables.");
}

KeboolaWorkspaceInfo StorageApiClient::CreateSessionWorkspace(bool read_only_storage_access) {
    // Best-effort: clean up orphaned workspaces from crashed sessions
    CleanupStaleWorkspaces();

    // Create a new workspace with a unique name.
    // readOnlyStorageAccess=true exposes every storage bucket the token can
    // read as a schema in the workspace's Snowflake account, so the Query
    // Service can resolve "in.c-bucket"."table" without per-table loading.
    std::string ws_name = std::string(WORKSPACE_PREFIX) + GenerateSessionSuffix();
    const std::string ro_json = read_only_storage_access ? "true" : "false";
    const std::string legacy_body = std::string("{\"name\":\"") + ws_name +
                                    "\",\"readOnlyStorageAccess\":" + ro_json + "}";
    std::string create_resp;
    bool created = false;
    // Distinguishes "the stack rejected the key-pair parameters" (holds the
    // rejection message) from "the key-pair request was never sent" (empty —
    // backend detection or key generation failed, or a build without key-pair
    // support) — the LEGACY_SERVICE error below reports whichever happened.
    std::string keypair_rejection;

#ifdef KEBOOLA_CAN_GENERATE_RSA_KEYPAIR
    // Snowflake projects: request an explicit key-pair workspace user.
    // Without a loginType the platform falls back to a Snowflake user of type
    // LEGACY_SERVICE, which Snowflake is removing — on stacks where the
    // removal already landed, every default workspace creation fails with
    // "invalid value 'LEGACY_SERVICE' for property 'TYPE'".
    // snowflake-service-keypair sidesteps that: the platform creates a
    // TYPE=SERVICE user keyed to a public key we generate and discard.
    std::string backend;
    try {
        backend = GetDefaultBackend();
    } catch (const std::exception &) {
        backend.clear(); // non-fatal — fall back to the legacy request body
    }
    if (backend == "snowflake") {
        std::string pub_pem = GenerateThrowawayRsaPublicKeyPem();
        if (!pub_pem.empty()) {
            std::string keypair_body = std::string("{\"name\":\"") + ws_name +
                                       "\",\"backend\":\"snowflake\"" +
                                       ",\"loginType\":\"snowflake-service-keypair\"" +
                                       ",\"publicKey\":\"" + JsonEscape(pub_pem) + "\"" +
                                       ",\"readOnlyStorageAccess\":" + ro_json + "}";
            try {
                create_resp = http_.Post("/v2/storage/workspaces", keypair_body, "application/json");
                created = true;
            } catch (const KeboolaHttpError &e) {
                if (IsReadOnlyStorageRefusal(e)) {
                    ThrowReadOnlyStorageRefused();
                }
                // A 400 means the stack rejected the request body — typically
                // an older stack that doesn't know loginType/publicKey. The
                // server created nothing, so retrying with the legacy body is
                // safe. Anything else (auth, quota, exhausted 5xx retries) is
                // a real failure.
                if (e.status() != 400) {
                    throw IOException("Failed to create Keboola workspace: %s", std::string(e.what()));
                }
                keypair_rejection = e.what();
            } catch (const std::exception &e) {
                // Network-level failure — not a validation rejection.
                throw IOException("Failed to create Keboola workspace: %s", std::string(e.what()));
            }
        }
    }
#endif

    if (!created) {
        try {
            create_resp = http_.Post("/v2/storage/workspaces", legacy_body, "application/json");
        } catch (const std::exception &e) {
            auto *http_error = dynamic_cast<const KeboolaHttpError *>(&e);
            if (http_error && IsReadOnlyStorageRefusal(*http_error)) {
                ThrowReadOnlyStorageRefused();
            }
            std::string msg(e.what());
            if (msg.find("LEGACY_SERVICE") != std::string::npos) {
                throw IOException(
                    "Failed to create Keboola workspace: %s\n"
                    "Snowflake no longer accepts the platform's default (LEGACY_SERVICE) "
                    "workspace user type on this stack, and %s. Ask Keboola support to "
                    "migrate the project to a supported Snowflake login type.",
                    msg,
                    keypair_rejection.empty()
                        ? std::string("the key-pair login type this extension prefers was "
                                      "not attempted (project backend detection or local "
                                      "key generation failed, or this build has no "
                                      "key-pair support)")
                        : "the stack also rejected the key-pair login type this "
                          "extension requests instead (" + keypair_rejection + ")");
            }
            throw IOException("Failed to create Keboola workspace: %s", msg);
        }
    }

    auto cd    = ParseJson(create_resp, "create-workspace");
    yyjson_val *croot = yyjson_doc_get_root(cd.doc);

    KeboolaWorkspaceInfo info;
    info.id   = JsonIdOr(croot, "id");
    info.name = JsonStrOr(croot, "name");
    yyjson_val *conn = yyjson_obj_get(croot, "connection");
    info.type = JsonStrOr(conn, "backend");

    if (info.id.empty()) {
        throw IOException("Failed to create Keboola workspace: empty id in response");
    }

    return info;
}

// ---------------------------------------------------------------------------
// CleanupStaleWorkspaces
// ---------------------------------------------------------------------------

//! Parse an ISO-8601 timestamp string (e.g. "2026-03-24T10:30:00+0000") into
//! a time_t (seconds since epoch, UTC).  Returns 0 on failure.
//! Handles timezone offsets like "+0200", "-0500", "+00:00", and "Z".
static std::time_t ParseIso8601(const std::string &ts) {
    if (ts.empty()) return 0;
    std::tm tm = {};
    // Parse "YYYY-MM-DDTHH:MM:SS"
    int fields = std::sscanf(ts.c_str(), "%d-%d-%dT%d:%d:%d",
                    &tm.tm_year, &tm.tm_mon, &tm.tm_mday,
                    &tm.tm_hour, &tm.tm_min, &tm.tm_sec);
    if (fields < 6) {
        return 0;
    }
    tm.tm_year -= 1900;
    tm.tm_mon  -= 1;

    // Parse optional timezone offset after the seconds component.
    // Look for '+' or '-' after the 'T' separator to find the offset.
    int tz_offset_seconds = 0;
    auto t_pos = ts.find('T');
    if (t_pos != std::string::npos) {
        // Find the last '+' or '-' after T (skip the T itself and the time digits)
        std::string::size_type tz_pos = std::string::npos;
        auto plus = ts.rfind('+');
        auto minus = ts.rfind('-');
        if (plus != std::string::npos && plus > t_pos + 1) tz_pos = plus;
        if (minus != std::string::npos && minus > t_pos + 1) {
            if (tz_pos == std::string::npos || minus > tz_pos) tz_pos = minus;
        }
        if (tz_pos != std::string::npos) {
            int sign = (ts[tz_pos] == '+') ? 1 : -1;
            int tz_hours = 0, tz_minutes = 0;
            const char *tz_str = ts.c_str() + tz_pos + 1;
            // Try "+HH:MM" or "-HH:MM" first (colon-separated)
            if (std::sscanf(tz_str, "%d:%d", &tz_hours, &tz_minutes) >= 1) {
                // sscanf with "%d:%d" handles both "02:00" and "0200" (stops at non-digit)
                // but for "+0200" without colon, we get tz_hours=200, tz_minutes unset
                // So detect: if tz_hours >= 100, it's compact HHMM format
                if (tz_hours >= 100 || tz_hours <= -100) {
                    tz_minutes = tz_hours % 100;
                    tz_hours = tz_hours / 100;
                }
                tz_offset_seconds = sign * (tz_hours * 3600 + tz_minutes * 60);
            }
        }
    }

    // Convert to UTC epoch
#ifdef _WIN32
    std::time_t result = _mkgmtime(&tm);
#else
    std::time_t result = timegm(&tm);
#endif
    // Subtract the UTC offset to get true UTC
    // e.g. "10:30:00+0200" means 08:30 UTC, so subtract +2h
    result -= tz_offset_seconds;
    return result;
}

// Workspaces older than this threshold are considered stale and eligible for
// garbage collection.  Active sessions are typically short-lived, so 1 hour
// is a safe margin that won't delete a concurrent user's workspace.
static constexpr int64_t STALE_THRESHOLD_SECONDS = 3600; // 1 hour

void StorageApiClient::CleanupStaleWorkspaces() {
    // A limited token must not manage workspaces of other tokens (Connection
    // reach rules workspace.read / workspace.manageForeign).
    std::string own_token_id;
    try {
        const auto &token = GetTokenInfo();
        if (token.is_limited) {
            if (token.token_id.empty()) {
                return;
            }
            own_token_id = token.token_id;
        }
    } catch (...) {
        return; // best-effort
    }

    std::string body;
    try {
        body = http_.Get("/v2/storage/workspaces");
    } catch (...) {
        return; // best-effort
    }

    yyjson_read_err err;
    yyjson_doc *raw = yyjson_read_opts(const_cast<char *>(body.c_str()),
                                       body.size(), YYJSON_READ_NOFLAG,
                                       nullptr, &err);
    if (!raw) return;
    YyjsonDoc d(raw);
    yyjson_val *root = yyjson_doc_get_root(d.doc);
    if (!yyjson_is_arr(root)) return;

    std::time_t now = std::time(nullptr);

    // Collect IDs of workspaces matching our prefix that are older than the
    // stale threshold.  Also clean up legacy "duckdb-extension" workspaces
    // from before this change (regardless of age — they are always orphaned).
    std::vector<std::string> stale_ids;
    size_t idx, max;
    yyjson_val *ws;
    yyjson_arr_foreach(root, idx, max, ws) {
        std::string ws_name = JsonStrOr(ws, "name");
        bool is_legacy = (ws_name == "duckdb-extension");
        bool is_session = (ws_name.rfind(WORKSPACE_PREFIX, 0) == 0);
        if (!is_legacy && !is_session) continue;

        std::string ws_id = JsonIdOr(ws, "id");
        if (ws_id.empty()) continue;

        if (!own_token_id.empty() &&
            JsonIdOr(yyjson_obj_get(ws, "creatorToken"), "id") != own_token_id) {
            continue;
        }

        if (is_legacy) {
            // Legacy workspaces are always stale — they can't belong to a
            // session using this new naming scheme.
            stale_ids.push_back(ws_id);
            continue;
        }

        // For session workspaces, only delete if older than the threshold.
        // The API returns "createdTimestamp" in ISO-8601 format.
        std::string created_ts = JsonStrOr(ws, "createdTimestamp");
        std::time_t created = ParseIso8601(created_ts);
        if (created > 0 && std::difftime(now, created) > STALE_THRESHOLD_SECONDS) {
            stale_ids.push_back(ws_id);
        }
    }

    // Delete each stale workspace (best-effort, errors swallowed)
    for (const auto &ws_id : stale_ids) {
        try {
            DeleteWorkspace(ws_id);
        } catch (...) {
            // ignore — best-effort cleanup
        }
    }
}

// ---------------------------------------------------------------------------
// DeleteWorkspace
// ---------------------------------------------------------------------------

void StorageApiClient::DeleteWorkspace(const std::string &workspace_id) {
    if (workspace_id.empty()) return;
    try {
        std::string resp = http_.Delete("/v2/storage/workspaces/" + workspace_id);

        // GCP stacks return an async job object; poll it to completion so the
        // workspace is fully deleted before the caller checks.
        if (resp.empty()) return;

        yyjson_read_err err;
        yyjson_doc *raw = yyjson_read_opts(const_cast<char *>(resp.c_str()),
                                           resp.size(), YYJSON_READ_NOFLAG,
                                           nullptr, &err);
        if (!raw) return;
        YyjsonDoc d(raw);
        yyjson_val *root = yyjson_doc_get_root(d.doc);

        std::string job_id = JsonIdOr(root, "id");
        if (job_id.empty()) return;

        // Verify it looks like a job (has "status" field)
        std::string status = JsonStrOr(root, "status");
        if (status.empty()) return;

        // Poll the job until done (best-effort — cap at 30 seconds)
        static constexpr int POLL_TIMEOUT_MS = 30000;
        int elapsed_ms = 0;
        double interval_ms = 200.0;

        while (elapsed_ms < POLL_TIMEOUT_MS) {
            int sleep_ms = static_cast<int>(interval_ms);
            std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
            elapsed_ms += sleep_ms;

            std::string job_resp = http_.Get("/v2/storage/jobs/" + job_id);
            yyjson_read_err jerr;
            yyjson_doc *jraw = yyjson_read_opts(const_cast<char *>(job_resp.c_str()),
                                                job_resp.size(), YYJSON_READ_NOFLAG,
                                                nullptr, &jerr);
            if (!jraw) break;
            YyjsonDoc jd(jraw);
            yyjson_val *jroot = yyjson_doc_get_root(jd.doc);
            std::string jstatus = JsonStrOr(jroot, "status");
            if (jstatus == "success" || jstatus == "error") break;

            interval_ms = std::min(interval_ms * 1.5, 2000.0);
        }
    } catch (...) {
        // Best-effort cleanup — swallow errors so DETACH never fails
    }
}

// ---------------------------------------------------------------------------
// DeleteRows
// ---------------------------------------------------------------------------

int64_t StorageApiClient::DeleteRows(const std::string &table_id,
                                      const KeboolaDeleteParams &params) {
    // Storage API DELETE /v2/storage/tables/{table_id}/rows
    //
    // Newer Keboola stacks (GCP) use a JSON body with whereFilters instead of the
    // deprecated deleteWhereColumn / deleteWhereValues[] query parameters:
    //
    //   {"whereFilters":[{"column":"<col>","operator":"eq|ne","values":["v1","v2"]}]}
    //
    // Plain DELETE (no WHERE) sends allowTruncate=1 as a query parameter (still supported).

    std::string path = "/v2/storage/tables/" + table_id + "/rows";

    // Issue the DELETE request — Storage API returns an async job object
    std::string resp;
    try {
        if (params.allow_truncate) {
            // No WHERE clause — full table delete requires allowTruncate=1
            resp = http_.Delete(path + "?allowTruncate=1");
        } else {
            // Build JSON body: {"whereFilters":[{"column":"...","operator":"...","values":["...",...]}]}
            // Manual JSON construction to avoid an extra dependency.
            // Values are JSON-escaped via a minimal helper below.
            auto json_escape = [](const std::string &s) -> std::string {
                std::string out;
                out.reserve(s.size() + 2);
                for (unsigned char c : s) {
                    if (c == '"')       out += "\\\"";
                    else if (c == '\\') out += "\\\\";
                    else if (c == '\n') out += "\\n";
                    else if (c == '\r') out += "\\r";
                    else if (c == '\t') out += "\\t";
                    else if (c < 0x20) {
                        // Other control characters must be escaped as \uXXXX per JSON spec
                        char buf[7];
                        snprintf(buf, sizeof(buf), "\\u%04x", static_cast<unsigned>(c));
                        out += buf;
                    } else {
                        out += static_cast<char>(c);
                    }
                }
                return out;
            };

            std::string op = params.where_operator.empty() ? "eq" : params.where_operator;
            std::string body = "{\"whereFilters\":[{\"column\":\"" + json_escape(params.where_column) +
                               "\",\"operator\":\"" + json_escape(op) + "\",\"values\":[";
            for (std::size_t i = 0; i < params.where_values.size(); ++i) {
                if (i > 0) body += ",";
                body += "\"" + json_escape(params.where_values[i]) + "\"";
            }
            body += "]}]}";

            resp = http_.Delete(path, body, "application/json");
        }
    } catch (const std::exception &e) {
        throw IOException("Keboola Storage API delete-rows failed for table '%s': %s",
                          table_id, std::string(e.what()));
    }

    // Parse the async job id from the response
    auto d = ParseJson(resp, "delete-rows");
    yyjson_val *root = yyjson_doc_get_root(d.doc);

    std::string job_id = JsonIdOr(root, "id");
    if (job_id.empty()) {
        // Some API versions return 204 with empty body or immediate status
        // Check if there's a "status" field indicating the job is already done
        std::string status = JsonStrOr(root, "status");
        if (status == "success") {
            return -1; // count unavailable
        }
        // If there's no job id and no success status, the delete may have
        // been processed synchronously (no job to poll).
        return -1;
    }

    // Poll the job until it completes
    static constexpr int POLL_INITIAL_MS  = 100;
    static constexpr double POLL_BACKOFF  = 1.5;
    static constexpr int POLL_MAX_MS      = 2000;
    static constexpr int POLL_TIMEOUT_MS  = 120000;

    int elapsed_ms      = 0;
    double interval_ms  = static_cast<double>(POLL_INITIAL_MS);

    while (elapsed_ms < POLL_TIMEOUT_MS) {
        int sleep_ms = static_cast<int>(interval_ms);
        std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
        elapsed_ms += sleep_ms;

        std::string job_resp;
        try {
            job_resp = http_.Get("/v2/storage/jobs/" + job_id);
        } catch (const std::exception &e) {
            throw IOException(
                "Keboola Storage API: poll failed for delete job %s: %s",
                job_id, std::string(e.what()));
        }

        auto jd = ParseJson(job_resp, "poll-delete-job");
        yyjson_val *jroot = yyjson_doc_get_root(jd.doc);

        std::string status = JsonStrOr(jroot, "status");

        if (status == "success") {
            // Try to extract the row count from results.deletedRowsCount.
            // The GCP API may return deletedRowsCount as an integer or as a
            // JSON string (e.g. "2") — handle both.
            yyjson_val *results = yyjson_obj_get(jroot, "results");
            if (results && yyjson_is_obj(results)) {
                yyjson_val *cnt = yyjson_obj_get(results, "deletedRowsCount");
                if (cnt) {
                    if (yyjson_is_int(cnt)) {
                        return static_cast<int64_t>(yyjson_get_sint(cnt));
                    } else if (yyjson_is_uint(cnt)) {
                        return static_cast<int64_t>(yyjson_get_uint(cnt));
                    } else if (yyjson_is_real(cnt)) {
                        return static_cast<int64_t>(yyjson_get_real(cnt));
                    } else if (yyjson_is_str(cnt)) {
                        const char *s = yyjson_get_str(cnt);
                        if (s) {
                            try { return static_cast<int64_t>(std::stoll(s)); }
                            catch (...) {}
                        }
                    }
                }
            }
            return -1; // success but count not in response
        }

        if (status == "error") {
            std::string err = JsonStrOr(jroot, "error");
            if (err.empty()) {
                err = JsonStrOr(jroot, "message");
            }
            if (err.empty()) {
                err = "unknown error";
            }
            throw IOException("Keboola Storage API: delete job %s failed: %s",
                              job_id, err);
        }

        // "waiting" | "processing" | "running" — keep polling
        interval_ms *= POLL_BACKOFF;
        if (interval_ms > static_cast<double>(POLL_MAX_MS)) {
            interval_ms = static_cast<double>(POLL_MAX_MS);
        }
    }

    throw IOException(
        "Keboola Storage API: delete job %s timed out after %d seconds",
        job_id, POLL_TIMEOUT_MS / 1000);
}

// ---------------------------------------------------------------------------
// Phase 6: DDL — CreateTable
// ---------------------------------------------------------------------------

KeboolaTableInfo StorageApiClient::CreateTable(
    const std::string &bucket_id,
    const std::string &table_name,
    const std::vector<std::pair<std::string, std::string>> &column_defs,
    const std::vector<std::string> &primary_keys) {

    // Build JSON body for POST /v2/storage/buckets/{bucket_id}/tables-definition
    // {
    //   "name": "table_name",
    //   "primaryKeysNames": [],
    //   "columns": [
    //     {"name": "col1", "definition": {"type": "STRING"}},
    //     ...
    //   ]
    // }

    // Map DuckDB types to Keboola native types for the definition API
    auto duck_to_kbc_type = [](const std::string &duckdb_type) -> std::string {
        const auto t = [&]() {
            std::string u = duckdb_type;
            for (char &c : u) c = static_cast<char>(::toupper(static_cast<unsigned char>(c)));
            return u;
        }();
        if (t == "BIGINT" || t == "INTEGER" || t == "SMALLINT" || t == "TINYINT" ||
            t == "INT" || t == "INT8" || t == "INT4" || t == "INT2") return "INTEGER";
        if (t == "DOUBLE" || t == "FLOAT" || t == "REAL" || t == "FLOAT8" || t == "FLOAT4")
            return "FLOAT";
        if (t == "BOOLEAN" || t == "BOOL") return "BOOLEAN";
        if (t == "DATE") return "DATE";
        if (t == "TIMESTAMP" || t == "DATETIME") return "TIMESTAMP";
        if (t == "TIMESTAMPTZ" || t == "TIMESTAMP WITH TIME ZONE") return "TIMESTAMP";
        // DECIMAL(p,s) and everything else: STRING
        return "STRING";
    };

    std::string body = "{\"name\":\"";
    // Escape table name (basic — assume it's alphanumeric)
    body += table_name;
    body += "\",\"primaryKeysNames\":[";
    for (size_t i = 0; i < primary_keys.size(); i++) {
        if (i > 0) body += ",";
        body += "\"" + primary_keys[i] + "\"";
    }
    body += "],\"columns\":[";

    for (size_t i = 0; i < column_defs.size(); ++i) {
        if (i > 0) body += ",";
        body += "{\"name\":\"";
        body += column_defs[i].first;
        body += "\",\"definition\":{\"type\":\"";
        body += duck_to_kbc_type(column_defs[i].second);
        body += "\"}}";
    }
    body += "]}";

    std::string resp;
    try {
        resp = http_.Post("/v2/storage/buckets/" + bucket_id + "/tables-definition",
                          body, "application/json");
    } catch (const std::exception &e) {
        throw IOException("Keboola Storage API CreateTable failed for bucket '%s', table '%s': %s",
                          bucket_id, table_name, std::string(e.what()));
    }

    // Parse the response.
    // On newer Keboola stacks (GCP), tables-definition returns a 202 async job:
    //   {"id": <job_id>, "status": "waiting", "tableId": "stage.c-bucket.table_name", ...}
    // On older stacks it may return the table object directly.
    auto d = ParseJson(resp, "create-table");
    yyjson_val *root = yyjson_doc_get_root(d.doc);

    KeboolaTableInfo info;
    info.bucket_id = bucket_id;

    // Detect async job by presence of "status" field.
    // On newer Keboola stacks (GCP), tables-definition returns a 202 job response.
    yyjson_val *status_val = yyjson_obj_get(root, "status");
    if (status_val) {
        // Extract job ID and poll until completion
        std::string job_id = JsonIdOr(root, "id");

        if (!job_id.empty()) {
            static constexpr int POLL_INITIAL_MS = 100;
            static constexpr double POLL_BACKOFF = 1.5;
            static constexpr int POLL_MAX_MS     = 2000;
            static constexpr int POLL_TIMEOUT_MS = 60000;

            int elapsed_ms     = 0;
            double interval_ms = static_cast<double>(POLL_INITIAL_MS);

            while (elapsed_ms < POLL_TIMEOUT_MS) {
                int sleep_ms = static_cast<int>(interval_ms);
                std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
                elapsed_ms += sleep_ms;

                std::string job_resp;
                try {
                    job_resp = http_.Get("/v2/storage/jobs/" + job_id);
                } catch (const std::exception &e) {
                    throw IOException(
                        "Keboola CreateTable: poll failed for job %s: %s",
                        job_id, std::string(e.what()));
                }

                auto jd = ParseJson(job_resp, "poll-create-table-job");
                yyjson_val *jroot = yyjson_doc_get_root(jd.doc);
                std::string jstatus = JsonStrOr(jroot, "status");

                if (jstatus == "success") {
                    break; // Table created — proceed to construct info below
                }
                if (jstatus == "error") {
                    std::string err = JsonStrOr(jroot, "error");
                    if (err.empty()) err = JsonStrOr(jroot, "message");
                    if (err.empty()) err = "unknown error";
                    throw IOException("Keboola CreateTable: job %s failed: %s",
                                      job_id, err);
                }

                interval_ms *= POLL_BACKOFF;
                if (interval_ms > static_cast<double>(POLL_MAX_MS)) {
                    interval_ms = static_cast<double>(POLL_MAX_MS);
                }
            }
        }

        // Use "tableId" from the job response if available and non-empty,
        // else construct from inputs (GCP async response may have tableId = "")
        yyjson_val *table_id_val = yyjson_obj_get(root, "tableId");
        const char *table_id_cstr = (table_id_val && yyjson_is_str(table_id_val))
                                     ? yyjson_get_str(table_id_val) : nullptr;
        if (table_id_cstr && table_id_cstr[0] != '\0') {
            info.id = table_id_cstr;
        } else {
            info.id = bucket_id + "." + table_name;
        }
        info.name = table_name;
    } else {
        // Synchronous response — parse as table object
        info.id   = JsonStrOr(root, "id");
        info.name = JsonStrOr(root, "name");
    }

    // Parse columns from the definition response
    yyjson_val *cols_arr = yyjson_obj_get(root, "columns");
    if (cols_arr && yyjson_is_arr(cols_arr)) {
        size_t ci, cm;
        yyjson_val *col_val;
        yyjson_arr_foreach(cols_arr, ci, cm, col_val) {
            if (!yyjson_is_str(col_val)) continue;
            KeboolaColumnInfo col;
            col.name = yyjson_get_str(col_val);
            // Find matching type from our input column_defs
            for (const auto &cd : column_defs) {
                if (cd.first == col.name) {
                    col.duckdb_type = cd.second;
                    break;
                }
            }
            if (col.duckdb_type.empty()) col.duckdb_type = "VARCHAR";
            info.columns.push_back(std::move(col));
        }
    }

    // If columns array was empty/missing, reconstruct from our input
    if (info.columns.empty()) {
        for (const auto &cd : column_defs) {
            KeboolaColumnInfo col;
            col.name        = cd.first;
            col.duckdb_type = cd.second;
            info.columns.push_back(std::move(col));
        }
    }

    // Preserve primary key in the returned metadata so UPDATE can use it immediately
    // without needing a round-trip to re-fetch the table from the Storage API.
    info.primary_key = primary_keys;

    return info;
}

// ---------------------------------------------------------------------------
// Phase 6: DDL — DropTable
// ---------------------------------------------------------------------------

void StorageApiClient::DropTable(const std::string &table_id) {
    try {
        http_.Delete("/v2/storage/tables/" + table_id);
    } catch (const std::exception &e) {
        std::string msg(e.what());
        // 404 → table not found → translate to CatalogException message
        if (msg.find("HTTP error 404") != std::string::npos ||
            msg.find("HTTP 404") != std::string::npos) {
            throw CatalogException("Table with id \"%s\" not found in Keboola", table_id);
        }
        throw IOException("Keboola Storage API DropTable failed for table '%s': %s",
                          table_id, msg);
    }
}

// ---------------------------------------------------------------------------
// Phase 6: DDL — CreateBucket
// ---------------------------------------------------------------------------

KeboolaBucketInfo StorageApiClient::CreateBucket(const std::string &stage,
                                                   const std::string &name,
                                                   const std::string &description) {
    // POST /v2/storage/buckets
    // body: stage=in&name=c-myapp&description=...
    // The Storage API for bucket creation accepts form-encoded params
    std::string body = "stage=" + stage + "&name=" + name;
    if (!description.empty()) {
        body += "&description=" + description;
    }

    std::string resp;
    try {
        resp = http_.Post("/v2/storage/buckets", body, "application/x-www-form-urlencoded");
    } catch (const std::exception &e) {
        throw IOException("Keboola Storage API CreateBucket failed for '%s.%s': %s",
                          stage, name, std::string(e.what()));
    }

    auto d = ParseJson(resp, "create-bucket");
    yyjson_val *root = yyjson_doc_get_root(d.doc);

    KeboolaBucketInfo info;
    info.id          = JsonStrOr(root, "id");
    info.name        = JsonStrOr(root, "name");
    info.stage       = JsonStrOr(root, "stage");
    info.description = JsonStrOr(root, "description");

    // If id is empty, construct it from stage+name (fallback)
    if (info.id.empty()) {
        info.id    = stage + "." + name;
        info.name  = name;
        info.stage = stage;
    }

    return info;
}

// ---------------------------------------------------------------------------
// Phase 6: DDL — DropBucket
// ---------------------------------------------------------------------------

void StorageApiClient::DropBucket(const std::string &bucket_id) {
    // GCP stacks require async=1; older stacks accept synchronous delete.
    // Try async first (force+async), then fall back to sync if 4xx suggests it is not supported.
    std::string resp;
    bool is_async = false;
    try {
        resp = http_.Delete("/v2/storage/buckets/" + bucket_id + "?force=1&async=1");
        is_async = true;
    } catch (const std::exception &e) {
        std::string msg(e.what());
        if (msg.find("HTTP error 404") != std::string::npos ||
            msg.find("HTTP 404") != std::string::npos) {
            throw CatalogException("Schema (bucket) with id \"%s\" not found in Keboola",
                                   bucket_id);
        }
        // If async is not supported, fall back to synchronous delete
        if (msg.find("HTTP error 4") != std::string::npos) {
            try {
                http_.Delete("/v2/storage/buckets/" + bucket_id);
                return; // sync delete succeeded
            } catch (const std::exception &e2) {
                throw IOException("Keboola Storage API DropBucket failed for bucket '%s': %s",
                                  bucket_id, std::string(e2.what()));
            }
        }
        throw IOException("Keboola Storage API DropBucket failed for bucket '%s': %s",
                          bucket_id, msg);
    }

    if (!is_async || resp.empty()) return;

    // Poll the async job to completion
    auto d = ParseJson(resp, "drop-bucket-job");
    yyjson_val *root = yyjson_doc_get_root(d.doc);
    std::string job_id = JsonIdOr(root, "id");
    if (job_id.empty()) return;

    static constexpr int POLL_INITIAL_MS = 100;
    static constexpr double POLL_BACKOFF = 1.5;
    static constexpr int POLL_MAX_MS     = 2000;
    static constexpr int POLL_TIMEOUT_MS = 60000;

    int elapsed_ms     = 0;
    double interval_ms = static_cast<double>(POLL_INITIAL_MS);

    while (elapsed_ms < POLL_TIMEOUT_MS) {
        int sleep_ms = static_cast<int>(interval_ms);
        std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
        elapsed_ms += sleep_ms;

        std::string job_resp;
        try {
            job_resp = http_.Get("/v2/storage/jobs/" + job_id);
        } catch (const std::exception &e) {
            throw IOException("Keboola DropBucket: poll failed for job %s: %s",
                              job_id, std::string(e.what()));
        }

        auto jd = ParseJson(job_resp, "poll-drop-bucket-job");
        yyjson_val *jroot = yyjson_doc_get_root(jd.doc);
        std::string jstatus = JsonStrOr(jroot, "status");
        if (jstatus == "success") return;
        if (jstatus == "error") {
            std::string err = JsonStrOr(jroot, "error");
            if (err.empty()) err = JsonStrOr(jroot, "message");
            if (err.empty()) err = "unknown error";
            throw IOException("Keboola DropBucket: job %s failed: %s", job_id, err);
        }
        interval_ms *= POLL_BACKOFF;
        if (interval_ms > static_cast<double>(POLL_MAX_MS)) {
            interval_ms = static_cast<double>(POLL_MAX_MS);
        }
    }
    throw IOException("Keboola DropBucket: job %s did not complete within %d seconds",
                      job_id, POLL_TIMEOUT_MS / 1000);
}

} // namespace duckdb
