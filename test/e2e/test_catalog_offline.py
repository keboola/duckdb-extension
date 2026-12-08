"""
Offline catalog tests against a local fake Storage API.

The fake serves the endpoints ATTACH reads (index, branches, workspaces, table
list V2 and the single-table detail) from canned JSON, so these tests need no
credentials. They cover how the catalog is built:

- the catalog is listed through table list V2 only: no request on a listing
  asks for `columnMetadata`, the legacy table listings are never called, and a
  4,500-table bucket is read in cursor pages of at most 200 tables;
- table and column descriptions and the typed columns of a native definition
  surface at ATTACH, as DuckDB comments and column types;
- an untyped table and a typed table with a null definition get their column
  types from the single-table detail the first time the table is looked up,
  once per table.
"""

import copy
import json
import math
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

import pytest

pytestmark = pytest.mark.offline

BUCKET_ID = "in.c-crm"
BIG_BUCKET_ID = "in.c-big"
BIG_BUCKET_TABLES = 4500
PAGE_LIMIT = 200
ATTACH_NAME = "kbc_offline"
V2_LIST_PATH = "/v2/storage/branch/default/table-list"
DETAIL_PREFIX = "/v2/storage/tables/"


def _row(key, value, provider="storage"):
    return {"id": "1", "key": key, "value": value, "provider": provider, "timestamp": "2026-11-01T00:00:00+0000"}


def _detail(name, columns, column_metadata, is_typed=True, source_column_metadata=None):
    """Single-table detail response (legacy shape)."""
    table = {
        "id": f"{BUCKET_ID}.{name}",
        "name": name,
        "isTyped": is_typed,
        "primaryKey": [],
        "columns": columns,
        "columnMetadata": column_metadata,
    }
    if source_column_metadata is not None:
        table["sourceTable"] = {"id": "in.c-root.orders", "columnMetadata": source_column_metadata}
    return table


def _v2_item(name, columns, description, definition, is_typed=True, bucket_id=BUCKET_ID):
    return {
        "id": f"{bucket_id}.{name}",
        "bucketId": bucket_id,
        "name": name,
        "isTyped": is_typed,
        "primaryKey": [],
        "columns": columns,
        "description": description,
        "definition": definition,
    }


# Typed table with a native definition: the types are final at ATTACH and no
# detail is read.
NATIVE_TYPED_V2 = _v2_item(
    "native_typed",
    ["id", "name"],
    "Native table description",
    {
        "description": "Native table description",
        "primaryKeysNames": [],
        "columns": [
            {"name": "id", "basetype": "NUMERIC",
             "definition": {"type": "NUMBER", "length": "38,0", "nullable": False, "description": "Native id description"}},
            {"name": "name", "basetype": "STRING", "definition": {"type": "VARCHAR", "nullable": True}},
        ],
    },
)

# Typed table whose column types are not all native: the V2 definition is null.
# Types come from the `storage` rows of the detail; rows of other providers and
# KBC.description rows are not read.
KV_TYPED_V2 = _v2_item("kv_typed", ["amount", "created", "note"], "KV table description", None)
KV_TYPED_DETAIL = _detail(
    "kv_typed",
    ["amount", "created", "note"],
    {
        "amount": [
            _row("KBC.datatype.type", "NUMBER"),
            _row("KBC.datatype.length", "12,2"),
            _row("KBC.datatype.nullable", ""),
            _row("KBC.description", "storage row description"),
        ],
        "created": [_row("KBC.datatype.type", "TIMESTAMP_NTZ"), _row("KBC.datatype.basetype", "TIMESTAMP")],
        "note": [_row("KBC.datatype.type", "BIGINT", provider="keboola.ex-db-snowflake")],
    },
)

# Typed table with a null definition and no type rows at all.
BARE_TYPED_V2 = _v2_item("bare_typed", ["a", "b"], "", None)
BARE_TYPED_DETAIL = _detail("bare_typed", ["a", "b"], {})

# Alias of a null-definition typed table: its own column metadata is empty,
# the root's `storage` rows type it.
ALIAS_TYPED_V2 = _v2_item("alias_typed", ["qty"], "", None)
ALIAS_TYPED_DETAIL = _detail(
    "alias_typed",
    ["qty"],
    {},
    source_column_metadata={"qty": [_row("KBC.datatype.type", "INTEGER")]},
)

# Untyped table: types from KBC.datatype.* rows of any provider, the column
# description from the native definition.
UNTYPED_V2 = _v2_item(
    "untyped",
    ["flag"],
    "",
    {
        "description": "",
        "primaryKeysNames": [],
        "columns": [{"name": "flag", "definition": {"description": "Untyped flag description"}}],
    },
    is_typed=False,
)
UNTYPED_DETAIL = _detail(
    "untyped",
    ["flag"],
    {"flag": [_row("KBC.datatype.basetype", "BOOLEAN", provider="keboola.ex-db-snowflake")]},
    is_typed=False,
)

# Typed table whose definition covers only column `a`: `b` is typed from the
# `storage` rows of the detail, and `a` keeps its native type although the
# detail's stale row says VARCHAR.
PARTIAL_V2 = _v2_item(
    "partial",
    ["a", "b"],
    "",
    {
        "description": "",
        "primaryKeysNames": [],
        "columns": [{"name": "a", "basetype": "NUMERIC", "definition": {"type": "NUMBER", "length": "38,0"}}],
    },
)
PARTIAL_DETAIL = _detail(
    "partial",
    ["a", "b"],
    {
        "a": [_row("KBC.datatype.type", "VARCHAR")],
        "b": [_row("KBC.datatype.type", "NUMBER"), _row("KBC.datatype.length", "10,2")],
    },
)

# Typed table whose definition gives a column a base type but no native type:
# the base type types it and no detail is read.
BASETYPE_ONLY_V2 = _v2_item(
    "basetype_only",
    ["n"],
    "",
    {
        "description": "",
        "primaryKeysNames": [],
        "columns": [{"name": "n", "basetype": "INTEGER", "definition": {"nullable": True}}],
    },
)

# Untyped table the fake does not serve a detail for (answers 404, as for a
# table dropped after the list was read).
BROKEN_V2 = _v2_item("broken", ["x"], "", None, is_typed=False)

# Untyped table whose detail endpoint fails with a server error.
FLAKY_V2 = _v2_item("flaky", ["y"], "", None, is_typed=False)

# Untyped tables with a failing detail that only DDL statements look up.
FLAKY_DROP_V2 = _v2_item("flaky_drop", ["y"], "", None, is_typed=False)
FLAKY_CREATE_V2 = _v2_item("flaky_create", ["y"], "", None, is_typed=False)
FLAKY_TABLES = ("flaky", "flaky_drop", "flaky_create")

# Alias created after ATTACH: only the per-bucket refresh sees it.
LATE_ALIAS_V2 = _v2_item("late_alias", ["total"], "Late alias description", None)
LATE_ALIAS_DETAIL = _detail(
    "late_alias",
    ["total"],
    {},
    source_column_metadata={"total": [_row("KBC.datatype.type", "NUMBER"), _row("KBC.datatype.length", "10,3")]},
)

# Untyped table whose detail answers slowly, so concurrent first lookups overlap.
RACED_V2 = _v2_item("raced", ["n"], "", None, is_typed=False)
RACED_DETAIL = _detail(
    "raced", ["n"], {"n": [_row("KBC.datatype.basetype", "INTEGER", provider="keboola.ex-db-snowflake")]},
    is_typed=False,
)
SLOW_DETAIL_SECONDS = 0.5

CRM_V2 = [NATIVE_TYPED_V2, KV_TYPED_V2, BARE_TYPED_V2, ALIAS_TYPED_V2, UNTYPED_V2, BROKEN_V2, FLAKY_V2, RACED_V2, PARTIAL_V2,
           BASETYPE_ONLY_V2, FLAKY_DROP_V2, FLAKY_CREATE_V2]
DETAILS = {
    detail["id"]: detail
    for detail in [
        KV_TYPED_DETAIL, BARE_TYPED_DETAIL, ALIAS_TYPED_DETAIL, UNTYPED_DETAIL, LATE_ALIAS_DETAIL, RACED_DETAIL,
        PARTIAL_DETAIL,
    ]
}

# A customer-sized bucket: typed tables with a native definition.
BIG_V2 = [
    _v2_item(
        f"t{index:04d}",
        ["id"],
        "",
        {"description": "", "primaryKeysNames": [],
         "columns": [{"name": "id", "basetype": "STRING", "definition": {"type": "VARCHAR", "nullable": True}}]},
        bucket_id=BIG_BUCKET_ID,
    )
    for index in range(BIG_BUCKET_TABLES)
]

BUCKETS = [
    {"id": bucket_id, "name": bucket_id.split(".", 1)[1], "stage": "in", "description": "",
     "isLinkedBucket": False, "backendPath": ["DB", bucket_id]}
    for bucket_id in (BUCKET_ID, BIG_BUCKET_ID)
]


class FakeStorageApi(BaseHTTPRequestHandler):
    """Serves the canned project; every request lands in `server.requests`."""

    def log_message(self, format, *args):  # noqa: A002 - BaseHTTPRequestHandler signature
        pass

    def _send(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _base_url(self):
        host, port = self.server.server_address[:2]
        return f"http://{host}:{port}"

    def _table_list(self, query):
        bucket_filter = query.get("filter[bucketId]", [None])[0]
        items = []
        if bucket_filter in (None, BUCKET_ID):
            items += CRM_V2 + [LATE_ALIAS_V2]
        if bucket_filter in (None, BIG_BUCKET_ID):
            items += BIG_V2
        items = [item for item in items if item["id"] not in self.server.dropped]
        limit = min(int(query.get("page[limit]", ["100"])[0]), PAGE_LIMIT)
        offset = int(query.get("page[after]", ["0"])[0])
        page = items[offset:offset + limit]
        next_link = None
        if offset + limit < len(items):
            next_query = ["include=columns,definition", f"page[limit]={limit}", f"page[after]={offset + limit}"]
            if bucket_filter:
                next_query.append(f"filter[bucketId]={bucket_filter}")
            next_link = f"{self._base_url()}{V2_LIST_PATH}?" + "&".join(next_query)
        self._send(200, {"data": copy.deepcopy(page), "meta": {"limit": limit}, "links": {"next": next_link}})

    def do_GET(self):  # noqa: N802 - BaseHTTPRequestHandler naming
        self.server.requests.append(("GET", self.path))
        url = urlsplit(self.path)
        path = url.path
        query = parse_qs(unquote(url.query))

        if path == "/v2/storage":
            self._send(200, {"url": self._base_url(), "services": [{"id": "query", "url": self._base_url() + "/query"}]})
        elif path == "/v2/storage/dev-branches/":
            self._send(200, [{"id": 1, "name": "Main", "isDefault": True}])
        elif path == "/v2/storage/tokens/verify":
            self._send(200, {"owner": {"defaultBackend": "snowflake"}})
        elif path == "/v2/storage/workspaces":
            self._send(200, [])
        elif path == "/v2/storage/buckets":
            self._send(200, BUCKETS)
        elif path == V2_LIST_PATH:
            self._table_list(query)
        elif path.startswith(DETAIL_PREFIX) and path[len(DETAIL_PREFIX):] in DETAILS:
            if path.endswith(".raced"):
                time.sleep(SLOW_DETAIL_SECONDS)
            self._send(200, copy.deepcopy(DETAILS[path[len(DETAIL_PREFIX):]]))
        elif path == f"{DETAIL_PREFIX}{BUCKET_ID}.broken":
            # The table is gone: the detail answers 404 and the list stops serving it.
            self.server.dropped.add(f"{BUCKET_ID}.broken")
            self._send(404, {"error": "table not found"})
        elif path in [f"{DETAIL_PREFIX}{BUCKET_ID}.{name}" for name in FLAKY_TABLES]:
            self._send(500, {"error": "detail is failing"})
        else:
            # Includes the legacy table listings, which the catalog must not read.
            self._send(404, {"error": f"not served: {path}"})

    def do_POST(self):  # noqa: N802
        self.server.requests.append(("POST", self.path))
        length = int(self.headers.get("Content-Length", "0"))
        self.rfile.read(length)
        if urlsplit(self.path).path == "/v2/storage/workspaces":
            self._send(200, {"id": 4242, "name": "offline", "connection": {"backend": "snowflake"}})
        else:
            self._send(404, {"error": f"not served: {self.path}"})

    def do_DELETE(self):  # noqa: N802
        self.server.requests.append(("DELETE", self.path))
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self.end_headers()


@pytest.fixture(scope="module")
def fake_storage_api():
    server = ThreadingHTTPServer(("127.0.0.1", 0), FakeStorageApi)
    server.requests = []
    server.dropped = set()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture(scope="module")
def offline_kbc(duckdb_con, fake_storage_api):
    host, port = fake_storage_api.server_address[:2]
    duckdb_con.execute(
        f"ATTACH '' AS {ATTACH_NAME} (TYPE keboola, TOKEN 'offline-token', URL 'http://{host}:{port}')"
    )
    try:
        yield duckdb_con
    finally:
        try:
            duckdb_con.execute(f"DETACH {ATTACH_NAME};")
        except Exception:
            pass  # already detached or connection closed


def _get_requests(server):
    return [(urlsplit(path), parse_qs(unquote(urlsplit(path).query))) for method, path in server.requests if method == "GET"]


def _detail_requests(server):
    return [url.path for url, _ in _get_requests(server) if url.path.startswith(DETAIL_PREFIX)]


def _columns(con, table_name):
    rows = con.execute(
        """
        SELECT column_name, data_type, column_comment
        FROM information_schema.columns
        WHERE table_catalog = ? AND table_schema = ? AND table_name = ?
        """,
        [ATTACH_NAME, BUCKET_ID, table_name],
    ).fetchall()
    return {name: (data_type, comment) for name, data_type, comment in rows}


def _describe(con, table_name):
    """Column name -> type through a table lookup, which resolves pending types."""
    rows = con.execute(f'DESCRIBE {ATTACH_NAME}."{BUCKET_ID}"."{table_name}"').fetchall()
    return {row[0]: row[1] for row in rows}


def _table_comment(con, table_name):
    rows = con.execute(
        "SELECT comment FROM duckdb_tables() WHERE database_name = ? AND schema_name = ? AND table_name = ?",
        [ATTACH_NAME, BUCKET_ID, table_name],
    ).fetchall()
    assert len(rows) == 1, f"Expected one duckdb_tables() row for {table_name}, got: {rows}"
    return rows[0][0]


# The first two tests assert on the requests ATTACH made, before any table was
# looked up, so they stay at the top of the file.


def test_attach_lists_through_table_list_v2_only(offline_kbc, fake_storage_api):
    for url, _ in _get_requests(fake_storage_api):
        assert "columnMetadata" not in url.query, f"Request asks for column metadata: {url.geturl()}"
        assert url.path == V2_LIST_PATH or not url.path.endswith("/tables"), f"Legacy table listing: {url.geturl()}"
    assert _detail_requests(fake_storage_api) == []


def test_attach_pages_a_large_bucket(offline_kbc, fake_storage_api):
    project_pages = [
        query for url, query in _get_requests(fake_storage_api)
        if url.path == V2_LIST_PATH and "filter[bucketId]" not in query
    ]
    total_tables = len(CRM_V2) + len(BIG_V2)
    assert len(project_pages) == math.ceil(total_tables / PAGE_LIMIT)
    assert all(query["page[limit]"] == [str(PAGE_LIMIT)] for query in project_pages)
    count = offline_kbc.execute(
        "SELECT count(*) FROM duckdb_tables() WHERE database_name = ? AND schema_name = ?",
        [ATTACH_NAME, BIG_BUCKET_ID],
    ).fetchone()[0]
    assert count == BIG_BUCKET_TABLES


def test_native_descriptions_are_comments(offline_kbc):
    assert _table_comment(offline_kbc, "native_typed") == "Native table description"
    columns = _columns(offline_kbc, "native_typed")
    assert columns["id"] == ("BIGINT", "Native id description")
    assert columns["name"] == ("VARCHAR", None)


def test_native_table_needs_no_detail(offline_kbc, fake_storage_api):
    assert _describe(offline_kbc, "native_typed")["id"] == "BIGINT"
    assert _detail_requests(fake_storage_api) == []


def test_untyped_table_types_come_from_detail_once(offline_kbc, fake_storage_api):
    # Listed before the first lookup: provisional VARCHAR, description already native.
    assert _columns(offline_kbc, "untyped")["flag"] == ("VARCHAR", "Untyped flag description")
    assert _table_comment(offline_kbc, "untyped") is None

    assert _describe(offline_kbc, "untyped")["flag"] == "BOOLEAN"
    assert _describe(offline_kbc, "untyped")["flag"] == "BOOLEAN"
    assert _detail_requests(fake_storage_api).count(f"{DETAIL_PREFIX}{BUCKET_ID}.untyped") == 1
    # The description from table list V2 survives the type resolution.
    assert _columns(offline_kbc, "untyped")["flag"] == ("BOOLEAN", "Untyped flag description")


def test_resolved_types_survive_a_catalog_rebuild(offline_kbc, fake_storage_api):
    assert _describe(offline_kbc, "untyped")["flag"] == "BOOLEAN"
    # keboola_tables() rebuilds the catalog from the list.
    offline_kbc.execute(f"SELECT count(*) FROM keboola_tables('{ATTACH_NAME}')").fetchall()
    assert _describe(offline_kbc, "untyped")["flag"] == "BOOLEAN"
    assert _detail_requests(fake_storage_api).count(f"{DETAIL_PREFIX}{BUCKET_ID}.untyped") == 1


def test_null_definition_typed_table_reads_storage_type_rows(offline_kbc):
    columns = _describe(offline_kbc, "kv_typed")
    assert columns["amount"] == "DECIMAL(12,2)"
    assert columns["created"] == "TIMESTAMP"
    # Only a non-storage provider types `note`: it is not read for a typed table.
    assert columns["note"] == "VARCHAR"
    assert _table_comment(offline_kbc, "kv_typed") == "KV table description"


def test_null_definition_alias_reads_root_storage_type_rows(offline_kbc):
    assert _describe(offline_kbc, "alias_typed")["qty"] == "BIGINT"


def test_null_definition_typed_table_without_type_rows_resolves(offline_kbc):
    columns = _describe(offline_kbc, "bare_typed")
    assert columns["a"] == "VARCHAR"
    assert columns["b"] == "VARCHAR"


def test_concurrent_lookups_resolve_a_table_once(offline_kbc, fake_storage_api):
    results = []
    errors = []

    def lookup(cursor):
        try:
            results.append(cursor.execute(f'DESCRIBE {ATTACH_NAME}."{BUCKET_ID}"."raced"').fetchall()[0][1])
        except Exception as exc:  # noqa: BLE001 - collected and asserted below
            errors.append(exc)

    def scan(cursor):
        try:
            for _ in range(5):
                cursor.execute(
                    "SELECT count(*) FROM information_schema.tables WHERE table_catalog = ?", [ATTACH_NAME]
                ).fetchall()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=lookup, args=(offline_kbc.cursor(),)) for _ in range(4)]
    threads += [threading.Thread(target=scan, args=(offline_kbc.cursor(),)) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)

    assert errors == []
    assert results == ["BIGINT"] * 4
    assert _detail_requests(fake_storage_api).count(f"{DETAIL_PREFIX}{BUCKET_ID}.raced") == 1


def test_attach_fails_when_the_table_list_fails(duckdb_con):
    class NoTableList(FakeStorageApi):
        def _table_list(self, query):
            self._send(403, {"error": "no access to the table list"})

    server = ThreadingHTTPServer(("127.0.0.1", 0), NoTableList)
    server.requests = []
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        host, port = server.server_address[:2]
        with pytest.raises(Exception, match="table list V2|authentication"):
            duckdb_con.execute(
                f"ATTACH '' AS kbc_no_list (TYPE keboola, TOKEN 'offline-token', URL 'http://{host}:{port}')"
            )
    finally:
        server.shutdown()
        server.server_close()


def test_partial_definition_types_the_missing_columns_from_the_detail(offline_kbc):
    columns = _describe(offline_kbc, "partial")
    assert columns["a"] == "BIGINT"
    assert columns["b"] == "DECIMAL(10,2)"


def test_base_type_without_native_type_types_the_column_without_a_detail(offline_kbc, fake_storage_api):
    assert _columns(offline_kbc, "basetype_only")["n"][0] == "BIGINT"
    assert _describe(offline_kbc, "basetype_only")["n"] == "BIGINT"
    assert f"{DETAIL_PREFIX}{BUCKET_ID}.basetype_only" not in _detail_requests(fake_storage_api)


def test_dropped_table_is_not_found_and_leaves_the_catalog(offline_kbc, fake_storage_api):
    # `broken` is listed, but its detail answers 404: the table was dropped
    # after the list was read.
    for _ in range(2):
        with pytest.raises(Exception, match="does not exist|not found"):
            _describe(offline_kbc, "broken")
    assert _detail_requests(fake_storage_api).count(f"{DETAIL_PREFIX}{BUCKET_ID}.broken") == 1
    names = {row[0] for row in offline_kbc.execute(
        "SELECT table_name FROM duckdb_tables() WHERE database_name = ? AND schema_name = ?",
        [ATTACH_NAME, BUCKET_ID]).fetchall()}
    assert "broken" not in names
    # A DROP ... IF EXISTS of it is not an error either.
    offline_kbc.execute(f'DROP TABLE IF EXISTS {ATTACH_NAME}."{BUCKET_ID}"."broken"')


def test_failing_detail_fails_the_lookup_not_the_catalog(offline_kbc):
    with pytest.raises(Exception, match="table detail"):
        _describe(offline_kbc, "flaky")
    # The table stays listed, the rest of the catalog still works.
    assert _describe(offline_kbc, "native_typed")["id"] == "BIGINT"
    assert _table_comment(offline_kbc, "flaky") is None


def test_failing_detail_fails_a_write_to_the_table(offline_kbc):
    with pytest.raises(Exception, match="table detail"):
        offline_kbc.execute(f'INSERT INTO {ATTACH_NAME}."{BUCKET_ID}"."flaky" (y) VALUES (\'v\')')


def test_failing_detail_does_not_fail_if_exists_statements(offline_kbc, fake_storage_api):
    # Neither statement needs the column types of the table it looks up.
    offline_kbc.execute(f'CREATE TABLE IF NOT EXISTS {ATTACH_NAME}."{BUCKET_ID}"."flaky_create" (y VARCHAR)')
    offline_kbc.execute(f'DROP TABLE IF EXISTS {ATTACH_NAME}."{BUCKET_ID}"."flaky_drop"')
    assert ("DELETE", f"{DETAIL_PREFIX}{BUCKET_ID}.flaky_drop") in fake_storage_api.requests


def test_refresh_lists_new_alias_and_types_it_lazily(offline_kbc, fake_storage_api):
    # Past the 2 s refresh throttle, a catalog scan re-reads the bucket.
    time.sleep(2.5)
    assert _table_comment(offline_kbc, "late_alias") == "Late alias description"
    assert _describe(offline_kbc, "late_alias")["total"] == "DECIMAL(10,3)"

    bucket_pages = [
        query for url, query in _get_requests(fake_storage_api)
        if url.path == V2_LIST_PATH and query.get("filter[bucketId]") == [BUCKET_ID]
    ]
    assert bucket_pages, "Expected the refresh to read table list V2 filtered to the bucket"
    for url, _ in _get_requests(fake_storage_api):
        assert "columnMetadata" not in url.query or url.path.startswith(DETAIL_PREFIX), url.geturl()
    # The detail endpoint takes no query parameters.
    assert all(not url.query for url, _ in _get_requests(fake_storage_api) if url.path.startswith(DETAIL_PREFIX))
    # Each table's detail is read at most once, however often it is looked up.
    ok_details = [
        path for path in _detail_requests(fake_storage_api) if not path.endswith((".broken", ".flaky", ".flaky_drop", ".flaky_create"))
    ]
    assert len(ok_details) == len(set(ok_details))


# Last in the module: the fake server and its request log are shared, and the
# tests above assert that no detail is read twice.
def test_explicit_refresh_reads_the_column_types_again(offline_kbc, fake_storage_api):
    before = _detail_requests(fake_storage_api).count(f"{DETAIL_PREFIX}{BUCKET_ID}.untyped")
    offline_kbc.execute(f"SELECT keboola_refresh_catalog('{ATTACH_NAME}')").fetchall()
    assert _describe(offline_kbc, "untyped")["flag"] == "BOOLEAN"
    assert _detail_requests(fake_storage_api).count(f"{DETAIL_PREFIX}{BUCKET_ID}.untyped") == before + 1
