"""
Offline pushdown tests against a local fake Storage API and Query Service.

The fake records the SQL a scan submits to the Query Service and the body of a
delete-rows request, so these tests check what DuckDB's pushed-down filters
turn into without credentials:

- SELECT: comparison and range filters reach the WHERE clause of the submitted
  SQL under the column they filter; a filter DuckDB keeps for itself leaves the
  WHERE clause out;
- DELETE: `=`, `!=` and IN become one Storage API `whereFilters` entry;
- SNAPSHOT: a projection and a filter read the column they name from the
  locally held rows.
"""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import pytest

pytestmark = pytest.mark.offline

BUCKET_ID = "in.c-crm"
TABLE = "contacts"
ATTACH_NAME = "kbc_pushdown"
FROM = '"DB"."in.c-crm"."contacts"'

TABLE_V2 = {
    "id": f"{BUCKET_ID}.{TABLE}",
    "bucketId": BUCKET_ID,
    "name": TABLE,
    "isTyped": True,
    "primaryKey": ["id"],
    "columns": ["id", "name", "score"],
    "description": "",
    "definition": {
        "description": "",
        "primaryKeysNames": ["id"],
        "columns": [
            {"name": "id", "basetype": "STRING", "definition": {"type": "VARCHAR", "nullable": False}},
            {"name": "name", "basetype": "STRING", "definition": {"type": "VARCHAR", "nullable": True}},
            {"name": "score", "basetype": "INTEGER", "definition": {"type": "INTEGER", "nullable": True}},
        ],
    },
}
PRICES = "prices"
PRICES_V2 = {
    "id": f"{BUCKET_ID}.{PRICES}",
    "bucketId": BUCKET_ID,
    "name": PRICES,
    "isTyped": True,
    "primaryKey": ["id"],
    "columns": ["id", "price", "raw"],
    "description": "",
    "definition": {
        "description": "",
        "primaryKeysNames": ["id"],
        "columns": [
            {"name": "id", "basetype": "STRING", "definition": {"type": "VARCHAR", "nullable": False}},
            {"name": "price", "basetype": "NUMERIC",
             "definition": {"type": "NUMBER", "length": "10,2", "nullable": True}},
            {"name": "raw", "basetype": "STRING", "definition": {"type": "BINARY", "nullable": True}},
        ],
    },
}
BUCKETS = [{"id": BUCKET_ID, "name": "c-crm", "stage": "in", "description": "",
            "isLinkedBucket": False, "backendPath": ["DB", BUCKET_ID]}]


SNAPSHOT_ATTACH_NAME = "kbc_pushdown_snapshot"
TIMESTAMP = "2026-01-01 00:00:00"
# id, name, score, _timestamp
SNAPSHOT_ROWS = [["1", "Alice", "5", TIMESTAMP], ["2", "Bob", "7", TIMESTAMP], ["3", None, "9", TIMESTAMP]]
# id, price, raw, _timestamp
PRICE_ROWS = [["1", "4.50", "ab", TIMESTAMP], ["2", "5.25", "cd", TIMESTAMP], ["3", None, None, TIMESTAMP]]


class FakeApi(BaseHTTPRequestHandler):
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

    def _body(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        return json.loads(raw) if raw else None

    def do_GET(self):  # noqa: N802 - BaseHTTPRequestHandler naming
        path = urlsplit(self.path).path
        if path == "/v2/storage":
            self._send(200, {"url": self._base_url(), "services": [{"id": "query", "url": self._base_url()}]})
        elif path == "/v2/storage/dev-branches/":
            self._send(200, [{"id": 1, "name": "Main", "isDefault": True}])
        elif path == "/v2/storage/tokens/verify":
            self._send(200, {"owner": {"defaultBackend": "snowflake"}})
        elif path == "/v2/storage/workspaces":
            self._send(200, [])
        elif path == "/v2/storage/buckets":
            self._send(200, BUCKETS)
        elif path == "/v2/storage/branch/default/table-list":
            self._send(200, {"data": [TABLE_V2, PRICES_V2], "meta": {"limit": 200}, "links": {"next": None}})
        elif path == "/v2/storage/jobs/77":
            self._send(200, {"id": 77, "status": "success", "results": {"deletedRowsCount": 1}})
        elif path.endswith("/results"):
            rows = self.server.rows
            first_page = "offset=0" in urlsplit(self.path).query
            self._send(200, {"columns": [], "numberOfRows": len(rows), "data": rows if first_page else []})
        elif path.startswith("/api/v1/queries/"):
            self._send(200, {"status": "completed", "statements": [{"id": "s1"}]})
        else:
            self._send(404, {"error": f"not served: {path}"})

    def do_POST(self):  # noqa: N802
        path = urlsplit(self.path).path
        body = self._body()
        if path == "/v2/storage/workspaces":
            self._send(200, {"id": 4242, "name": "offline", "connection": {"backend": "snowflake"}})
        elif path.endswith("/queries"):
            self.server.queries.append(body["statements"][0])
            self._send(200, {"queryJobId": "j1"})
        else:
            self._send(404, {"error": f"not served: {path}"})

    def do_DELETE(self):  # noqa: N802
        path = urlsplit(self.path).path
        body = self._body()
        if path.endswith("/rows"):
            self.server.deletes.append((self.path, body))
            self._send(200, {"id": 77})
        else:
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()


@pytest.fixture(scope="module")
def fake_api():
    server = ThreadingHTTPServer(("127.0.0.1", 0), FakeApi)
    server.queries = []
    server.deletes = []
    server.rows = []
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture(scope="module")
def kbc_offline(duckdb_con, fake_api):
    host, port = fake_api.server_address[:2]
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


def _table():
    return f'{ATTACH_NAME}."{BUCKET_ID}".{TABLE}'


def _select_sql(con, server, where):
    server.queries.clear()
    con.execute(f"SELECT id FROM {_table()} WHERE {where}").fetchall()
    assert len(server.queries) == 1
    return server.queries[0]


def _delete_filter(con, server, where):
    server.deletes.clear()
    con.execute(f"DELETE FROM {_table()} WHERE {where}")
    assert len(server.deletes) == 1
    path, body = server.deletes[0]
    assert "allowTruncate" not in path
    assert len(body["whereFilters"]) == 1
    return body["whereFilters"][0]


@pytest.mark.parametrize(
    ("where", "expected"),
    [
        ("name = 'Alice'", """("name" = 'Alice')"""),
        ("name <> 'Alice'", """("name" <> 'Alice')"""),
        ("'Alice' = name", """("name" = 'Alice')"""),
        ("name = 'O''Brien'", """("name" = 'O''Brien')"""),
        ("score > 5", """("score" > 5)"""),
        ("score <= 5", """("score" <= 5)"""),
        ("5 < score", """("score" > 5)"""),
        ("name LIKE 'Al%'", """(("name" >= 'Al') AND ("name" < 'Am'))"""),
        ("score >= 1 AND score < 9", """(("score" >= 1) AND ("score" < 9))"""),
        ("name = 'Alice' AND score = 5", """("name" = 'Alice') AND ("score" = 5)"""),
        ("score IN (4)", """("score" = 4)"""),
        ("score IN (1, 2, 3)", """(("score" >= 1) AND ("score" <= 3))"""),
    ],
)
def test_select_pushes_filter_to_query_service(kbc_offline, fake_api, where, expected):
    select, pushed = _select_sql(kbc_offline, fake_api, where).split(" WHERE ", 1)
    assert select.endswith(f" FROM {FROM}")
    assert pushed == expected


@pytest.mark.parametrize(
    "where",
    [
        "name LIKE '%lic%'",
        "name IS NULL",
        "name IS NOT NULL",
        "name IN ('Alice', 'Bob')",
        "name = 'Alice' OR name = 'Bob'",
        "lower(name) = 'alice'",
        "name = id",
    ],
)
def test_select_leaves_unpushed_filter_out_of_sql(kbc_offline, fake_api, where):
    sql = _select_sql(kbc_offline, fake_api, where)
    assert sql.endswith(f" FROM {FROM}")
    assert '"name"' in sql


@pytest.mark.parametrize(
    ("where", "expected"),
    [
        ("id = '42'", {"column": "id", "operator": "eq", "values": ["42"]}),
        ("id != '42'", {"column": "id", "operator": "ne", "values": ["42"]}),
        ("id IN ('1', '2')", {"column": "id", "operator": "eq", "values": ["1", "2"]}),
        ("id = '1' OR id = '2'", {"column": "id", "operator": "eq", "values": ["1", "2"]}),
        ("score = 5", {"column": "score", "operator": "eq", "values": ["5"]}),
    ],
)
def test_delete_sends_one_where_filter(kbc_offline, fake_api, where, expected):
    assert _delete_filter(kbc_offline, fake_api, where) == expected


@pytest.mark.parametrize(
    "where",
    ["score > 5", "id = '1' AND name = 'Alice'", "score >= 1 AND score <= 3"],
)
def test_delete_rejects_unsupported_where(kbc_offline, fake_api, where):
    fake_api.deletes.clear()
    with pytest.raises(Exception, match="DELETE WHERE"):
        kbc_offline.execute(f"DELETE FROM {_table()} WHERE {where}")
    assert fake_api.deletes == []


def test_delete_without_where_is_refused(kbc_offline, fake_api):
    fake_api.deletes.clear()
    with pytest.raises(Exception, match="without a WHERE clause"):
        kbc_offline.execute(f"DELETE FROM {_table()}")
    assert fake_api.deletes == []


@pytest.fixture(scope="module")
def kbc_snapshot(duckdb_con, fake_api):
    host, port = fake_api.server_address[:2]
    fake_api.rows = SNAPSHOT_ROWS
    try:
        duckdb_con.execute(
            f"ATTACH '' AS {SNAPSHOT_ATTACH_NAME} "
            f"(TYPE keboola, TOKEN 'offline-token', URL 'http://{host}:{port}', SNAPSHOT)"
        )
        # The table is pulled on its first scan.
        duckdb_con.execute(f'SELECT * FROM {SNAPSHOT_ATTACH_NAME}."{BUCKET_ID}".{TABLE}').fetchall()
        fake_api.rows = PRICE_ROWS
        duckdb_con.execute(f'SELECT * FROM {SNAPSHOT_ATTACH_NAME}."{BUCKET_ID}".{PRICES}').fetchall()
    finally:
        fake_api.rows = []
    try:
        yield duckdb_con
    finally:
        try:
            duckdb_con.execute(f"DETACH {SNAPSHOT_ATTACH_NAME};")
        except Exception:
            pass  # already detached or connection closed


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("SELECT id, name, score FROM {t} ORDER BY id", [("1", "Alice", 5), ("2", "Bob", 7), ("3", None, 9)]),
        ("SELECT name FROM {t} ORDER BY id", [("Alice",), ("Bob",), (None,)]),
        ("SELECT score FROM {t} ORDER BY id", [(5,), (7,), (9,)]),
        ("SELECT score, id FROM {t} ORDER BY id", [(5, "1"), (7, "2"), (9, "3")]),
        ("SELECT id FROM {t} WHERE name = 'Bob'", [("2",)]),
        ("SELECT name FROM {t} WHERE score > 5 ORDER BY id", [("Bob",), (None,)]),
        ("SELECT id, name FROM {t} WHERE name = 'Bob'", [("2", "Bob")]),
        ("SELECT id FROM {t} WHERE name IS NULL", [("3",)]),
        ("SELECT count(*) FROM {t} WHERE score = 7", [(1,)]),
        ("SELECT count(*) FROM {t} WHERE name = 'Alice'", [(1,)]),
        ("SELECT count(*) FROM {t}", [(3,)]),
    ],
)
def test_snapshot_reads_the_named_columns(kbc_snapshot, fake_api, query, expected):
    fake_api.queries.clear()
    table = f'{SNAPSHOT_ATTACH_NAME}."{BUCKET_ID}".{TABLE}'
    assert kbc_snapshot.execute(query.format(t=table)).fetchall() == expected
    assert fake_api.queries == []


NULL_CHECKS = "SELECT id, name IS NULL, name IS NOT NULL FROM {t} ORDER BY id"
NULL_CHECKS_EXPECTED = [("1", False, True), ("2", False, True), ("3", True, False)]


def test_live_null_checks_see_the_scanned_rows(kbc_offline, fake_api):
    # The fake serves whole rows; this projection (id, name) is their prefix.
    fake_api.rows = SNAPSHOT_ROWS
    try:
        assert kbc_offline.execute(NULL_CHECKS.format(t=_table())).fetchall() == NULL_CHECKS_EXPECTED
    finally:
        fake_api.rows = []


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (NULL_CHECKS, NULL_CHECKS_EXPECTED),
        ("SELECT count(name), count(*) FROM {t}", [(2, 3)]),
    ],
)
def test_snapshot_null_checks_see_the_scanned_rows(kbc_snapshot, query, expected):
    table = f'{SNAPSHOT_ATTACH_NAME}."{BUCKET_ID}".{TABLE}'
    assert kbc_snapshot.execute(query.format(t=table)).fetchall() == expected


@pytest.mark.parametrize(
    ("where", "expected_ids"),
    [
        ("score >= 5 AND score < 9", ["1", "2"]),
        ("score BETWEEN 6 AND 8", ["2"]),
        ("score > 5 AND score <> 9", ["2"]),
        ("score IN (5, 9)", ["1", "3"]),
        ("score NOT IN (5, 9)", ["2"]),
        ("score = 5 OR score = 9", ["1", "3"]),
        ("score < 6 OR score > 8", ["1", "3"]),
        ("name IN ('Bob', 'Zed')", ["2"]),
        ("name = 'Bob' OR name IS NULL", ["2", "3"]),
        ("name LIKE 'A%'", ["1"]),
        ("name ILIKE 'al%'", ["1"]),
        ("name IS NOT NULL AND name <> 'Bob'", ["1"]),
        ("score > 5 AND name IS NOT NULL", ["2"]),
        ("name = id", []),
        ("score + 1 = 8", ["2"]),
        ("upper(name) = 'BOB'", ["2"]),
        ("NOT (score = 7)", ["1", "3"]),
        ("name IS DISTINCT FROM 'Bob'", ["1", "3"]),
    ],
)
def test_snapshot_applies_every_where_shape(kbc_snapshot, where, expected_ids):
    table = f'{SNAPSHOT_ATTACH_NAME}."{BUCKET_ID}".{TABLE}'
    rows = kbc_snapshot.execute(f"SELECT id FROM {table} WHERE {where} ORDER BY id").fetchall()
    assert [r[0] for r in rows] == expected_ids


@pytest.mark.parametrize(
    ("where", "expected_ids"),
    [
        ("price > 5", ["2"]),
        ("price = 4.5", ["1"]),
        ("price >= 4.5 AND price < 5", ["1"]),
        ("price IS NULL", ["3"]),
        ("raw = 'ab'::BLOB", ["1"]),
        ("raw >= 'b'::BLOB AND raw < 'd'::BLOB", ["2"]),
    ],
)
def test_snapshot_filters_decimal_and_blob_columns(kbc_snapshot, where, expected_ids):
    table = f'{SNAPSHOT_ATTACH_NAME}."{BUCKET_ID}".{PRICES}'
    rows = kbc_snapshot.execute(f"SELECT id FROM {table} WHERE {where} ORDER BY id").fetchall()
    assert [r[0] for r in rows] == expected_ids
