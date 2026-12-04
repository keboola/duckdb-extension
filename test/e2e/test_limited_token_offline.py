"""
Offline tests for limited Storage tokens (no admin, no canManageBuckets) under
Connection's workspace reach rules (DMD-3171), against a local fake Storage API.

- `workspace.readOnlyStorage`: Connection refuses a workspace with read-only
  storage access to a limited token with 403. ATTACH reports the cause and the
  way out instead of "invalid token"; other 403s keep the previous error.
- `workspace.read` / `workspace.manageForeign`: the stale-workspace cleanup of
  a limited token deletes only the workspaces that token created. Admin and
  canManageBuckets tokens clean up every stale session workspace, as before.
"""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import duckdb
import pytest

pytestmark = pytest.mark.offline

TOKEN_ID = "7"
OTHER_TOKEN_ID = "8"
NEW_WORKSPACE_ID = 4242
STALE = "2020-01-01T00:00:00+0000"
REFUSAL_CODE = "storage.tokens.customRoleReachRefused"


def _verify(backend, admin=False, can_manage_buckets=False):
    payload = {"id": TOKEN_ID, "canManageBuckets": can_manage_buckets, "owner": {"defaultBackend": backend}}
    if admin:
        payload["admin"] = {"id": 1, "role": "admin"}
    return payload


def _refusal(rule):
    message = f'The reach rule "{rule}" refuses this operation to a limited token or an identity with a custom role.'
    return {"error": message, "code": REFUSAL_CODE, "status": "error", "params": {"rule": rule}}


def _workspace(workspace_id, name, creator_token_id, created=STALE):
    return {
        "id": workspace_id,
        "name": name,
        "createdTimestamp": created,
        "creatorToken": {"id": int(creator_token_id), "description": "token"},
    }


class FakeStorageApi(BaseHTTPRequestHandler):
    """Serves what ATTACH needs; the per-test state lives on the server."""

    def log_message(self, format, *args):  # noqa: A002 - BaseHTTPRequestHandler signature
        pass

    def _send(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802 - BaseHTTPRequestHandler naming
        self.server.requests.append(("GET", self.path, None))
        path = urlsplit(self.path).path
        host, port = self.server.server_address[:2]
        if path == "/v2/storage":
            self._send(200, {"url": f"http://{host}:{port}", "services": []})
        elif path == "/v2/storage/dev-branches/":
            self._send(200, [{"id": 1, "name": "Main", "isDefault": True}])
        elif path == "/v2/storage/tokens/verify":
            self._send(200, self.server.verify)
        elif path == "/v2/storage/workspaces":
            self._send(200, self.server.workspaces)
        elif path in ("/v2/storage/buckets", "/v2/storage/tables"):
            self._send(200, [])
        elif path == "/v2/storage/branch/default/table-list":
            self._send(200, {"data": [], "links": {"next": None}})
        else:
            self._send(404, {"error": f"not served: {path}"})

    def do_POST(self):  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length) or b"{}")
        self.server.requests.append(("POST", self.path, body))
        if urlsplit(self.path).path == "/v2/storage/workspaces":
            self._send(*self.server.create_response)
        else:
            self._send(404, {"error": f"not served: {self.path}"})

    def do_DELETE(self):  # noqa: N802
        self.server.requests.append(("DELETE", self.path, None))
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self.end_headers()


@pytest.fixture
def fake_storage_api():
    server = ThreadingHTTPServer(("127.0.0.1", 0), FakeStorageApi)
    server.requests = []
    server.verify = _verify("snowflake")
    server.workspaces = []
    server.create_response = (200, {"id": NEW_WORKSPACE_ID, "name": "offline", "connection": {"backend": "snowflake"}})
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()


def _attach(con, server, name, options=""):
    host, port = server.server_address[:2]
    con.execute(f"ATTACH '' AS {name} (TYPE keboola, TOKEN 'offline-token', URL 'http://{host}:{port}'{options})")


def _workspace_creates(server):
    return [body for method, path, body in server.requests
            if method == "POST" and urlsplit(path).path == "/v2/storage/workspaces"]


@pytest.mark.parametrize("backend", ["snowflake", "bigquery"])
def test_refused_read_only_storage_names_cause(duckdb_con, fake_storage_api, backend):
    fake_storage_api.verify = _verify(backend)
    fake_storage_api.create_response = (403, _refusal("workspace.readOnlyStorage"))

    with pytest.raises(duckdb.Error) as exc_info:
        _attach(duckdb_con, fake_storage_api, "kbc_refused")

    message = str(exc_info.value)
    assert "workspace.readOnlyStorage" in message
    assert "canManageBuckets" in message
    assert "READ_ONLY_STORAGE false" in message
    assert "invalid token" not in message
    # A refusal is final: the legacy body is not retried after the key-pair one.
    creates = _workspace_creates(fake_storage_api)
    assert len(creates) == 1
    assert creates[0]["readOnlyStorageAccess"] is True


@pytest.mark.parametrize(
    "response",
    [
        (403, _refusal("workspace.login")),
        (403, {"error": "Access denied", "code": "accessDenied"}),
        (400, {"error": "Bad request", "code": REFUSAL_CODE, "params": {"rule": "workspace.readOnlyStorage"}}),
    ],
    ids=["other_rule", "other_403", "same_code_other_status"],
)
def test_other_create_errors_keep_previous_message(duckdb_con, fake_storage_api, response):
    fake_storage_api.verify = _verify("bigquery")
    fake_storage_api.create_response = response

    with pytest.raises(duckdb.Error) as exc_info:
        _attach(duckdb_con, fake_storage_api, "kbc_other_error")

    message = str(exc_info.value)
    assert "Failed to create Keboola workspace" in message
    assert "READ_ONLY_STORAGE false" not in message


def test_read_only_storage_false_attaches_limited_token(duckdb_con, fake_storage_api):
    fake_storage_api.verify = _verify("bigquery")

    _attach(duckdb_con, fake_storage_api, "kbc_no_ro", ", READ_ONLY_STORAGE false")
    duckdb_con.execute("DETACH kbc_no_ro")

    assert _workspace_creates(fake_storage_api)[0]["readOnlyStorageAccess"] is False


@pytest.mark.parametrize(
    ("verify", "expected_deleted"),
    [
        (_verify("bigquery"), {"101", "103"}),
        (_verify("bigquery", admin=True), {"101", "102", "103", "104"}),
        (_verify("bigquery", can_manage_buckets=True), {"101", "102", "103", "104"}),
    ],
    ids=["limited_token", "admin_token", "can_manage_buckets_token"],
)
def test_stale_cleanup_of_limited_token_keeps_other_tokens_workspaces(
    duckdb_con, fake_storage_api, verify, expected_deleted
):
    fake_storage_api.verify = verify
    fake_storage_api.create_response = (
        200, {"id": NEW_WORKSPACE_ID, "name": "offline", "connection": {"backend": "bigquery"}}
    )
    fake_storage_api.workspaces = [
        _workspace(101, "duckdb-ext-00000001", TOKEN_ID),
        _workspace(102, "duckdb-ext-00000002", OTHER_TOKEN_ID),
        _workspace(103, "duckdb-extension", TOKEN_ID),
        _workspace(104, "duckdb-extension", OTHER_TOKEN_ID),
        _workspace(105, "duckdb-ext-00000005", TOKEN_ID, created="2999-01-01T00:00:00+0000"),
        _workspace(106, "someone-elses-workspace", TOKEN_ID),
    ]

    _attach(duckdb_con, fake_storage_api, "kbc_cleanup")
    duckdb_con.execute("DETACH kbc_cleanup")

    deleted = {urlsplit(path).path.rsplit("/", 1)[-1] for method, path, _ in fake_storage_api.requests
               if method == "DELETE"}
    deleted.discard(str(NEW_WORKSPACE_ID))
    assert deleted == expected_deleted
