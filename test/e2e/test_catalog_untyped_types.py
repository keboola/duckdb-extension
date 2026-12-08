"""
Live check of the lazy column types of an untyped table.

Table list V2 carries no column types for an untyped table, so the catalog
reads them from the table detail on the first lookup. This test creates an
untyped table whose columns carry `KBC.datatype.*` metadata and asserts that
the looked-up table has non-VARCHAR types, i.e. that the detail endpoint,
called without query parameters, returns the column metadata.
"""

import time
import uuid

import pytest
from conftest import kbc_table_ref

pytestmark = pytest.mark.live

# Seconds to wait so the catalog's 2 s refresh throttle has expired and the
# lookup of a table created after ATTACH re-reads the bucket.
REFRESH_THROTTLE_WAIT_SECONDS = 2.5


@pytest.fixture
def untyped_table(storage_api, test_bucket, test_prefix):
    table_name = f"{test_prefix}untyped"
    csv = '"id","amount","flag"\n"1","10","true"\n'
    r = storage_api.session.post(
        f"{storage_api.base_url}/v2/storage/buckets/{test_bucket}/tables",
        data={"name": table_name, "dataString": csv},
        timeout=60,
    )
    assert r.ok, f"untyped table creation failed: {r.status_code} {r.text[:500]}"
    created = r.json()
    if isinstance(created, dict) and "status" in created and "id" in created:
        storage_api.wait_for_job(str(created["id"]))
    table_id = f"{test_bucket}.{table_name}"
    for column, basetype in (("amount", "INTEGER"), ("flag", "BOOLEAN")):
        storage_api.post(
            f"/columns/{table_id}.{column}/metadata",
            data={
                "provider": "user",
                "metadata[0][key]": "KBC.datatype.basetype",
                "metadata[0][value]": basetype,
            },
        )
    try:
        yield {"bucket_id": test_bucket, "table_id": table_id}
    finally:
        storage_api.delete_table(table_id)


@pytest.fixture
def alias_of_typed(storage_api, typed_test_table):
    """Alias of a typed table in a bucket of its own; yields the alias table id."""
    bucket = storage_api.create_bucket("out", f"duckdbalias-{uuid.uuid4().hex[:8]}")
    bucket_id = bucket["id"]
    try:
        r = storage_api.session.post(
            f"{storage_api.base_url}/v2/storage/buckets/{bucket_id}/table-aliases",
            data={"sourceTable": typed_test_table["table_id"], "name": "typed_alias"},
            timeout=60,
        )
        assert r.ok, f"alias creation failed: {r.status_code} {r.text[:500]}"
        created = r.json()
        if isinstance(created, dict) and "status" in created and "id" in created:
            storage_api.wait_for_job(str(created["id"]))
        yield f"{bucket_id}.typed_alias"
    finally:
        storage_api.delete_bucket(bucket_id, force=True)


def test_typed_alias_keeps_the_types_of_its_source_table(kbc, storage_api, alias_of_typed):
    # The alias is typed from the root's `storage` rows in
    # sourceTable.columnMetadata of the parameterless detail only when its V2
    # definition is null, so the test first checks that the list carries none.
    bucket_id = alias_of_typed.rsplit(".", 1)[0]
    listing = storage_api.get(
        "/branch/default/table-list",
        params={"include": "columns,definition", "filter[bucketId]": bucket_id, "page[limit]": 200},
    )
    items = {item["id"]: item for item in listing["data"]}
    assert alias_of_typed in items, f"alias missing from the table list: {sorted(items)}"
    assert not isinstance(items[alias_of_typed].get("definition"), dict), (
        f"the list carries a definition for the alias, so the detail is never read: {items[alias_of_typed]}"
    )
    time.sleep(REFRESH_THROTTLE_WAIT_SECONDS)
    columns = {row[0]: row[1] for row in kbc.execute(f"DESCRIBE {kbc_table_ref(alias_of_typed)};").fetchall()}
    assert columns["col_bigint"] == "BIGINT", f"alias lost the source types: {columns}"
    assert columns["col_boolean"] == "BOOLEAN", f"alias lost the source types: {columns}"
    assert columns["col_double"] == "DOUBLE", f"alias lost the source types: {columns}"


def test_untyped_table_gets_non_varchar_types_from_the_detail(kbc, untyped_table):
    time.sleep(REFRESH_THROTTLE_WAIT_SECONDS)
    ref = kbc_table_ref(untyped_table["table_id"])
    columns = {row[0]: row[1] for row in kbc.execute(f"DESCRIBE {ref};").fetchall()}
    assert columns["amount"] != "VARCHAR", f"amount stayed VARCHAR: {columns}"
    assert columns["flag"] == "BOOLEAN", f"flag was not typed from its metadata: {columns}"
