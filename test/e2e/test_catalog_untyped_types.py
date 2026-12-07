"""
Live check of the lazy column types of an untyped table.

Table list V2 carries no column types for an untyped table, so the catalog
reads them from the table detail on the first lookup. This test creates an
untyped table whose columns carry `KBC.datatype.*` metadata and asserts that
the looked-up table has non-VARCHAR types, i.e. that the detail endpoint,
called without query parameters, returns the column metadata.
"""

import time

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
            f"/tables/{table_id}/columns/{column}/metadata",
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


def test_untyped_table_gets_non_varchar_types_from_the_detail(kbc, untyped_table):
    time.sleep(REFRESH_THROTTLE_WAIT_SECONDS)
    ref = kbc_table_ref(untyped_table["table_id"])
    columns = {row[0]: row[1] for row in kbc.execute(f"DESCRIBE {ref};").fetchall()}
    assert columns["amount"] != "VARCHAR", f"amount stayed VARCHAR: {columns}"
    assert columns["flag"] == "BOOLEAN", f"flag was not typed from its metadata: {columns}"
