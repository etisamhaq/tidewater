"""Disaster recovery against the real stack (firehose.dr, ADR 0011).

Each test works in its own scratch namespace with fake identifiers and removes
every object and version it created.
"""

from __future__ import annotations

import time
import uuid
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pytest

from firehose import dr, erasure
from firehose.config import get_settings
from firehose.lake import ERASURE_REQUESTS_SCHEMA, catalog

pytestmark = pytest.mark.integration

ROWS = pa.schema([pa.field("did", pa.string()), pa.field("n", pa.int64())])
ACCOUNT_ERASED = "did IN (SELECT did FROM lake.governance._erasure_batch WHERE scope = 'account')"


@pytest.fixture
def scratch():
    s = get_settings()
    cat = catalog(s)
    ns = f"dr{uuid.uuid4().hex[:8]}"
    cat.create_namespace(ns)
    yield s, cat, ns
    for ident in cat.list_tables(ns):
        cat.drop_table(ident)
    cat.drop_namespace(ns)
    for prefix in (f"{dr.WAREHOUSE}{ns}/", f"{dr.WAREHOUSE}{ns}.db/"):
        _wipe(s, prefix)


def _wipe(s, prefix: str) -> None:
    for key, entries in dr.history(s, prefix).items():
        for e in entries:
            dr.s3(s).delete_object(Bucket=s.bucket, Key=key, VersionId=e["version_id"])


def _table(cat, ident: str, dids: list[str]):
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField, StringType

    t = cat.create_table(
        ident,
        schema=Schema(
            NestedField(1, "did", StringType(), required=False),
            NestedField(2, "n", LongType(), required=False),
        ),
    )
    t.append(pa.Table.from_pylist([{"did": d, "n": i} for i, d in enumerate(dids)], schema=ROWS))
    return t


def _dids(cat, ident: str) -> list[str]:
    rows = cat.load_table(ident).scan(selected_fields=("did",)).to_arrow()
    return sorted(rows["did"].to_pylist())


def _prefix(s, table) -> str:
    return table.location().split(f"{s.bucket}/", 1)[1].rstrip("/") + "/"


def test_the_lake_bucket_is_versioned():
    assert dr.versioning_status(get_settings()) == "Enabled"


def test_noncurrent_versions_are_kept_for_the_window_then_purged(scratch):
    s, _, ns = scratch
    prefix = f"{dr.WAREHOUSE}{ns}/purge/"
    client = dr.s3(s)
    client.put_object(Bucket=s.bucket, Key=prefix + "f.parquet", Body=b"one")
    client.put_object(Bucket=s.bucket, Key=prefix + "f.parquet", Body=b"two")
    client.delete_object(Bucket=s.bucket, Key=prefix + "f.parquet")
    kept = dr.purge_noncurrent(s, timedelta(hours=1), prefix)
    assert kept == {"versions": 0, "markers": 0, "bytes": 0}
    assert len(dr.history(s, prefix)[prefix + "f.parquet"]) == 3  # 2 versions + delete marker
    purged = dr.purge_noncurrent(s, timedelta(0), prefix)
    assert (purged["versions"], purged["markers"]) == (2, 1)
    assert dr.history(s, prefix) == {}


def test_restore_returns_a_deleted_table_to_a_point_in_time_and_reapplies_erasure(scratch):
    s, cat, ns = scratch
    run = uuid.uuid4().hex[:6]
    ident = f"{ns}.events"
    dids = [f"did:plc:testdr{run}{i}" for i in range(5)]
    table = _table(cat, ident, dids)
    prefix = _prefix(s, table)
    time.sleep(1.5)  # S3 LastModified has one-second precision
    as_of = datetime.now(UTC)
    time.sleep(1.5)

    # After the restore point: more data, and an erasure request for one account.
    cat.load_table(ident).append(
        pa.Table.from_pylist([{"did": f"did:plc:testdr{run}late", "n": 9}], schema=ROWS)
    )
    now = datetime.now(UTC)
    cat.load_table("governance.erasure_requests").append(
        pa.Table.from_pylist(
            [
                {
                    "request_id": f"dr-{run}",
                    "scope": "account",
                    "did": dids[2],
                    "collection": None,
                    "rkey": None,
                    "uri": None,
                    "event_ts": now,
                    "source_ingested_at": now,
                    "detected_at": now,
                    "applied_at": now,
                }
            ],  # fmt: skip
            schema=ERASURE_REQUESTS_SCHEMA,
        )
    )

    # The disaster: every object of the table deleted, and its catalog entry gone.
    client = dr.s3(s)
    for key in dr.history(s, prefix):
        client.delete_object(Bucket=s.bucket, Key=key)
    cat.drop_table(ident)

    result = dr.restore_table(s, ident, as_of, location=prefix, erase_where=ACCOUNT_ERASED)
    assert result["restored"] > 0 and result["reerased_rows"] == 1
    # As it was at as_of, minus the account erased after it.
    assert _dids(cat, ident) == sorted(d for d in dids if d != dids[2])


def test_restore_refuses_the_erasure_request_log():
    with pytest.raises(ValueError, match="never restored"):
        dr.restore_table(get_settings(), "governance.erasure_requests", datetime.now(UTC))


def test_register_all_rebuilds_a_lost_catalog_from_the_bucket(scratch):
    s, cat, ns = scratch
    dids = [f"did:plc:testreg{i}" for i in range(3)]
    _table(cat, f"{ns}.one", dids)
    _table(cat, f"{ns}.two", dids[:1])
    _table(cat, f"{ns}.one__dbt_tmp", dids)  # what a failed dbt run leaves behind
    for name in ("one", "two", "one__dbt_tmp"):
        cat.drop_table(f"{ns}.{name}")  # catalog entries only: the files stay
    result = dr.register_all(s, [ns])
    assert sorted(result["registered"]) == [f"{ns}.one", f"{ns}.two"]
    assert result["skipped"] == [f"{ns}.one__dbt_tmp"] and result["failed"] == {}
    assert _dids(cat, f"{ns}.one") == dids
    # Trino reads the re-registered table too.
    conn = erasure.connect(s)
    assert erasure.execute(conn, f"SELECT count(*) FROM lake.{ns}.one")[0][0] == 3
