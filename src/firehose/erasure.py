"""Delete propagation: upstream deletes erase data from every layer.

Two service levels, measured separately (docs/adr/0005-erasure.md):

* Logical erasure: the record can no longer be read by any query.
  Target: 15 minutes from the upstream delete. Done by `run()`, which records
  `applied_at` per request so the latency is measured, not assumed.
* Physical erasure: the bytes are gone from object storage, including old
  snapshots that time travel could reach. Target: 24 hours. Done by
  `firehose.maintenance` (compaction + snapshot expiry + orphan removal) and
  proven by `physical_scan()`, which decodes every Parquet file in the bucket.

Policy: a record delete erases that record. An account with status `deleted`
or `takendown` has all of its content erased. `deactivated` and `suspended` are
reversible, so their content is kept and hidden by the `silver.accounts` status
instead. Delete and account events themselves are kept: they carry identifiers
only, and they are the audit trail.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import trino
from pyarrow import fs

from firehose.config import Settings

log = logging.getLogger(__name__)

ERASE_ACCOUNT_STATUSES = ("deleted", "takendown")
RESWEEP_HOURS = 2  # re-apply recent requests: an ingest rewind can re-deliver a create

DDL = [
    "CREATE SCHEMA IF NOT EXISTS lake.governance",
    """
    CREATE TABLE IF NOT EXISTS lake.governance.erasure_requests (
        request_id varchar,
        scope varchar,
        did varchar,
        collection varchar,
        rkey varchar,
        uri varchar,
        event_ts timestamp(6) with time zone,
        source_ingested_at timestamp(6) with time zone,
        detected_at timestamp(6) with time zone,
        applied_at timestamp(6) with time zone
    ) WITH (partitioning = ARRAY['day(event_ts)'])
    """,
    """
    CREATE TABLE IF NOT EXISTS lake.governance.erasure_runs (
        run_started_at timestamp(6) with time zone,
        detected bigint,
        applied bigint,
        rows_deleted bigint,
        seconds double
    )
    """,
]

DETECT = f"""
INSERT INTO lake.governance.erasure_requests
WITH w AS (
    SELECT coalesce(max(source_ingested_at), TIMESTAMP '1970-01-01 00:00:00 UTC')
           - INTERVAL '15' MINUTE AS since
    FROM lake.governance.erasure_requests
),
candidates AS (
    SELECT event_id, 'record' AS scope, did, collection, rkey,
           'at://' || did || '/' || collection || '/' || rkey AS uri,
           event_ts, ingested_at
    FROM lake.bronze.events, w
    WHERE kind = 'commit' AND operation = 'delete' AND ingested_at > w.since
    UNION ALL
    SELECT event_id, 'account', did, NULL, NULL, NULL, event_ts, ingested_at
    FROM lake.bronze.events, w
    WHERE kind = 'account'
      AND account_status IN ({", ".join(f"'{x}'" for x in ERASE_ACCOUNT_STATUSES)})
      AND ingested_at > w.since
),
dedup AS (
    SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY ingested_at) AS rn
    FROM candidates
)
SELECT event_id, scope, did, collection, rkey, uri, event_ts, ingested_at,
       current_timestamp, CAST(NULL AS timestamp(6) with time zone)
FROM dedup d
WHERE rn = 1
  AND NOT EXISTS (
      SELECT 1 FROM lake.governance.erasure_requests r WHERE r.request_id = d.event_id
  )
"""

# Requests to (re)apply in this run, frozen into a temp table first so every
# layer is cleaned against exactly the same set.
STAGE = f"""
CREATE OR REPLACE TABLE lake.governance._erasure_batch AS
SELECT request_id, scope, did, uri
FROM lake.governance.erasure_requests
WHERE applied_at IS NULL
   OR applied_at > current_timestamp - INTERVAL '{RESWEEP_HOURS}' HOUR
"""

_RECORD = "(SELECT uri FROM lake.governance._erasure_batch WHERE scope = 'record')"
_ACCOUNT = "(SELECT did FROM lake.governance._erasure_batch WHERE scope = 'account')"

# (table, WHERE clause). Bronze keeps delete/account events (identifiers only).
LAYERS: list[tuple[str, str]] = [
    (
        "lake.bronze.events",
        f"""kind IN ('commit', 'identity') AND coalesce(operation, '') <> 'delete' AND (
              ('at://' || did || '/' || collection || '/' || rkey) IN {_RECORD}
              OR did IN {_ACCOUNT})""",
    ),
    (
        "lake.silver.events",
        f"""coalesce(operation, '') <> 'delete' AND kind <> 'account' AND (
              ('at://' || did || '/' || collection || '/' || rkey) IN {_RECORD}
              OR did IN {_ACCOUNT})""",
    ),
    *[
        (f"lake.silver.{t}", f"uri IN {_RECORD} OR did IN {_ACCOUNT}")
        for t in ("posts", "likes", "reposts", "follows")
    ],
    (
        "lake.gold.post_engagement_7d",
        f"post_uri IN {_RECORD} OR split_part(post_uri, '/', 3) IN {_ACCOUNT}",
    ),
]

MARK_APPLIED = """
UPDATE lake.governance.erasure_requests
SET applied_at = current_timestamp
WHERE applied_at IS NULL
  AND request_id IN (SELECT request_id FROM lake.governance._erasure_batch)
"""


@dataclass
class RunResult:
    detected: int
    applied: int
    rows_deleted: int
    seconds: float


def connect(s: Settings, user: str | None = None) -> trino.dbapi.Connection:
    return trino.dbapi.connect(
        host=s.trino_host, port=s.trino_port, user=user or s.trino_user, catalog="lake"
    )


def execute(conn, sql: str) -> list[tuple]:
    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    return rows


def _table_exists(conn, fq: str) -> bool:
    _, schema, table = fq.split(".")
    return bool(
        execute(
            conn,
            "SELECT 1 FROM lake.information_schema.tables "
            f"WHERE table_schema = '{schema}' AND table_name = '{table}'",
        )
    )


def ensure_tables(conn) -> None:
    for stmt in DDL:
        execute(conn, stmt)


def run(s: Settings) -> RunResult:
    t0 = time.monotonic()
    conn = connect(s)
    ensure_tables(conn)
    detected = execute(conn, DETECT)[0][0]
    execute(conn, STAGE)
    rows_deleted = 0
    for table, where in LAYERS:
        if not _table_exists(conn, table):
            continue  # layer not built yet (first run before dbt)
        n = execute(conn, f"DELETE FROM {table} WHERE {where}")[0][0] or 0
        if n:
            log.info("erased %d rows from %s", n, table)
        rows_deleted += n
    applied = execute(conn, MARK_APPLIED)[0][0]
    secs = time.monotonic() - t0
    execute(
        conn,
        "INSERT INTO lake.governance.erasure_runs VALUES "
        f"(current_timestamp, {detected}, {applied}, {rows_deleted}, {secs:.3f})",
    )
    log.info(
        "erasure: %d new requests, %d applied, %d rows deleted in %.1fs",
        detected,
        applied,
        rows_deleted,
        secs,
    )
    return RunResult(detected, applied, rows_deleted, secs)


def physical_scan(s: Settings, needle: str, prefix: str = "warehouse") -> list[str]:
    """Every Parquet file in the bucket whose decoded string columns contain `needle`.

    Searching raw bytes would prove nothing (Parquet pages are compressed), so
    each file is decoded. This includes files no snapshot references any more:
    the question is whether the bytes still exist, not whether a query sees them.
    """
    s3 = fs.S3FileSystem(
        endpoint_override=s.s3_endpoint or None,
        access_key=s.s3_access_key or None,
        secret_key=s.s3_secret_key or None,
        region=s.s3_region,
        scheme="http" if s.s3_endpoint.startswith("http://") else "https",
    )
    hits = []
    for info in s3.get_file_info(fs.FileSelector(f"{s.bucket}/{prefix}", recursive=True)):
        if info.type != fs.FileType.File or not info.path.endswith(".parquet"):
            continue
        table = pq.read_table(info.path, filesystem=s3)
        text_cols = [c for c in table.columns if c.type in (pa.string(), pa.large_string())]
        if any(pc.any(pc.match_substring(c, needle)).as_py() for c in text_cols):
            hits.append(info.path)
    return hits
