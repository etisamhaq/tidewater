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
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import trino
import trino.auth
from pyarrow import fs

from firehose.config import Settings

log = logging.getLogger(__name__)

ERASE_ACCOUNT_STATUSES = ("deleted", "takendown")
RESWEEP_HOURS = 2  # re-apply recent requests: an ingest rewind can re-deliver a create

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
    # The star schema (dbt gold): facts merge incrementally, so rows erased in
    # silver after they were merged are deleted here.
    ("lake.gold.fct_posts", f"post_uri IN {_RECORD} OR author_did IN {_ACCOUNT}"),
    ("lake.gold.fct_engagement", f"engagement_uri IN {_RECORD} OR actor_did IN {_ACCOUNT}"),
    # Flink's trending history (firehose.lake.TRENDING_TABLE).
    (
        "lake.gold.trending_windows",
        f"post_uri IN {_RECORD} OR split_part(post_uri, '/', 3) IN {_ACCOUNT}",
    ),
    # An erased account's status history; the next run records its final status.
    ("lake.gold.dim_account", f"did IN {_ACCOUNT}"),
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
    """A Trino connection. With TRINO_JWT_FILE set (deployed), authenticate with
    that token over TLS; the file is re-read on every connect because the
    kubelet rotates projected tokens. Locally, plain HTTP with a user name."""
    if s.trino_jwt_file:
        token = Path(s.trino_jwt_file).read_text().strip()
        return trino.dbapi.connect(
            host=s.trino_host,
            port=s.trino_port,
            catalog="lake",
            http_scheme="https",
            auth=trino.auth.JWTAuthentication(token),
            verify=s.trino_ca_file or True,
        )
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


def run(s: Settings) -> RunResult:
    t0 = time.monotonic()
    conn = connect(s)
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
    # The staged batch holds identifiers of deleted records; dropping it (Trino
    # deletes the files) keeps no history of it. CREATE OR REPLACE alone would.
    execute(conn, "DROP TABLE IF EXISTS lake.governance._erasure_batch")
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


def reapply(s: Settings, since, tables: dict[str, str]) -> int:
    """Re-apply every request applied since `since` (and any pending) to `tables`
    ({table: WHERE clause from LAYERS}). Used after a restore to a point in time
    (firehose.dr), so restored data never brings back what was erased later.
    Uses its own batch table, so it cannot collide with a scheduled run."""
    conn = connect(s)
    batch = "lake.governance._erasure_restore_batch"
    execute(
        conn,
        f"""CREATE OR REPLACE TABLE {batch} AS
            SELECT request_id, scope, did, uri FROM lake.governance.erasure_requests
            WHERE applied_at IS NULL
               OR applied_at >= from_iso8601_timestamp('{since.isoformat()}')""",
    )
    deleted = 0
    try:
        for table, where in tables.items():
            if _table_exists(conn, table):
                clause = where.replace("lake.governance._erasure_batch", batch)
                deleted += execute(conn, f"DELETE FROM {table} WHERE {clause}")[0][0] or 0
    finally:
        execute(conn, f"DROP TABLE IF EXISTS {batch}")
    log.info("re-applied erasure since %s: %d rows deleted", since, deleted)
    return deleted


def physical_scan(s: Settings, needle: str, prefix: str = "warehouse") -> list[str]:
    """Every Parquet file in the bucket whose decoded string columns contain `needle`.

    Searching raw bytes would prove nothing (Parquet pages are compressed), so
    each file is decoded. This includes files no snapshot references any more,
    and every noncurrent version in the versioned bucket (firehose.dr): the
    question is whether the bytes still exist, not whether a query sees them.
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
        if _contains(pq.read_table(info.path, filesystem=s3), needle):
            hits.append(info.path)
    return hits + _noncurrent_hits(s, needle, prefix)


def _contains(table: pa.Table, needle: str) -> bool:
    text_cols = [c for c in table.columns if c.type in (pa.string(), pa.large_string())]
    return any(pc.any(pc.match_substring(c, needle)).as_py() for c in text_cols)


def _noncurrent_hits(s: Settings, needle: str, prefix: str) -> list[str]:
    """Noncurrent Parquet versions (kept for the restore window) holding `needle`."""
    import io

    from firehose import dr

    client = dr.s3(s)
    hits = []
    for key, entries in dr.history(s, prefix.rstrip("/") + "/").items():
        if not key.endswith(".parquet"):
            continue
        for e in entries:
            if e["latest"] or e["marker"]:
                continue
            body = client.get_object(Bucket=s.bucket, Key=key, VersionId=e["version_id"])["Body"]
            if _contains(pq.read_table(io.BytesIO(body.read())), needle):
                hits.append(f"{s.bucket}/{key}?versionId={e['version_id']}")
    return hits
