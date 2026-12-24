"""Table maintenance: compaction, retention, snapshot expiry, orphan cleanup.

This is also the second half of erasure. A Trino DELETE writes delete files;
the original Parquet file still holds the erased bytes, and so does every old
snapshot. Compaction rewrites files with their deletes applied, expiry drops the
snapshots that pointed at the old files, and orphan removal deletes anything no
snapshot references. Only after all three are the bytes gone.
"""

from __future__ import annotations

import logging
import time

from firehose.config import Settings
from firehose.erasure import _table_exists, connect, execute

log = logging.getLogger(__name__)

# History kept in the two event logs. Must equal the dbt var
# event_log_retention_days (tests/test_retention.py checks it).
RETENTION_DAYS = 30
EVENT_LOGS = ["lake.bronze.events", "lake.silver.events"]

TABLES = [
    "lake.bronze.events",
    "lake.silver.events",
    "lake.silver.posts",
    "lake.silver.likes",
    "lake.silver.reposts",
    "lake.silver.follows",
    "lake.silver.accounts",
    "lake.gold.activity_hourly",
    "lake.gold.collections_seen",
    "lake.gold.post_engagement_7d",
    "lake.gold.daily_rollup",
    "lake.governance.erasure_requests",
    "lake.governance.erasure_runs",
]


def file_stats(conn, table: str) -> tuple[int, int, float]:
    """(data files, delete files, average data file MB)."""
    cat, schema, name = table.split(".")
    rows = execute(
        conn,
        f"""SELECT count_if(content = 0), count_if(content <> 0),
                   coalesce(avg(CASE WHEN content = 0 THEN file_size_in_bytes END), 0) / 1048576.0
            FROM {cat}.{schema}."{name}$files" """,
    )
    return int(rows[0][0]), int(rows[0][1]), float(rows[0][2])


def run(s: Settings, *, retention: str = "1h", tables: list[str] | None = None) -> dict:
    conn = connect(s)
    report = {}
    # Retention first so compaction does not rewrite data about to be dropped.
    # Both logs are partitioned by day(event_ts), so this is a whole-partition
    # delete: Trino drops the files from metadata, no rewrite.
    for log_table in EVENT_LOGS:
        if _table_exists(conn, log_table):
            execute(
                conn,
                f"DELETE FROM {log_table} WHERE event_ts < "
                f"date_trunc('day', current_timestamp - INTERVAL '{RETENTION_DAYS}' DAY)",
            )
    for table in tables or TABLES:
        if not _table_exists(conn, table):
            continue
        t0 = time.monotonic()
        before = file_stats(conn, table)
        alter = f"ALTER TABLE {table} EXECUTE"
        execute(conn, f"{alter} optimize(file_size_threshold => '96MB')")
        execute(conn, f"{alter} expire_snapshots(retention_threshold => '{retention}')")
        execute(conn, f"{alter} remove_orphan_files(retention_threshold => '{retention}')")
        after = file_stats(conn, table)
        report[table] = {
            "before": before,
            "after": after,
            "seconds": round(time.monotonic() - t0, 2),
        }
        log.info(
            "%s files %s -> %s (data, delete, avg MB) in %.1fs",
            table,
            before,
            after,
            time.monotonic() - t0,
        )
    return report
