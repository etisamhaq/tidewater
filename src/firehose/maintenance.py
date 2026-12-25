"""Table maintenance: compaction, retention, snapshot expiry, orphan cleanup.

This is also the second half of erasure. A Trino DELETE writes delete files;
the original Parquet file still holds the erased bytes, and so does every old
snapshot. Compaction rewrites files with their deletes applied, expiry drops the
snapshots that pointed at the old files, and orphan removal deletes anything no
snapshot references. Only after all three are the bytes gone.
"""

from __future__ import annotations

import json
import logging
import re
import time
from datetime import date, timedelta

from trino.exceptions import TrinoQueryError

from firehose.audit import AUDIT_RETENTION_DAYS
from firehose.config import Settings
from firehose.erasure import _table_exists, connect, execute

log = logging.getLogger(__name__)

# History kept in the two event logs. Must equal the dbt var
# event_log_retention_days (tests/test_retention.py checks it).
RETENTION_DAYS = 30
EVENT_LOGS = ["lake.bronze.events", "lake.silver.events"]

# Files below this size are rewritten by compaction.
SMALL_FILE = "96MB"
SMALL_FILE_BYTES = 96 * 1024 * 1024


class MaintenanceIncomplete(RuntimeError):
    """Some partitions could not be compacted; their deleted bytes are still on storage."""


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
    # The star schema: erased rows must also leave these tables' snapshots.
    "lake.gold.fct_posts",
    "lake.gold.fct_engagement",
    "lake.gold.dim_account",
    # Flink commits every checkpoint (30 s): many small files, compacted here.
    "lake.gold.trending_windows",
    "lake.governance.erasure_requests",
    "lake.governance.erasure_runs",
    "lake.governance.query_log",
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


def _partitioning(conn, table: str) -> list[str] | None:
    """The table's partition transforms, e.g. ['day(event_ts)', 'kind']; [] if unpartitioned."""
    ddl = execute(conn, f"SHOW CREATE TABLE {table}")[0][0]
    m = re.search(r"partitioning = ARRAY\[([^\]]*)\]", ddl)
    return [x.strip().strip("'") for x in m.group(1).split(",")] if m else []


def _column_types(conn, table: str) -> dict[str, str]:
    _, schema, name = table.split(".")
    rows = execute(
        conn,
        "SELECT column_name, data_type FROM lake.information_schema.columns "
        f"WHERE table_schema = '{schema}' AND table_name = '{name}'",
    )
    return dict(rows)


def _literal(value, sql_type: str) -> str:
    if sql_type == "date":
        return f"DATE '{value}'"
    if sql_type.startswith(("varchar", "char")):
        return "'" + str(value).replace("'", "''") + "'"
    if sql_type == "boolean":
        return "true" if value else "false"
    return str(value)


def _predicate(transform: str, value, types: dict[str, str]) -> str | None:
    """SQL that selects one partition value, or None if the transform is not handled."""
    m = re.fullmatch(r"day\((\w+)\)", transform)
    if m:
        col, d = m.group(1), date.fromisoformat(str(value))
        return (
            f"{col} >= TIMESTAMP '{d} 00:00:00 UTC' "
            f"AND {col} < TIMESTAMP '{d + timedelta(days=1)} 00:00:00 UTC'"
        )
    if re.fullmatch(r"\w+", transform) and transform in types:
        if value is None:
            return f"{transform} IS NULL"
        return f"{transform} = {_literal(value, types[transform])}"
    return None


def compaction_targets(conn, table: str) -> list[str] | None:
    """One WHERE clause per partition that needs compaction, partitions with
    delete files first (they hold erased bytes). None: compact the whole table
    in one statement (unpartitioned, or a transform this does not handle)."""
    transforms = _partitioning(conn, table)
    if not transforms:
        return None
    types = _column_types(conn, table)
    cat, schema, name = table.split(".")
    rows = execute(
        conn,
        f"""SELECT json_format(CAST(partition AS JSON)),
                   count_if(content <> 0),
                   count_if(content = 0 AND file_size_in_bytes < {SMALL_FILE_BYTES})
            FROM {cat}.{schema}."{name}$files"
            GROUP BY 1
            HAVING count_if(content <> 0) > 0
                OR count_if(content = 0 AND file_size_in_bytes < {SMALL_FILE_BYTES}) > 1
            ORDER BY 2 DESC, 3 DESC""",
    )
    targets = []
    for part_json, _, _ in rows:
        values = list(json.loads(part_json).values())
        if len(values) != len(transforms):
            return None
        preds = [_predicate(t, v, types) for t, v in zip(transforms, values, strict=True)]
        if any(p is None for p in preds):
            return None
        targets.append(" AND ".join(preds))
    return targets


def compact(conn, table: str) -> list[str]:
    """Compact the table one partition at a time; returns the partitions that failed.

    Per partition, not one statement for the table: a whole-table OPTIMIZE has
    to fit every rewritten partition into one query's memory, and after an
    outage or a burst (one day of bronze held 80 small files, 500 MB of JSON)
    that exceeds Trino's limit and the run fails, leaving every partition,
    including those holding erased rows, uncompacted. A partition that is too
    large on its own is skipped and reported; the rest still compact.
    """
    alter = f"ALTER TABLE {table} EXECUTE optimize(file_size_threshold => '{SMALL_FILE}')"
    targets = compaction_targets(conn, table)
    if targets is None:
        execute(conn, alter)
        return []
    failed = []
    for where in targets:
        try:
            execute(conn, f"{alter} WHERE {where}")
        except TrinoQueryError as e:
            if e.error_type != "INSUFFICIENT_RESOURCES":
                raise
            log.warning("%s: partition %s too large to compact: %s", table, where, e.error_name)
            failed.append(where)
    return failed


def run(
    s: Settings,
    *,
    retention: str = "1h",
    tables: list[str] | None = None,
    version_window: timedelta | None = None,
) -> dict:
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
    # The access audit keeps its own, longer retention (firehose.audit).
    if _table_exists(conn, "lake.governance.query_log"):
        execute(
            conn,
            "DELETE FROM lake.governance.query_log WHERE created_at < "
            f"date_trunc('day', current_timestamp - INTERVAL '{AUDIT_RETENTION_DAYS}' DAY)",
        )
    for table in tables or TABLES:
        if not _table_exists(conn, table):
            continue
        t0 = time.monotonic()
        before = file_stats(conn, table)
        alter = f"ALTER TABLE {table} EXECUTE"
        failed = compact(conn, table)
        execute(conn, f"{alter} expire_snapshots(retention_threshold => '{retention}')")
        execute(conn, f"{alter} remove_orphan_files(retention_threshold => '{retention}')")
        after = file_stats(conn, table)
        report[table] = {
            "before": before,
            "after": after,
            "seconds": round(time.monotonic() - t0, 2),
            "failed_partitions": failed,
        }
        log.info(
            "%s files %s -> %s (data, delete, avg MB) in %.1fs",
            table,
            before,
            after,
            time.monotonic() - t0,
        )
    # Last: files orphan removal just deleted are now noncurrent versions in the
    # versioned bucket; drop those older than the restore window (firehose.dr).
    from firehose import dr

    window = dr.RESTORE_WINDOW if version_window is None else version_window
    report["noncurrent_versions"] = dr.purge_noncurrent(s, window)
    # Expiry and orphan removal still ran for every table; fail the run so the
    # skipped partitions (whose erased bytes are still on storage) are seen.
    incomplete = {
        t: r["failed_partitions"]
        for t, r in report.items()
        if isinstance(r, dict) and r.get("failed_partitions")
    }
    if incomplete:
        raise MaintenanceIncomplete(f"partitions not compacted: {incomplete}")
    return report
