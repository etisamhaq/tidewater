"""Exports lake health as Prometheus metrics by querying Trino on an interval.

Service metrics (ingest rate, consumer lag) say whether the processes are up.
These say whether the *data* is healthy: how stale each table is, whether small
files are piling up, and whether deletes are being honoured on time.
"""

from __future__ import annotations

import logging
import time

from firehose import metrics as m
from firehose.config import Settings
from firehose.erasure import connect, execute
from firehose.maintenance import file_stats

log = logging.getLogger(__name__)

FRESHNESS = {
    "bronze.events": "SELECT max(ingested_at) FROM lake.bronze.events "
    "WHERE event_ts > current_timestamp - INTERVAL '1' DAY",
    "silver.events": "SELECT max(_ingested_at) FROM lake.silver.events "
    "WHERE event_ts > current_timestamp - INTERVAL '1' DAY",
    "gold.activity_hourly": "SELECT max(_watermark) FROM lake.gold.activity_hourly",
    # This exporter's own queries are audited, so a healthy audit is never
    # more than a batch behind.
    "governance.query_log": "SELECT max(created_at) FROM lake.governance.query_log "
    "WHERE created_at > current_timestamp - INTERVAL '1' DAY",
}
FILE_TABLES = ["lake.bronze.events", "lake.silver.events", "lake.silver.posts"]
PENDING = """
SELECT count(*),
       coalesce(to_milliseconds(current_timestamp - min(event_ts)) / 1000.0, 0)
FROM lake.governance.erasure_requests
WHERE applied_at IS NULL
"""

# Data observability: is the *content* still what we expect?
# Volume per collection, for anomaly alerts against the same hour yesterday and
# last week. app.bsky.* only: third-party collections are unbounded label values.
VOLUME = """
SELECT collection, count(*)
FROM lake.bronze.events
WHERE kind = 'commit' AND collection LIKE 'app.bsky.%'
  AND event_ts >= date_trunc('hour', current_timestamp) - INTERVAL '1' HOUR
  AND event_ts < date_trunc('hour', current_timestamp)
GROUP BY 1
"""
# Fields the silver models extract from the JSON payload. A sudden rise in
# nulls means the upstream record shape changed and the extraction broke.
NULL_CHECKS = {
    ("silver.likes", "subject_uri"),
    ("silver.reposts", "subject_uri"),
    ("silver.follows", "subject_did"),
    ("silver.posts", "created_at"),
}
NULLS = """
SELECT coalesce(count_if({column} IS NULL) / nullif(cast(count(*) AS double), 0), 0)
FROM lake.{table}
WHERE event_ts > current_timestamp - INTERVAL '1' DAY
  AND _ingested_at > current_timestamp - INTERVAL '1' HOUR
"""
COLLECTIONS = "SELECT count(*) FROM lake.gold.collections_seen"


def scrape(s: Settings) -> None:
    conn = connect(s)
    for table, sql in FRESHNESS.items():
        try:
            newest = execute(conn, sql)[0][0]
            if newest is not None:
                m.LAKE_FRESHNESS.labels(table=table).set(time.time() - newest.timestamp())
        except Exception:
            m.LAKE_SCRAPE_ERRORS.inc()
            log.exception("freshness query failed for %s", table)
    for table in FILE_TABLES:
        try:
            data, deletes, avg_mb = file_stats(conn, table)
            short = table.removeprefix("lake.")
            m.LAKE_FILES.labels(table=short).set(data)
            m.LAKE_DELETE_FILES.labels(table=short).set(deletes)
            m.LAKE_AVG_FILE_MB.labels(table=short).set(avg_mb)
        except Exception:
            m.LAKE_SCRAPE_ERRORS.inc()
            log.exception("file stats failed for %s", table)
    try:
        rows = execute(conn, VOLUME)
        m.LAKE_COLLECTION_EVENTS.clear()
        for collection, n in rows:
            m.LAKE_COLLECTION_EVENTS.labels(collection=collection).set(n)
    except Exception:
        m.LAKE_SCRAPE_ERRORS.inc()
        log.exception("volume query failed")
    for table, column in sorted(NULL_CHECKS):
        try:
            ratio = execute(conn, NULLS.format(table=table, column=column))[0][0]
            m.LAKE_NULL_RATIO.labels(table=table, column=column).set(ratio)
        except Exception:
            m.LAKE_SCRAPE_ERRORS.inc()
            log.exception("null-ratio query failed for %s.%s", table, column)
    try:
        m.LAKE_COLLECTIONS_SEEN.set(execute(conn, COLLECTIONS)[0][0])
    except Exception:
        m.LAKE_SCRAPE_ERRORS.inc()
        log.exception("collections_seen query failed")
    try:
        pending, oldest = execute(conn, PENDING)[0]
        m.ERASURE_PENDING.set(pending)
        m.ERASURE_OLDEST_PENDING.set(oldest)
    except Exception:
        m.LAKE_SCRAPE_ERRORS.inc()
        log.exception("erasure backlog query failed")


def loop(s: Settings, interval: float) -> None:
    while True:
        t0 = time.monotonic()
        scrape(s)
        time.sleep(max(interval - (time.monotonic() - t0), 1))
