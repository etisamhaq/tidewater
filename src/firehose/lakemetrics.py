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
}
FILE_TABLES = ["lake.bronze.events", "lake.silver.events", "lake.silver.posts"]
PENDING = """
SELECT count(*),
       coalesce(to_milliseconds(current_timestamp - min(event_ts)) / 1000.0, 0)
FROM lake.governance.erasure_requests
WHERE applied_at IS NULL
"""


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
