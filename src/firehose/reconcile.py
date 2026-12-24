"""Reconciliation: Trino re-derives what Spark wrote, and silver is checked
against bronze one day at a time (reconcile_lake_day).

gold.daily_rollup records the silver.events snapshot Spark read. Trino reads the
same table at that exact snapshot (time travel) and recomputes every number.
Two independent engines, one immutable input: any difference is a bug, not
timing, so the check demands exact equality.

Imports only the Trino client. Dagster runs it as the asset check
`reconciles_with_trino` after each daily Spark run.
"""

from __future__ import annotations

import logging
from datetime import date

from firehose.config import Settings
from firehose.erasure import connect

log = logging.getLogger(__name__)


class ReconciliationError(AssertionError):
    pass


def _rows(conn, sql: str) -> list[tuple]:
    cur = conn.cursor()
    cur.execute(sql)
    return cur.fetchall()


def reconcile_day(s: Settings, day: date) -> dict:
    conn = connect(s)
    spark_rows = _rows(
        conn,
        f"""SELECT collection, operation, events, distinct_actors, source_snapshot_id
            FROM lake.gold.daily_rollup WHERE day = DATE '{day}'""",
    )
    if not spark_rows:
        raise ReconciliationError(f"gold.daily_rollup has no rows for {day}")
    snapshots = {r[4] for r in spark_rows}
    if len(snapshots) != 1:
        raise ReconciliationError(f"{day} was built from several snapshots: {snapshots}")
    snap = snapshots.pop()
    alive = _rows(
        conn, f'SELECT count(*) FROM lake.silver."events$snapshots" WHERE snapshot_id = {snap}'
    )[0][0]
    if not alive:
        raise ReconciliationError(
            f"snapshot {snap} that Spark read for {day} has expired (it is tagged for "
            "6 h only, because it can hold erased rows); re-run spark_daily_rollup, "
            "which recomputes the day at a fresh snapshot, then this check"
        )
    trino_rows = _rows(
        conn,
        f"""WITH e AS (
                SELECT coalesce(collection, '(none)') AS collection,
                       coalesce(operation, '(none)') AS operation, did
                FROM lake.silver.events FOR VERSION AS OF {snap}
                WHERE CAST(event_ts AS date) = DATE '{day}')
            SELECT collection, operation, count(*), count(DISTINCT did) FROM e GROUP BY 1, 2
            UNION ALL
            SELECT '*', '*', count(*), count(DISTINCT did) FROM e""",
    )
    spark = {(c, o): (n, d) for c, o, n, d, _ in spark_rows}
    trino_ = {(c, o): (n, d) for c, o, n, d in trino_rows}
    diffs = {
        k: {"spark": spark.get(k), "trino": trino_.get(k)}
        for k in spark.keys() | trino_.keys()
        if spark.get(k) != trino_.get(k)
    }
    result = {
        "day": str(day),
        "snapshot_id": snap,
        "groups": len(spark),
        "events": spark[("*", "*")][0],
        "distinct_actors": spark[("*", "*")][1],
        "mismatches": len(diffs),
    }
    if diffs:
        sample = dict(list(diffs.items())[:5])
        raise ReconciliationError(f"Spark and Trino disagree on {len(diffs)} groups: {sample}")
    log.info("reconciled %s", result)
    return result


# The daily sweep compares one day in this many hash buckets: one query per
# bucket keeps each join near 1.3M ids at live rates, inside the local Trino's
# per-query memory, where the whole day (~20M ids) at once is not.
SWEEP_BUCKETS = 16


def reconcile_lake_day(s: Settings, day: date, buckets: int = SWEEP_BUCKETS) -> dict:
    """bronze.events and silver.events hold exactly the same event ids for `day`.

    The 5-minute dbt test bronze_reconciles_with_silver only sees a recent
    window; this covers every day, one partition at a time (both tables are
    partitioned by day(event_ts), so each query reads one partition per side).
    Missing ids are lost events; phantom ids are silver rows bronze never had.
    """
    conn = connect(s)
    window = (
        f"event_ts >= TIMESTAMP '{day} 00:00:00 UTC' "
        f"AND event_ts < TIMESTAMP '{day} 00:00:00 UTC' + INTERVAL '1' DAY"
    )
    totals = {"bronze_ids": 0, "silver_ids": 0, "missing_in_silver": 0, "not_in_bronze": 0}
    for k in range(buckets):
        hashed = "from_big_endian_64(xxhash64(to_utf8(event_id)))"
        bucket = f"bitwise_and({hashed}, {buckets - 1}) = {k}"
        (b, sv, missing, phantom), *_ = _rows(
            conn,
            f"""WITH b AS (SELECT DISTINCT event_id FROM lake.bronze.events
                           WHERE {window} AND {bucket}),
                     s AS (SELECT event_id FROM lake.silver.events WHERE {window} AND {bucket})
                SELECT count(b.event_id), count(s.event_id),
                       count_if(s.event_id IS NULL), count_if(b.event_id IS NULL)
                FROM b FULL OUTER JOIN s ON b.event_id = s.event_id""",
        )
        for key, n in zip(totals, (b, sv, missing, phantom), strict=True):
            totals[key] += n
    result = {"day": str(day), "buckets": buckets, **totals}
    if totals["missing_in_silver"] or totals["not_in_bronze"]:
        raise ReconciliationError(f"bronze and silver.events differ on {day}: {result}")
    log.info("lake reconciled %s", result)
    return result
