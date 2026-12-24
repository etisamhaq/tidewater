"""Cross-engine reconciliation: Trino re-derives what Spark wrote.

gold.daily_rollup records the silver.events snapshot Spark read. Trino reads the
same table at that exact snapshot (time travel) and recomputes every number.
Two independent engines, one immutable input: any difference is a bug, not
timing, so the check demands exact equality.

Imports only the Trino client: it runs inside the Airflow image.
"""

from __future__ import annotations

import logging
from datetime import date

import trino

from firehose.config import Settings

log = logging.getLogger(__name__)


class ReconciliationError(AssertionError):
    pass


def _rows(conn, sql: str) -> list[tuple]:
    cur = conn.cursor()
    cur.execute(sql)
    return cur.fetchall()


def reconcile_day(s: Settings, day: date) -> dict:
    conn = trino.dbapi.connect(
        host=s.trino_host, port=s.trino_port, user=s.trino_user, catalog="lake"
    )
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
