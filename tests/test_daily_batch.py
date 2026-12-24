"""The daily batch end to end: Spark computes a day exactly, Trino agrees.

Runs the same script Dagster launches (spark/jobs/daily_rollup.py, local mode)
for today, on the lake the integration stack holds, then the reconciliation
Dagster runs as the asset check `reconciles_with_trino`.
"""

from __future__ import annotations

import subprocess
import sys
import time
import uuid
from datetime import UTC, datetime

import pytest

from firehose import erasure
from firehose.config import get_settings
from firehose.reconcile import reconcile_day, reconcile_lake_day
from tests import synthetic as syn
from tests.stack import ROOT, dbt, produce, write_until

pytestmark = pytest.mark.integration


def test_spark_rollup_reconciles_with_trino():
    s = get_settings()
    run = uuid.uuid4().hex[:8]
    base = 90_000 + int(run[:4], 16)
    events = [syn.commit(i, author=base + i % 3, rkey=f"d{i}{run}") for i in range(6)]
    now = int(time.time() * 1e6)
    for i, ev in enumerate(events):
        ev["time_us"] = now + i
        ev["commit"]["rev"] = f"rev{run}{i:03d}"
    produce(s, events)
    conn = erasure.connect(s)
    write_until(
        s,
        lambda: erasure.execute(
            conn, f"SELECT count(*) FROM lake.bronze.events WHERE strpos(rev, '{run}') > 0"
        )[0][0]
        >= len(events),
    )
    dbt("run", "--select", "silver.events")

    day = datetime.now(UTC).date()
    # The daily sweep: silver holds exactly bronze's event ids for the day.
    swept = reconcile_lake_day(s, day)
    assert swept["bronze_ids"] >= len(events)
    assert swept["missing_in_silver"] == swept["not_in_bronze"] == 0
    out = subprocess.run(
        [sys.executable, str(ROOT / "spark/jobs/daily_rollup.py"), "--day", str(day)],
        capture_output=True,
        text=True,
        timeout=900,
    )
    assert out.returncode == 0, out.stderr[-3000:]

    result = reconcile_day(s, day)
    assert result["mismatches"] == 0
    assert result["events"] >= len(events)
    # Idempotent: a second run replaces the day instead of adding to it.
    subprocess.run(
        [sys.executable, str(ROOT / "spark/jobs/daily_rollup.py"), "--day", str(day)],
        check=True,
        capture_output=True,
        timeout=900,
    )
    rows = erasure.execute(
        conn,
        "SELECT count(*) FROM lake.gold.daily_rollup "
        f"WHERE day = DATE '{day}' AND collection = '*'",
    )
    assert rows[0][0] == 1
