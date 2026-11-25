"""End-to-end erasure proof (needs the compose stack, Trino included).

A canary post with a unique string goes through the whole pipeline, then is
deleted upstream. The test checks, in order:

1. the canary is readable in bronze and silver, and its bytes exist on storage
   (so the later "gone" checks are not vacuous);
2. after the erasure job: no query returns it (logical erasure), but its bytes
   are still on storage, which is exactly why maintenance exists;
3. after maintenance: no Parquet file anywhere in the bucket contains it
   (physical erasure).

The same is checked for an account deletion. The events use fake test DIDs.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest
from confluent_kafka import Producer

from firehose import erasure, maintenance
from firehose.config import get_settings
from tests import synthetic as syn

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[1]


def _produce(s, events: list[dict]) -> None:
    p = Producer({"bootstrap.servers": s.kafka_bootstrap, "enable.idempotence": True})
    for ev in events:
        p.produce(s.raw_topic, json.dumps(ev).encode(), key=ev["did"].encode())
    assert p.flush(30) == 0


def _write_until(s, predicate, timeout=120) -> None:
    env = os.environ | {"WRITER_BATCH_SECONDS": "2", "METRICS_PORT": "29999"}
    proc = subprocess.Popen(
        [sys.executable, "-m", "firehose.cli", "write"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if predicate():
                return
            time.sleep(2)
        raise TimeoutError("writer did not land the events")
    finally:
        proc.send_signal(signal.SIGTERM)
        proc.wait(60)


def _dbt(*args: str) -> None:
    subprocess.run(
        ["dbt", *args, "--profiles-dir", "."],
        cwd=ROOT / "dbt",
        check=True,
        stdout=subprocess.DEVNULL,
    )


def _count(conn, sql: str) -> int:
    return erasure.execute(conn, sql)[0][0]


def test_delete_propagates_logically_then_physically():
    s = get_settings()
    conn = erasure.connect(s)
    run = uuid.uuid4().hex
    post_canary, acct_canary = f"canary-post-{run}", f"canary-acct-{run}"
    author, doomed = 90_000 + int(run[:4], 16), 95_000 + int(run[4:8], 16)
    base = int(time.time() * 1e6)

    post = syn.commit(0, author=author, rkey=f"c{run[:12]}")
    post["commit"]["record"]["text"] = post_canary
    acct_post = syn.commit(1, author=doomed, rkey=f"d{run[:12]}")
    acct_post["commit"]["record"]["text"] = acct_canary
    for i, ev in enumerate((post, acct_post)):
        ev["time_us"], ev["commit"]["rev"] = base + i, f"rev{run}{i}"

    in_bronze = f"""SELECT count(*) FROM lake.bronze.events
                    WHERE strpos(record_json, '{run}') > 0"""
    _produce(s, [post, acct_post])
    _write_until(s, lambda: _count(conn, in_bronze) == 2)
    _dbt("run", "--select", "silver")
    in_silver = f"SELECT count(*) FROM lake.silver.posts WHERE strpos(text, '{run}') > 0"
    assert _count(conn, in_silver) == 2
    assert erasure.physical_scan(s, post_canary), "scan must see the canary before erasure"

    # Upstream deletes the post, and deletes the other account entirely.
    delete = syn.commit(2, op="delete", author=author, rkey=post["commit"]["rkey"])
    gone = syn.account(3, author=doomed, active=False, status="deleted")
    delete["time_us"], delete["commit"]["rev"] = base + 10, f"rev{run}d"
    gone["time_us"], gone["account"]["seq"] = base + 11, base
    _produce(s, [delete, gone])
    deletes = f"""SELECT count(*) FROM lake.bronze.events
                  WHERE did IN ('{syn.did(author)}', '{syn.did(doomed)}')
                    AND (operation = 'delete' OR kind = 'account')"""
    _write_until(s, lambda: _count(conn, deletes) == 2)

    erasure.run(s)
    assert _count(conn, in_bronze) == 0, "bronze still returns the deleted content"
    assert _count(conn, in_silver) == 0, "silver still returns the deleted content"
    applied = _count(
        conn,
        f"""SELECT count(*) FROM lake.governance.erasure_requests
            WHERE applied_at IS NOT NULL
              AND did IN ('{syn.did(author)}', '{syn.did(doomed)}')""",
    )
    assert applied == 2
    # Logically erased, but the old Parquet files (and snapshots) still exist.
    assert erasure.physical_scan(s, post_canary), "expected bytes to survive a DELETE"

    maintenance.run(s, retention="0s")
    assert erasure.physical_scan(s, post_canary) == []
    assert erasure.physical_scan(s, acct_canary) == []
