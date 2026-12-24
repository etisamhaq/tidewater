"""Helpers for integration tests that drive the real compose stack."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from confluent_kafka import Producer

ROOT = Path(__file__).resolve().parents[1]


def produce(s, events: list[dict]) -> None:
    p = Producer({"bootstrap.servers": s.kafka_bootstrap, "enable.idempotence": True})
    for ev in events:
        p.produce(s.raw_topic, json.dumps(ev).encode(), key=ev["did"].encode())
    assert p.flush(30) == 0


def write_until(s, predicate, timeout=120) -> None:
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


def dbt(*args: str) -> None:
    subprocess.run(
        ["dbt", *args, "--profiles-dir", "."],
        cwd=ROOT / "dbt",
        check=True,
        stdout=subprocess.DEVNULL,
    )
