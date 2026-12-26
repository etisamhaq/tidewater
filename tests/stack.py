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
    run_until(["write"], predicate, timeout, {"WRITER_BATCH_SECONDS": "2"})


def run_until(command: list[str], predicate, timeout=120, env: dict | None = None) -> None:
    """Run a firehose command until predicate() holds, then stop it."""
    env = os.environ | {"METRICS_PORT": "0"} | (env or {})  # 0: any free port
    proc = subprocess.Popen(
        [sys.executable, "-m", "firehose.cli", *command],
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
        raise TimeoutError(f"firehose {' '.join(command)}: condition not met in {timeout}s")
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
