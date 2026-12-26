"""Exactly-once proof against the real stack (docker compose up).

Run with: uv run pytest -m integration
"""

from __future__ import annotations

import os
import random
import signal
import subprocess
import sys
import threading
import time
import uuid

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from firehose.config import get_settings
from firehose.lake import catalog, committed_offsets
from tests import synthetic

pytestmark = pytest.mark.integration

N_EVENTS = 60_000
PARTITIONS = 4
RATE = 2_000  # events/s: the topic keeps growing for ~30 s while writers run


def _trickle(bootstrap: str, topic: str) -> None:
    p = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "linger.ms": 20})
    t0 = time.monotonic()
    for i, ev in enumerate(synthetic.stream(N_EVENTS)):
        p.produce(topic, ev, key=str(i % 97).encode())
        if i % 1000 == 0:
            p.poll(0)
            ahead = i / RATE - (time.monotonic() - t0)
            if ahead > 0:
                time.sleep(ahead)
    assert p.flush(60) == 0


@pytest.fixture
def live_topic():
    """A fresh topic that is still being written to while the test runs."""
    s = get_settings()
    run = uuid.uuid4().hex[:8]
    topic, table = f"test.eo.{run}", f"test.eo_{run}"
    admin = AdminClient({"bootstrap.servers": s.kafka_bootstrap})
    admin.create_topics([NewTopic(topic, PARTITIONS, 1)])[topic].result()
    producer = threading.Thread(target=_trickle, args=(s.kafka_bootstrap, topic), daemon=True)
    producer.start()
    yield s, topic, table
    producer.join(120)
    admin.delete_topics([topic])
    cat = catalog(s)
    if cat.table_exists(table):
        cat.purge_table(table)


def _writer(topic: str, table: str, group: str, *, seconds: float, log=None) -> subprocess.Popen:
    env = os.environ | {
        "WRITER_GROUP": group,
        "WRITER_BATCH_ROWS": "3000",
        "WRITER_BATCH_SECONDS": "1",
        # 0: the OS picks a free port. A random one could collide with another
        # writer or with an ephemeral port already in use (Address already in use).
        "METRICS_PORT": "0",
    }
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "firehose.cli",
            "write",
            "--topic",
            topic,
            "--table",
            table,
            "--max-seconds",
            str(seconds),
        ],
        env=env,
        stdout=log or subprocess.DEVNULL,
        stderr=subprocess.STDOUT,
    )


def _assert_exactly_once(s, topic: str, table: str) -> None:
    t = catalog(s).load_table(table)
    rows = t.scan(selected_fields=("event_id",)).to_arrow().column("event_id").to_pylist()
    c = Consumer({"bootstrap.servers": s.kafka_bootstrap, "group.id": "verify"})
    high = {
        p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
        for p in range(PARTITIONS)
    }
    c.close()
    assert committed_offsets(t, topic) == high, "table offsets must equal the end of the topic"
    assert len(rows) == N_EVENTS, f"{len(rows)} rows for {N_EVENTS} events"
    assert len(set(rows)) == N_EVENTS, "duplicate rows in bronze"


def _wait_until_caught_up(s, topic, table, proc, timeout=180):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if sum(committed_offsets(catalog(s).load_table(table), topic).values()) == N_EVENTS:
                break
        except Exception:
            pass
        time.sleep(1)
    proc.send_signal(signal.SIGTERM)
    proc.wait(60)


def _progress(s, topic: str, table: str) -> int:
    cat = catalog(s)
    if not cat.table_exists(table):
        return 0
    return sum(committed_offsets(cat.load_table(table), topic).values())


def test_survives_repeated_sigkill(live_topic):
    s, topic, table = live_topic
    group = f"g-{uuid.uuid4().hex[:6]}"
    rng = random.Random(1)
    progress = []
    for _ in range(5):
        before = _progress(s, topic, table)
        proc = _writer(topic, table, group, seconds=600)
        end = time.monotonic() + 90
        while _progress(s, topic, table) == before and time.monotonic() < end:
            time.sleep(0.2)
        time.sleep(rng.uniform(0, 1.5))  # lands mid-batch or mid-commit
        proc.send_signal(signal.SIGKILL)
        proc.wait()
        progress.append(_progress(s, topic, table))
    # The kills must have interrupted real work, not an idle, finished writer.
    # Kills must interrupt a writer that is making progress mid-stream.
    assert sum(0 < d < N_EVENTS for d in progress) >= 3, progress
    assert progress == sorted(progress), progress
    proc = _writer(topic, table, group, seconds=600)
    _wait_until_caught_up(s, topic, table, proc)
    _assert_exactly_once(s, topic, table)


def test_zombie_writer_is_fenced(live_topic, tmp_path):
    # Two writers in *different* consumer groups both read every partition, the
    # worst case of a stale deployment left running. Fencing must keep bronze
    # exact: one commits, the other detects the moved offsets and re-seeks.
    s, topic, table = live_topic
    logs = [tmp_path / "a.log", tmp_path / "b.log"]
    with open(logs[0], "w") as la, open(logs[1], "w") as lb:
        a = _writer(topic, table, f"a-{uuid.uuid4().hex[:6]}", seconds=600, log=la)
        b = _writer(topic, table, f"b-{uuid.uuid4().hex[:6]}", seconds=600, log=lb)
        _wait_until_caught_up(s, topic, table, a)
        b.send_signal(signal.SIGTERM)
        b.wait(60)
    # Both must have run to the end: a writer that crashed at start (it once
    # lost the table-creation race) leaves the other alone, and nothing collides.
    for proc, path in zip((a, b), logs, strict=True):
        tail = path.read_text()[-3000:]
        assert proc.returncode == 0, f"{path.name} exited {proc.returncode}:\n{tail}"
    _assert_exactly_once(s, topic, table)
    fenced = sum(p.read_text().count("fenced, re-seeking") for p in logs)
    assert fenced > 0, "the two writers never collided, so fencing was not exercised"


def test_expired_offsets_stop_the_writer(tmp_path):
    # The writer is down while Kafka expires events it never committed. On
    # restart it must refuse to run (OffsetGapError), not jump over the hole.
    s = get_settings()
    run = uuid.uuid4().hex[:8]
    topic, table, parts = f"test.gap.{run}", f"test.gap_{run}", 2
    admin = AdminClient({"bootstrap.servers": s.kafka_bootstrap})
    admin.create_topics([NewTopic(topic, parts, 1)])[topic].result()
    p = Producer({"bootstrap.servers": s.kafka_bootstrap, "enable.idempotence": True})
    events = list(synthetic.stream(3000))
    try:
        for i, ev in enumerate(events[:2000]):
            p.produce(topic, ev, key=str(i % 7).encode())
        assert p.flush(30) == 0
        proc = _writer(topic, table, f"g-{run}", seconds=120)
        end = time.monotonic() + 90
        while _progress(s, topic, table) < 2000 and time.monotonic() < end:
            time.sleep(0.5)
        proc.send_signal(signal.SIGTERM)
        proc.wait(60)
        before = committed_offsets(catalog(s).load_table(table), topic)
        assert sum(before.values()) == 2000

        # While it is down: more events arrive, then retention removes all of them.
        for i, ev in enumerate(events[2000:]):
            p.produce(topic, ev, key=str(i % 7).encode())
        assert p.flush(30) == 0
        c = Consumer({"bootstrap.servers": s.kafka_bootstrap, "group.id": "verify"})
        high = {
            q: c.get_watermark_offsets(TopicPartition(topic, q), timeout=10)[1]
            for q in range(parts)
        }
        c.close()
        for fut in admin.delete_records(
            [TopicPartition(topic, q, high[q]) for q in range(parts)]
        ).values():
            fut.result()

        log = tmp_path / "w.log"
        with open(log, "w") as f:
            proc = _writer(topic, table, f"g-{run}", seconds=60, log=f)
            assert proc.wait(60) != 0, "writer must stop on an offset gap"
        assert "OffsetGapError" in log.read_text()
        after = committed_offsets(catalog(s).load_table(table), topic)
        assert after == before, "nothing may be committed across the gap"
    finally:
        admin.delete_topics([topic])
        cat = catalog(s)
        if cat.table_exists(table):
            cat.purge_table(table)
