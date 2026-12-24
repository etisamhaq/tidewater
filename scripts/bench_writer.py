"""Writer throughput benchmark: how far above the live rate can bronze go?

Loads a recording of real Jetstream traffic into a dedicated topic N times over
(each copy gets distinct event ids), then times K writer processes draining it
into a fresh Iceberg table. Output: one JSON line per run, appended to
docs/benchmarks/writer.jsonl. Nothing here is estimated; every number is timed.

    uv run python scripts/bench_writer.py --repeat 20 --writers 1 3

CI runs it as a regression check on synthetic events (no recording of real
traffic leaves this machine), failing below a floor:

    uv run python -m scripts.bench_writer --synthetic 44714 --repeat 20 --writers 1 \
        --min-events-per-second 5000 --out .scratch/writer-ci.jsonl
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys
import time
import uuid
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from firehose.config import get_settings
from firehose.lake import catalog, committed_offsets

ROOT = Path(__file__).resolve().parents[1]
PARTITIONS = 6


def high_watermarks(s, topic: str) -> int:
    c = Consumer({"bootstrap.servers": s.kafka_bootstrap, "group.id": "bench"})
    total = sum(
        c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in range(PARTITIONS)
    )
    c.close()
    return total


def run_once(s, topic: str, total: int, writers: int, batch_rows: int, batch_s: float) -> dict:
    table = f"bench.w{writers}_{uuid.uuid4().hex[:6]}"
    group = f"bench-{uuid.uuid4().hex[:6]}"
    env = os.environ | {
        "WRITER_GROUP": group,
        "WRITER_BATCH_ROWS": str(batch_rows),
        "WRITER_BATCH_SECONDS": str(batch_s),
    }
    logs = [ROOT / ".scratch" / f"bench-{group}-{i}.log" for i in range(writers)]
    procs = []
    t0 = time.monotonic()
    for i, log in enumerate(logs):
        procs.append(
            subprocess.Popen(
                [sys.executable, "-m", "firehose.cli", "write", "--topic", topic, "--table", table],
                env=env | {"METRICS_PORT": str(30000 + i)},
                stdout=log.open("w"),
                stderr=subprocess.STDOUT,
            )
        )
    cat = catalog(s)
    first_commit = None
    while True:
        time.sleep(0.5)
        if not cat.table_exists(table):
            continue
        done = sum(committed_offsets(cat.load_table(table), topic).values())
        if done and first_commit is None:
            first_commit = time.monotonic()
        if done >= total:
            break
    elapsed = time.monotonic() - t0
    for p in procs:
        p.terminate()
        p.wait(60)
    text = "".join(log.read_text() for log in logs)
    t = cat.load_table(table)
    rows = t.scan(selected_fields=("event_id",)).to_arrow().num_rows
    files = len(t.inspect.files())
    cat.purge_table(table)
    return {
        "writers": writers,
        "events": total,
        "rows_in_table": rows,
        "seconds_total": round(elapsed, 1),
        "seconds_after_first_commit": round(time.monotonic() - first_commit, 1)
        if first_commit
        else None,
        "events_per_second": round(total / elapsed),
        "commits": text.count("committed "),
        "fenced": text.count("fenced, re-seeking"),
        "data_files": files,
        "batch_rows": batch_rows,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--recording", default=str(ROOT / ".data" / "recording.jsonl"))
    ap.add_argument("--repeat", type=int, default=20)
    ap.add_argument("--writers", type=int, nargs="+", default=[1, 3])
    ap.add_argument("--batch-rows", type=int, default=50_000)
    ap.add_argument("--batch-seconds", type=float, default=10)
    ap.add_argument(
        "--synthetic",
        type=int,
        default=0,
        help="replay N synthetic events (tests/synthetic.py) instead of the recording",
    )
    ap.add_argument(
        "--min-events-per-second",
        type=float,
        default=0,
        help="exit non-zero if any run is slower (CI regression check)",
    )
    ap.add_argument("--out", default=str(ROOT / "docs" / "benchmarks" / "writer.jsonl"))
    args = ap.parse_args()
    if args.synthetic:
        from tests.synthetic import stream

        path = ROOT / ".scratch" / "synthetic.jsonl"
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(b"\n".join(stream(args.synthetic)) + b"\n")
        args.recording = str(path)

    s = get_settings()
    topic = f"bench.{uuid.uuid4().hex[:6]}"
    admin = AdminClient({"bootstrap.servers": s.kafka_bootstrap})
    admin.create_topics([NewTopic(topic, PARTITIONS, 1)])[topic].result()
    t0 = time.monotonic()
    subprocess.run(
        [
            sys.executable,
            "-m",
            "firehose.cli",
            "loadgen",
            "--file",
            args.recording,
            "--topic",
            topic,
            "--repeat",
            str(args.repeat),
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    produce_s = time.monotonic() - t0
    total = high_watermarks(s, topic)
    with open(args.recording, "rb") as f:
        recorded = sum(1 for _ in f)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    slow = []
    try:
        for w in args.writers:
            result = run_once(s, topic, total, w, args.batch_rows, args.batch_seconds)
            result |= {
                "recorded_events": recorded,
                "repeat": args.repeat,
                "produce_seconds": round(produce_s, 1),
                "host": f"{platform.machine()} {os.cpu_count()} cpus",
                "date": time.strftime("%Y-%m-%d"),
                "source": "synthetic" if args.synthetic else "recording",
            }
            print(json.dumps(result))
            with out.open("a") as f:
                f.write(json.dumps(result) + "\n")
            if result["rows_in_table"] != total:
                slow.append(f"{w} writers: {result['rows_in_table']} rows for {total} events")
            if result["events_per_second"] < args.min_events_per_second:
                slow.append(
                    f"{w} writers: {result['events_per_second']} events/s "
                    f"< {args.min_events_per_second:g}"
                )
    finally:
        admin.delete_topics([topic])
    if slow:
        sys.exit("writer regression: " + "; ".join(slow))


if __name__ == "__main__":
    main()
