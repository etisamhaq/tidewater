"""What do small files cost, and what does compaction buy back?

Writes the recording into a fresh table with tiny batches (the shape you get
with a low WRITER_BATCH_SECONDS), times three representative queries, runs the
same OPTIMIZE the maintenance job runs, and times them again. Each query is run
5 times; the median is reported. Appends to docs/benchmarks/compaction.jsonl.

    uv run python scripts/bench_compaction.py --repeat 4 --batch-rows 2000
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
import uuid
from pathlib import Path

from confluent_kafka.admin import AdminClient, NewTopic

from firehose.config import get_settings
from firehose.erasure import connect, execute
from firehose.lake import catalog, committed_offsets
from firehose.maintenance import file_stats

ROOT = Path(__file__).resolve().parents[1]

QUERIES = {
    "count_by_collection": "SELECT collection, count(*) FROM {t} GROUP BY 1",
    "one_account_history": "SELECT * FROM {t} WHERE did = (SELECT min(did) FROM {t})",
    "hourly_distinct_actors": (
        "SELECT date_trunc('hour', event_ts), approx_distinct(did) FROM {t} GROUP BY 1"
    ),
}


def timed(conn, sql: str, runs: int = 5) -> float:
    samples = []
    for _ in range(runs):
        t0 = time.perf_counter()
        execute(conn, sql)
        samples.append(time.perf_counter() - t0)
    return round(statistics.median(samples), 3)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeat", type=int, default=4)
    ap.add_argument("--batch-rows", type=int, default=2000)
    args = ap.parse_args()
    s = get_settings()
    run = uuid.uuid4().hex[:6]
    topic, table = f"bench.c{run}", f"bench.compaction_{run}"
    admin = AdminClient({"bootstrap.servers": s.kafka_bootstrap})
    admin.create_topics([NewTopic(topic, 6, 1)])[topic].result()
    subprocess.run(
        [
            sys.executable,
            "-m",
            "firehose.cli",
            "loadgen",
            "--topic",
            topic,
            "--repeat",
            str(args.repeat),
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    env = os.environ | {
        "WRITER_GROUP": f"c-{run}",
        "WRITER_BATCH_ROWS": str(args.batch_rows),
        "WRITER_BATCH_SECONDS": "1",
        "METRICS_PORT": "31999",
    }
    w = subprocess.Popen(
        [sys.executable, "-m", "firehose.cli", "write", "--topic", topic, "--table", table],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    cat = catalog(s)
    total = None
    try:
        while True:
            time.sleep(1)
            if not cat.table_exists(table):
                continue
            done = sum(committed_offsets(cat.load_table(table), topic).values())
            if total is None:
                from scripts.bench_writer import high_watermarks

                total = high_watermarks(s, topic)
            if done >= total:
                break
    finally:
        w.terminate()
        w.wait(60)
        admin.delete_topics([topic])

    conn = connect(s)
    fq = f"lake.{table}"
    result = {"rows": total, "date": time.strftime("%Y-%m-%d")}
    before = file_stats(conn, fq)
    result["before"] = {"data_files": before[0], "avg_file_mb": round(before[2], 3)}
    result["before"] |= {k: timed(conn, q.format(t=fq)) for k, q in QUERIES.items()}
    t0 = time.perf_counter()
    execute(conn, f"ALTER TABLE {fq} EXECUTE optimize(file_size_threshold => '96MB')")
    result["optimize_seconds"] = round(time.perf_counter() - t0, 1)
    after = file_stats(conn, fq)
    result["after"] = {"data_files": after[0], "avg_file_mb": round(after[2], 3)}
    result["after"] |= {k: timed(conn, q.format(t=fq)) for k, q in QUERIES.items()}
    result["speedup"] = {k: round(result["before"][k] / result["after"][k], 1) for k in QUERIES}
    cat.purge_table(table)
    print(json.dumps(result))
    out = ROOT / "docs" / "benchmarks" / "compaction.jsonl"
    with out.open("a") as f:
        f.write(json.dumps(result) + "\n")


if __name__ == "__main__":
    main()
