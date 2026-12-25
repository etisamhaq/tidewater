"""`firehose <command>` entry point."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
import time

from firehose.config import get_settings


class _JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out)


def _setup_logging() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(_JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    logging.getLogger("pyiceberg").setLevel(logging.WARNING)


# Raw events contain personal data, and Kafka is a storage layer too: retention
# must fit inside the 24 h physical-erasure target. Segments roll hourly so
# expired data is actually deleted (retention only removes whole segments).
RAW_TOPIC_CONFIG = {
    "retention.ms": str(23 * 3600 * 1000),
    "segment.ms": str(3600 * 1000),
    "compression.type": "producer",
}


TRENDING_TOPIC = "trending.posts"


def cmd_init(args) -> None:
    """Create the bucket, Kafka topics and bronze table. Safe to re-run."""
    from confluent_kafka.admin import AdminClient, NewTopic

    from firehose.audit import AUDIT_TOPIC
    from firehose.lake import (
        catalog,
        ensure_bronze,
        ensure_bucket,
        ensure_governance,
        ensure_trending,
    )

    s = get_settings()
    ensure_bucket(s)
    admin = AdminClient(s.kafka_client)
    existing = set(admin.list_topics(timeout=10).topics)
    wanted = [
        NewTopic(
            s.raw_topic,
            num_partitions=args.partitions,
            replication_factor=args.rf,
            config=RAW_TOPIC_CONFIG,
        ),
        # Flink output: post URIs embed the author's DID, so the same 23 h
        # retention as the raw topic (physical-erasure target, ADR 0005).
        NewTopic(
            TRENDING_TOPIC, num_partitions=1, replication_factor=args.rf, config=RAW_TOPIC_CONFIG
        ),
        # Rejected events are raw events too, with the same personal data and
        # the same 23 h limit. Replay from the DLQ must happen within a day.
        NewTopic(
            s.dlq_topic, num_partitions=1, replication_factor=args.rf, config=RAW_TOPIC_CONFIG
        ),
        # Trino's completed-query events (access audit). They carry query text,
        # which can contain identifiers, so 23 h like the rest; the durable
        # record is governance.query_log, which keeps no query text.
        NewTopic(
            AUDIT_TOPIC, num_partitions=1, replication_factor=args.rf, config=RAW_TOPIC_CONFIG
        ),
    ]
    new = [t for t in wanted if t.topic not in existing]
    # Enforce retention on topics that already exist too (older deployments
    # created the DLQ with 14 days).
    from confluent_kafka.admin import AlterConfigOpType, ConfigEntry, ConfigResource

    alter = [
        ConfigResource(
            ConfigResource.Type.TOPIC,
            t.topic,
            incremental_configs=[
                ConfigEntry(k, v, incremental_operation=AlterConfigOpType.SET)
                for k, v in RAW_TOPIC_CONFIG.items()
            ],
        )
        for t in wanted
        if t.topic in existing
    ]
    for fut in (admin.incremental_alter_configs(alter) if alter else {}).values():
        fut.result()
    for topic, fut in admin.create_topics(new).items() if new else []:
        fut.result()
        logging.info("created topic %s", topic)
    cat = catalog(s)
    ensure_bronze(cat, s)
    ensure_governance(cat)
    ensure_trending(cat)
    logging.info("init complete")


def cmd_ingest(args) -> None:
    from firehose import metrics
    from firehose.ingest import Ingest

    s = get_settings()
    metrics.serve(s.metrics_port)
    asyncio.run(Ingest(s).run())


def cmd_write(args) -> None:
    from firehose import metrics
    from firehose.writer import LakeWriter

    s = get_settings()
    metrics.serve(s.metrics_port)
    LakeWriter(s, topic=args.topic, table=args.table).run(max_seconds=args.max_seconds)


def cmd_trending(args) -> None:
    """Print the latest complete window from the Flink job's output topic.

    Reads with isolation.level=read_committed: the Flink sink is transactional,
    so rows from an uncommitted (possibly aborted) checkpoint are never shown.
    """
    from confluent_kafka import Consumer, TopicPartition

    s = get_settings()
    c = Consumer(
        {
            **s.kafka_client,
            "group.id": "trending-cli",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
        }
    )
    tp = TopicPartition(TRENDING_TOPIC, 0)
    low, high = c.get_watermark_offsets(tp, timeout=10)
    c.assign([TopicPartition(TRENDING_TOPIC, 0, max(low, high - 200))])
    rows = []
    while True:
        msg = c.poll(3)
        if msg is None:
            break
        if not msg.error():
            rows.append(json.loads(msg.value()))
    c.close()
    if not rows:
        raise SystemExit("no committed windows yet (the first one closes ~6 min after start)")
    latest = max(r["window_end"] for r in rows)
    window = sorted((r for r in rows if r["window_end"] == latest), key=lambda r: r["rank"])
    print(f"window {window[0]['window_start']} .. {latest} (UTC)")
    for r in window:
        counts = f"({r['likes']} likes, {r['reposts']} reposts)"
        print(f"{r['rank']:>2}. {r['score']:>5} {counts}  {r['post_uri']}")


def cmd_reset_offsets(args) -> None:
    """Operator action after an offset regression: point the table at the topic start.

    Events between the old committed offsets and the new topic are not in
    Kafka any more; if they matter, backfill them from Jetstream replay.
    """
    from confluent_kafka import Consumer, TopicPartition

    from firehose.lake import catalog, committed_offsets, offsets_property

    s = get_settings()
    table = catalog(s).load_table(s.bronze_table)
    old = committed_offsets(table, s.raw_topic)
    c = Consumer({**s.kafka_client, "group.id": "reset-offsets"})
    parts = c.list_topics(s.raw_topic, timeout=10).topics[s.raw_topic].partitions
    new = {p: c.get_watermark_offsets(TopicPartition(s.raw_topic, p), timeout=10)[0] for p in parts}
    c.close()
    logging.warning("offsets for %s: %s -> %s", s.raw_topic, old, new)
    if not args.yes:
        raise SystemExit("dry run; pass --yes to apply")
    with table.transaction() as tx:
        tx.set_properties(offsets_property(s.raw_topic, new))
    logging.warning("offsets reset by operator")


def cmd_lake_metrics(args) -> None:
    from firehose import metrics
    from firehose.lakemetrics import loop

    s = get_settings()
    metrics.serve(s.metrics_port)
    loop(s, interval=args.interval)


def cmd_audit(args) -> None:
    from firehose import audit, metrics

    s = get_settings()
    metrics.serve(s.metrics_port)
    audit.run(s, batch_seconds=args.batch_seconds)


def cmd_dr(args) -> None:
    """Disaster recovery (docs/runbooks/disaster-recovery.md)."""
    import json as _json
    from datetime import UTC, datetime, timedelta

    from firehose import dr

    s = get_settings()
    if args.action == "restore":
        as_of = datetime.fromisoformat(args.as_of)
        as_of = as_of if as_of.tzinfo else as_of.replace(tzinfo=UTC)
        result = dr.restore_table(s, args.table, as_of, location=args.location)
    elif args.action == "register":
        result = dr.register_all(s, args.namespace)
    elif args.action == "purge":
        result = dr.purge_noncurrent(s, timedelta(hours=args.older_than_hours))
    else:
        result = {"versioning": dr.versioning_status(s), "window": str(dr.RESTORE_WINDOW)}
    print(_json.dumps(result, default=str, indent=2))


def cmd_record(args) -> None:
    """Save live Jetstream messages to a local JSONL file (for load tests).

    The output contains real users' posts: it is written under .data/ (git
    ignored) and must never be committed or published.
    """
    import websockets

    s = get_settings()

    async def go() -> int:
        n, end = 0, time.monotonic() + args.seconds
        with open(args.out, "w") as f:
            async with websockets.connect(s.jetstream_url, max_size=None) as ws:
                while time.monotonic() < end:
                    f.write(await ws.recv())
                    f.write("\n")
                    n += 1
        return n

    n = asyncio.run(go())
    logging.info("recorded %d events to %s", n, args.out)


def cmd_loadgen(args) -> None:
    """Replay a recording into a Kafka topic as fast as possible, N times over."""
    from confluent_kafka import Producer

    s = get_settings()
    p = Producer(
        {
            **s.kafka_client,
            "linger.ms": 50,
            "compression.type": "zstd",
            "enable.idempotence": True,
            "queue.buffering.max.messages": 500_000,
        }
    )
    with open(args.file, "rb") as f:
        lines = f.read().splitlines()
    t0, n = time.monotonic(), 0
    for rep in range(args.repeat):
        for line in lines:
            # Make each copy a distinct event (different rev) so dedupe in
            # silver does not collapse the load into one copy.
            ev = json.loads(line)
            if rep and ev.get("kind") == "commit":
                ev["commit"]["rev"] = f"{ev['commit']['rev']}-x{rep}"
            while True:
                try:
                    p.produce(args.topic, json.dumps(ev).encode(), key=ev.get("did", "").encode())
                    break
                except BufferError:
                    p.poll(0.1)
            n += 1
            if n % 10_000 == 0:
                p.poll(0)
    p.flush()
    dt = time.monotonic() - t0
    logging.info("produced %d events in %.1fs (%.0f/s) to %s", n, dt, n / dt, args.topic)


def main(argv: list[str] | None = None) -> None:
    _setup_logging()
    ap = argparse.ArgumentParser(prog="firehose")
    sub = ap.add_subparsers(required=True)

    p = sub.add_parser("init", help="create bucket, topics and bronze table")
    p.add_argument("--partitions", type=int, default=6)
    p.add_argument("--rf", type=int, default=1, help="replication factor")
    p.set_defaults(fn=cmd_init)

    p = sub.add_parser("ingest", help="Jetstream -> Kafka")
    p.set_defaults(fn=cmd_ingest)

    p = sub.add_parser("write", help="Kafka -> Iceberg bronze")
    p.add_argument("--topic")
    p.add_argument("--table")
    p.add_argument("--max-seconds", type=float)
    p.set_defaults(fn=cmd_write)

    p = sub.add_parser("trending", help="latest trending window from the Flink job")
    p.set_defaults(fn=cmd_trending)

    p = sub.add_parser("reset-offsets", help="after an offset regression (see runbook)")
    p.add_argument("--yes", action="store_true")
    p.set_defaults(fn=cmd_reset_offsets)

    p = sub.add_parser("lake-metrics", help="export lake health metrics from Trino")
    p.add_argument("--interval", type=float, default=30)
    p.set_defaults(fn=cmd_lake_metrics)

    p = sub.add_parser("audit", help="Trino query events -> governance.query_log")
    p.add_argument("--batch-seconds", type=float, default=10)
    p.set_defaults(fn=cmd_audit)

    p = sub.add_parser("dr", help="disaster recovery: restore, register, purge, status")
    p.add_argument("action", choices=["restore", "register", "purge", "status"])
    p.add_argument("table", nargs="?", help="restore: namespace.table")
    p.add_argument("--as-of", help="restore: ISO time inside the restore window (UTC if no zone)")
    p.add_argument("--location", help="restore: the table's prefix, if it left the catalog")
    p.add_argument(
        "--namespace",
        nargs="+",
        default=["bronze", "silver", "gold", "governance"],
        help="register: namespaces to scan",
    )
    p.add_argument("--older-than-hours", type=float, default=20, help="purge: window")
    p.set_defaults(fn=cmd_dr)

    p = sub.add_parser("record", help="record live events to JSONL")
    p.add_argument("--seconds", type=float, default=300)
    p.add_argument("--out", default=".data/recording.jsonl")
    p.set_defaults(fn=cmd_record)

    p = sub.add_parser("loadgen", help="replay a recording into Kafka")
    p.add_argument("--file", default=".data/recording.jsonl")
    p.add_argument("--topic", default="jetstream.loadtest")
    p.add_argument("--repeat", type=int, default=1)
    p.set_defaults(fn=cmd_loadgen)

    args = ap.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
