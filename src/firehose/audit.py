"""Access audit: Trino's completed-query events -> governance.query_log.

Trino publishes one event per finished query to Kafka (infra/trino/etc/
event-listener.properties). This consumer keeps who ran it, from which client,
and which tables and columns it read, so "who read silver.posts last week" is
a query. Query text is not kept, only its SHA-256: the text can contain the
identifiers a query filtered on, and the audit log outlives the 24 h erasure
target. (Trino's anonymization option does not strip literals from the text.)

Offsets are committed in the table's properties in the same commit as the rows,
as in the bronze writer, so each event lands exactly once. One replica.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from datetime import datetime

import pyarrow as pa
from confluent_kafka import Consumer, TopicPartition

from firehose import metrics as m
from firehose.config import Settings
from firehose.lake import catalog, committed_offsets, offsets_property
from firehose.writer import OffsetIntegrityError, check_stored_offset

log = logging.getLogger(__name__)

AUDIT_TOPIC = "trino.query-completed"
QUERY_LOG_TABLE = "governance.query_log"
# Kept for 400 days (a year plus a quarter for annual reviews); pruned by
# firehose.maintenance. Holds user names and table names, no data values.
AUDIT_RETENTION_DAYS = 400

QUERY_LOG_SCHEMA = pa.schema(
    [
        pa.field("query_id", pa.string(), nullable=False),
        pa.field("created_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ended_at", pa.timestamp("us", tz="UTC")),
        pa.field("user", pa.string()),
        pa.field("principal", pa.string()),
        pa.field("source", pa.string()),
        pa.field("user_agent", pa.string()),
        pa.field("resource_group", pa.string()),
        pa.field("query_type", pa.string()),
        pa.field("state", pa.string()),
        pa.field("error_code", pa.string()),
        # "lake.silver.posts" and "lake.silver.posts.did"
        pa.field("tables", pa.list_(pa.string())),
        pa.field("columns", pa.list_(pa.string())),
        pa.field("query_sha256", pa.string()),
        pa.field("output_rows", pa.int64()),
        pa.field("physical_input_bytes", pa.int64()),
    ]
)


def _ts(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def parse_event(event: dict) -> dict:
    """One Trino QueryCompletedEvent (as the Kafka listener publishes it) -> one row."""
    e = event.get("eventPayload", event)
    meta, ctx = e.get("metadata", {}), e.get("context", {})
    stats, io = e.get("statistics", {}), e.get("ioMetadata", {})
    tables, columns = [], []
    for i in io.get("inputs", []):
        name = f"{i['catalogName']}.{i['schema']}.{i['table']}"
        tables.append(name)
        columns += [f"{name}.{c['name']}" for c in i.get("columns", [])]
    failure = e.get("failureInfo") or {}
    query = meta.get("query") or ""
    return {
        "query_id": meta["queryId"],
        "created_at": _ts(e.get("createTime")),
        "ended_at": _ts(e.get("endTime")),
        "user": ctx.get("user"),
        "principal": ctx.get("principal"),
        "source": ctx.get("source"),
        "user_agent": ctx.get("userAgent"),
        "resource_group": ".".join(ctx.get("resourceGroupId") or []) or None,
        "query_type": ctx.get("queryType"),
        "state": meta.get("queryState"),
        "error_code": (failure.get("errorCode") or {}).get("name"),
        "tables": sorted(set(tables)),
        "columns": sorted(set(columns)),
        "query_sha256": hashlib.sha256(query.encode()).hexdigest(),
        "output_rows": stats.get("outputRows"),
        "physical_input_bytes": stats.get("physicalInputBytes"),
    }


def run(s: Settings, *, batch_seconds: float = 10.0, max_rows: int = 5000) -> None:
    table = catalog(s).load_table(QUERY_LOG_TABLE)
    consumer = Consumer(
        {
            "bootstrap.servers": s.kafka_bootstrap,
            "group.id": "firehose-audit",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    partitions = consumer.list_topics(AUDIT_TOPIC, timeout=10).topics[AUDIT_TOPIC].partitions
    stored = committed_offsets(table, AUDIT_TOPIC)
    assign = []
    for p in partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition(AUDIT_TOPIC, p), timeout=10)
        nxt = stored.get(p, low)
        if p in stored and (err := check_stored_offset(AUDIT_TOPIC, p, nxt, low, high)):
            raise err
        assign.append(TopicPartition(AUDIT_TOPIC, p, nxt))
    consumer.assign(assign)
    offsets = {tp.partition: tp.offset for tp in assign}
    log.info("audit consuming %s from %s", AUDIT_TOPIC, offsets)
    try:
        while True:
            rows, t0 = [], time.monotonic()
            while len(rows) < max_rows and time.monotonic() - t0 < batch_seconds:
                msg = consumer.poll(1.0)
                if msg is None or msg.error():
                    continue
                if msg.offset() != offsets[msg.partition()]:
                    raise OffsetIntegrityError(
                        f"{AUDIT_TOPIC}[{msg.partition()}]: expected offset "
                        f"{offsets[msg.partition()]}, got {msg.offset()}"
                    )
                offsets[msg.partition()] = msg.offset() + 1
                try:
                    rows.append(parse_event(json.loads(msg.value())))
                except (KeyError, ValueError, TypeError):
                    log.exception("unparseable audit event at offset %s", msg.offset())
            if not rows:
                continue
            with table.transaction() as tx:
                tx.append(pa.Table.from_pylist(rows, schema=QUERY_LOG_SCHEMA))
                tx.set_properties(offsets_property(AUDIT_TOPIC, offsets))
            m.AUDIT_ROWS.inc(len(rows))
            m.AUDIT_LAST_COMMIT.set_to_current_time()
            log.info("audit committed %d queries", len(rows))
    finally:
        consumer.close()
