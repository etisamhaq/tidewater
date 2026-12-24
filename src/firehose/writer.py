"""Kafka -> Iceberg bronze writer with exactly-once results.

How exactly-once works here (details in docs/adr/0002-exactly-once-bronze.md):

1. Kafka offsets are *not* the source of truth. The table is. Every commit
   appends the batch's data files and sets the table property
   `firehose.offsets.<topic>` to the next offset per partition, in a single
   Iceberg transaction. Either both become visible or neither does.
2. On partition assignment the writer seeks to the offsets stored in the table,
   so a crash at any point simply re-reads the uncommitted tail.
3. Fencing: before committing, the writer checks that the table still holds the
   offsets it expects (the ones it started the batch from). If another writer
   committed in between (a zombie after a rebalance, or a duplicate deployment),
   the batch is dropped and the writer re-seeks. That rules out double appends.

Consumer-group offsets are still committed afterwards, but only so lag shows up
in standard Kafka tooling; correctness never depends on them.
"""

from __future__ import annotations

import logging
import signal
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime

import pyarrow as pa
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, Producer, TopicPartition
from pyiceberg.exceptions import CommitFailedException

from firehose import metrics as m
from firehose.config import Settings
from firehose.contracts import BRONZE_SCHEMA, ContractError, to_bronze_row
from firehose.lake import catalog, committed_offsets, ensure_bronze, offsets_property

log = logging.getLogger(__name__)


class FencedError(RuntimeError):
    """The table moved past where this writer thought it was."""


class OffsetIntegrityError(RuntimeError):
    """Kafka's offsets disagree with the table's: stop, a human decides."""


class OffsetRegressionError(OffsetIntegrityError):
    """Kafka no longer has the offsets the table says were committed.

    The topic was deleted and recreated, truncated, or lost data in an unclean
    leader election. Continuing would silently re-key the table onto a
    different history, so the writer stops and a human decides
    (docs/runbooks/writer.md#offset-regression).
    """


class OffsetGapError(OffsetIntegrityError):
    """Events between the table's offset and the next one Kafka still has are gone.

    Usually the writer was down longer than the topic's retention (23 h), so
    Kafka expired events before they reached bronze. Left alone, the consumer's
    `auto.offset.reset` would jump over them and the gap would be committed as
    if nothing happened. The writer stops instead
    (docs/runbooks/writer.md#offset-gap).
    """


@dataclass
class Batch:
    rows: list[dict] = field(default_factory=list)
    next_offsets: dict[int, int] = field(default_factory=dict)  # partition -> next offset
    dlq: list[tuple[bytes, str, int, int]] = field(default_factory=list)
    started: float = field(default_factory=time.monotonic)

    def empty(self) -> bool:
        return not self.next_offsets


class LakeWriter:
    def __init__(self, s: Settings, *, topic: str | None = None, table: str | None = None):
        self.s = s
        self.topic = topic or s.raw_topic
        self.table_name = table or s.bronze_table
        self.cat = catalog(s)
        self.table = ensure_bronze(self.cat, _with_table(s, self.table_name))
        # partition -> offset the table holds for it; None means "nothing yet".
        self.expected: dict[int, int | None] = {}
        self.batch = Batch()
        self._stop = False
        self._fatal: Exception | None = None
        self._lag_checked = 0.0
        # Static membership: a writer restarted under the same id within the
        # session timeout gets its partitions back without a group rebalance.
        static = {"group.instance.id": s.writer_instance_id} if s.writer_instance_id else {}
        self.consumer = Consumer(
            {
                **s.kafka_client,
                **static,
                "group.id": s.writer_group,
                "enable.auto.commit": False,
                # Only used for partitions the table has never seen. A stored
                # offset that Kafka no longer has is a hard error, not a reset.
                "auto.offset.reset": "earliest",
                "max.poll.interval.ms": 600_000,
                # A crashed writer holds its partitions until the session
                # expires; keep that short so a restart resumes quickly.
                "session.timeout.ms": 10_000,
                "heartbeat.interval.ms": 2_000,
                "fetch.max.bytes": 64 * 1024 * 1024,
            }
        )
        self.dlq = Producer({**s.kafka_client, "enable.idempotence": True, "acks": "all"})

    # -- rebalancing -------------------------------------------------------
    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        self.table = self.cat.load_table(self.table_name)
        stored = committed_offsets(self.table, self.topic)
        for tp in partitions:
            if tp.partition in stored:
                low, high = consumer.get_watermark_offsets(tp, timeout=10)
                error = check_stored_offset(
                    self.topic, tp.partition, stored[tp.partition], low, high
                )
                if error is not None:
                    self._fatal = error
                    return
        for tp in partitions:
            self.expected[tp.partition] = stored.get(tp.partition)
            tp.offset = stored.get(tp.partition, OFFSET_BEGINNING)
        log.info("assigned %s from table offsets %s", [tp.partition for tp in partitions], stored)
        consumer.assign(partitions)

    def _on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        # Uncommitted rows belong to whoever gets the partitions next; they
        # will re-read them from the table offsets. Dropping is correct.
        self.batch = Batch()
        for tp in partitions:
            self.expected.pop(tp.partition, None)
        log.info("revoked %s", [tp.partition for tp in partitions])

    # -- main loop ---------------------------------------------------------
    def run(self, *, max_seconds: float | None = None) -> None:
        signal.signal(signal.SIGTERM, lambda *_: self.stop())
        self.consumer.subscribe([self.topic], on_assign=self._on_assign, on_revoke=self._on_revoke)
        deadline = time.monotonic() + max_seconds if max_seconds else None
        try:
            while not self._stop and (deadline is None or time.monotonic() < deadline):
                msgs = self.consumer.consume(num_messages=5000, timeout=1.0)
                if self._fatal:
                    raise self._fatal
                for msg in msgs:
                    if msg.error():
                        raise KafkaException(msg.error())
                    self._check_continuity(msg.partition(), msg.offset())
                    self._add(msg.value(), msg.partition(), msg.offset())
                if self._due():
                    self.flush()
                self._report_lag()
            self.flush()
        except OffsetIntegrityError:
            self.batch = Batch()  # never commit across a regression or a gap
            raise
        finally:
            self.consumer.close()
            self.dlq.flush(10)

    def stop(self) -> None:
        self._stop = True

    def _check_continuity(self, partition: int, offset: int) -> None:
        """Each message must be exactly the next offset after the last one seen.

        The raw topic is written by an idempotent (not transactional) producer,
        so its offsets have no holes: any jump means events were lost.
        """
        nxt = self.batch.next_offsets.get(partition, self.expected.get(partition))
        if nxt is None:
            return  # partition the table has never committed: start wherever Kafka starts
        if offset < nxt:
            m.OFFSET_REGRESSIONS.inc()
            raise OffsetRegressionError(
                f"{self.topic}[{partition}]: got offset {offset}, expected {nxt}"
            )
        if offset > nxt:
            m.OFFSET_GAPS.inc()
            raise OffsetGapError(
                f"{self.topic}[{partition}]: got offset {offset}, expected {nxt}: "
                f"{offset - nxt} events are missing"
            )

    def _add(self, value: bytes, partition: int, offset: int) -> None:
        now = datetime.now(UTC)
        try:
            self.batch.rows.append(
                to_bronze_row(value, partition=partition, offset=offset, ingested_at=now)
            )
        except (ContractError, ValueError) as e:
            self.batch.dlq.append((value, str(e)[:500], partition, offset))
        self.batch.next_offsets[partition] = offset + 1

    def _due(self) -> bool:
        b = self.batch
        return not b.empty() and (
            len(b.rows) >= self.s.batch_max_rows
            or time.monotonic() - b.started >= self.s.batch_max_seconds
        )

    # -- commit ------------------------------------------------------------
    def flush(self) -> None:
        batch, self.batch = self.batch, Batch()
        if batch.empty():
            return
        # DLQ first: at-least-once for rejects (a crash after this point may
        # re-send a reject, never lose one). Bronze stays exactly-once.
        for value, reason, p, o in batch.dlq:
            self.dlq.produce(
                self.s.dlq_topic,
                value,
                headers={"error": reason, "source": f"{self.topic}/{p}/{o}"},
            )
            m.DLQ_EVENTS.inc()
        if batch.dlq:
            self.dlq.flush(30)

        data = pa.Table.from_pylist(batch.rows, schema=BRONZE_SCHEMA)
        t0 = time.monotonic()
        try:
            self._commit(data, batch.next_offsets)
        except FencedError as e:
            m.FENCED.inc()
            log.warning("fenced, re-seeking: %s", e)
            self._reseek()
            return
        m.COMMIT_SECONDS.observe(time.monotonic() - t0)
        m.ROWS_WRITTEN.inc(len(batch.rows))
        m.LAST_COMMIT.set_to_current_time()
        self.consumer.commit(
            offsets=[TopicPartition(self.topic, p, o) for p, o in batch.next_offsets.items()],
            asynchronous=True,
        )
        log.info(
            "committed %d rows (%d rejected) in %.2fs",
            len(batch.rows),
            len(batch.dlq),
            time.monotonic() - t0,
        )

    def _commit(self, data: pa.Table, next_offsets: dict[int, int], attempts: int = 8) -> None:
        for attempt in range(attempts):
            table = self.cat.load_table(self.table_name)
            stored = committed_offsets(table, self.topic)
            for p in next_offsets:
                if stored.get(p) != self.expected.get(p):
                    raise FencedError(
                        f"partition {p}: table at {stored.get(p)}, expected {self.expected.get(p)}"
                    )
            merged = {**stored, **next_offsets}
            try:
                with table.transaction() as tx:
                    if data.num_rows:
                        tx.append(data)
                    tx.set_properties(offsets_property(self.topic, merged))
            except CommitFailedException:
                # Someone else (usually a Trino maintenance or erasure job)
                # committed first. Reload and retry: the fencing check above
                # runs again against the new state.
                m.COMMIT_RETRIES.inc()
                time.sleep(min(0.2 * 2**attempt, 5))
                continue
            self.expected.update(next_offsets)
            self.table = table
            return
        raise RuntimeError(f"could not commit after {attempts} attempts")

    def _reseek(self) -> None:
        self.table = self.cat.load_table(self.table_name)
        stored = committed_offsets(self.table, self.topic)
        for tp in self.consumer.assignment():
            self.expected[tp.partition] = stored.get(tp.partition)
            self.consumer.seek(
                TopicPartition(self.topic, tp.partition, stored.get(tp.partition, OFFSET_BEGINNING))
            )

    def _report_lag(self) -> None:
        if time.monotonic() - self._lag_checked < 10:
            return
        self._lag_checked = time.monotonic()
        for tp in self.consumer.assignment():
            try:
                _, high = self.consumer.get_watermark_offsets(tp, timeout=2)
            except KafkaException:
                continue
            done = self.expected.get(tp.partition) or 0
            m.CONSUMER_LAG.labels(partition=str(tp.partition)).set(max(high - done, 0))


def check_stored_offset(
    topic: str, partition: int, stored: int, low: int, high: int
) -> OffsetIntegrityError | None:
    """Compare the table's next offset with what Kafka still holds [low, high)."""
    if stored > high:
        m.OFFSET_REGRESSIONS.inc()
        return OffsetRegressionError(
            f"{topic}[{partition}]: table committed up to {stored} but the topic ends at {high}"
        )
    if stored < low:
        m.OFFSET_GAPS.inc()
        return OffsetGapError(
            f"{topic}[{partition}]: table needs offset {stored} but Kafka starts at {low}: "
            f"{low - stored} events expired before reaching bronze"
        )
    return None


def _with_table(s: Settings, table: str) -> Settings:
    from dataclasses import replace

    return replace(s, bronze_table=table)
