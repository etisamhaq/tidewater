"""Jetstream WebSocket -> Kafka.

Delivery guarantee: at-least-once into Kafka, with duplicates removed
downstream by `event_id` (silver). The ingest service never needs local state:

* While running, reconnects resume from the exact last sequence received
  (`cursor + 1`). Messages still in the producer queue are not lost on a
  reconnect, because the producer outlives the socket.
* After a crash, queued-but-undelivered messages are gone, and Kafka partitions
  flush independently, so "the newest event in Kafka" does not mean everything
  before it arrived. The service therefore restarts from the newest event time
  found in Kafka *minus a rewind window* (Jetstream accepts a microsecond
  timestamp cursor). The window is far longer than the producer's maximum
  delivery time, so nothing is skipped; the overlap shows up as duplicates.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import signal
import time

import websockets
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from websockets.exceptions import ConnectionClosed, InvalidStatus

from firehose import metrics as m
from firehose.config import Settings

log = logging.getLogger(__name__)

REWIND_US = 60 * 1_000_000  # crash-restart overlap; must exceed delivery.timeout.ms


def resume_time_us(s: Settings) -> int | None:
    """Newest Jetstream `time_us` stored in the raw topic, or None if empty."""
    c = Consumer(
        {
            "bootstrap.servers": s.kafka_bootstrap,
            "group.id": "ingest-resume",
            "enable.auto.commit": False,
        }
    )
    try:
        md = c.list_topics(s.raw_topic, timeout=10).topics[s.raw_topic]
        if md.error:
            raise RuntimeError(f"topic {s.raw_topic}: {md.error}")
        newest = None
        for p in md.partitions:
            low, high = c.get_watermark_offsets(TopicPartition(s.raw_topic, p), timeout=10)
            if high <= low:
                continue
            c.assign([TopicPartition(s.raw_topic, p, high - 1)])
            msg = c.poll(10)
            if msg is None or msg.error():
                continue
            t = json.loads(msg.value()).get("time_us")
            if isinstance(t, int):
                newest = t if newest is None else max(newest, t)
        return newest
    finally:
        c.close()


def build_url(base: str, *, seq: int | None, time_us: int | None) -> str:
    if seq is not None:
        return f"{base}?cursor={seq + 1}"
    if time_us is not None:
        return f"{base}?cursor={time_us - REWIND_US}"
    return base


class Ingest:
    def __init__(self, s: Settings):
        self.s = s
        self.stop_event = asyncio.Event()
        self.last_seq: int | None = None
        self.producer = Producer(
            {
                "bootstrap.servers": s.kafka_bootstrap,
                "enable.idempotence": True,  # no broker-side duplicates on retry
                "acks": "all",
                "linger.ms": 50,
                "compression.type": "zstd",
                "delivery.timeout.ms": 30_000,
                "queue.buffering.max.messages": 200_000,
            }
        )

    def _on_delivery(self, err: KafkaError | None, _msg) -> None:
        if err is not None:
            m.PRODUCE_ERRORS.inc()
            log.error("delivery failed: %s", err)

    async def _produce(self, key: bytes, value: bytes) -> None:
        while True:
            try:
                self.producer.produce(
                    self.s.raw_topic, value, key=key, on_delivery=self._on_delivery
                )
                self.producer.poll(0)
                return
            except BufferError:
                # Kafka is slow or down. Stop reading the socket: TCP pushes
                # back on Jetstream, and if it drops us we resume by cursor.
                t0 = time.monotonic()
                self.producer.poll(0.1)
                await asyncio.sleep(0.05)
                m.BACKPRESSURE.inc(time.monotonic() - t0)

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self.stop_event.set)
        start_time_us = await asyncio.to_thread(resume_time_us, self.s)
        log.info("resume time_us=%s", start_time_us)
        backoff = 1.0
        while not self.stop_event.is_set():
            url = build_url(self.s.jetstream_url, seq=self.last_seq, time_us=start_time_us)
            try:
                async with websockets.connect(
                    url, max_size=4 * 1024 * 1024, open_timeout=15, ping_interval=20
                ) as ws:
                    log.info("connected %s", url)
                    m.CONNECTED.set(1)
                    backoff = 1.0
                    await self._pump(ws)
            except (ConnectionClosed, InvalidStatus, OSError, TimeoutError) as e:
                m.RECONNECTS.labels(reason=type(e).__name__).inc()
                log.warning("socket error %r, retrying in %.0fs", e, backoff)
            finally:
                m.CONNECTED.set(0)
            if not self.stop_event.is_set():
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.stop_event.wait(), timeout=backoff)
                backoff = min(backoff * 2, 60)
        remaining = self.producer.flush(30)
        log.info("stopped, %d messages left unflushed", remaining)

    async def _pump(self, ws) -> None:
        stop = asyncio.ensure_future(self.stop_event.wait())
        try:
            while True:
                recv = asyncio.ensure_future(ws.recv())
                done, _ = await asyncio.wait({recv, stop}, return_when=asyncio.FIRST_COMPLETED)
                if stop in done:
                    recv.cancel()
                    return
                raw = recv.result()
                value = raw.encode() if isinstance(raw, str) else raw
                try:
                    head = json.loads(value)
                    did, kind = head["did"], head.get("kind", "unknown")
                except (ValueError, KeyError, TypeError):
                    # Still forward it: the writer's contract check sends it to
                    # the DLQ with a reason, which is where it gets looked at.
                    did, kind, head = "", "malformed", {}
                await self._produce(did.encode(), value)
                m.EVENTS_IN.labels(kind=kind).inc()
                m.BYTES_IN.inc(len(value))
                if isinstance(head.get("cursor"), int):
                    self.last_seq = head["cursor"]
                if isinstance(head.get("time_us"), int):
                    m.SOURCE_LAG.set(max(time.time() - head["time_us"] / 1e6, 0))
        finally:
            stop.cancel()
