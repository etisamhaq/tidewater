"""Data contract for Jetstream events, and the bronze row each event becomes.

The contract is deliberately narrow: it pins down the envelope fields that the
pipeline depends on (identity of the event, ordering, the kind of change) and
keeps the record payload as raw JSON. Upstream adds new record types and fields
all the time (any app on the AT Protocol can publish its own collections), so
a strict payload schema would break on Tuesday. Envelope violations go to the
dead-letter topic; payload changes flow through untouched and are typed later in
silver, where a change is a reviewed dbt edit rather than an outage.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

CONTRACT_VERSION = 1
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class ContractError(ValueError):
    """The event cannot be trusted enough to enter bronze."""


class _Lenient(BaseModel):
    model_config = ConfigDict(extra="allow")


class Commit(_Lenient):
    rev: str = Field(min_length=1)
    operation: Literal["create", "update", "delete"]
    collection: str = Field(min_length=3)
    rkey: str = Field(min_length=1)
    record: dict[str, Any] | None = None
    cid: str | None = None

    @model_validator(mode="after")
    def _record_matches_operation(self) -> Commit:
        if self.operation == "delete" and self.record is not None:
            raise ValueError("delete must not carry a record")
        if self.operation != "delete" and self.record is None:
            raise ValueError(f"{self.operation} must carry a record")
        return self


class Account(_Lenient):
    active: bool
    did: str
    seq: int
    status: str | None = None
    time: str | None = None


class Identity(_Lenient):
    did: str
    seq: int
    handle: str | None = None
    time: str | None = None


class Envelope(_Lenient):
    did: str = Field(pattern=r"^did:[a-z]+:[A-Za-z0-9._:%-]+$")
    time_us: int = Field(gt=1_600_000_000_000_000)  # after Sep 2020: not a seconds/ms value
    cursor: int | None = None
    kind: Literal["commit", "account", "identity"]
    commit: Commit | None = None
    account: Account | None = None
    identity: Identity | None = None

    @model_validator(mode="after")
    def _body_matches_kind(self) -> Envelope:
        if getattr(self, self.kind) is None:
            raise ValueError(f"kind={self.kind} without a {self.kind} body")
        return self


def event_id(env: Envelope) -> str:
    """Deterministic id that is identical whichever Jetstream instance served it.

    The `cursor` is a per-instance sequence, so it cannot be the dedupe key: a
    failover from us-east to us-west would make every replayed event look new.
    A commit is uniquely identified by (repo, rev, collection, rkey); account
    and identity events by the relay sequence number.
    """
    if env.kind == "commit":
        c = env.commit
        assert c is not None
        parts = ("c", env.did, c.rev, c.collection, c.rkey, c.operation)
    else:
        body = env.account if env.kind == "account" else env.identity
        assert body is not None
        parts = (env.kind[0], env.did, str(body.seq))
    return hashlib.blake2b("\x1f".join(parts).encode(), digest_size=16).hexdigest()


BRONZE_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("cursor", pa.int64()),
        pa.field("did", pa.string(), nullable=False),
        pa.field("time_us", pa.int64(), nullable=False),
        pa.field("event_ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("kind", pa.string(), nullable=False),
        pa.field("operation", pa.string()),
        pa.field("collection", pa.string()),
        pa.field("rkey", pa.string()),
        pa.field("rev", pa.string()),
        pa.field("cid", pa.string()),
        pa.field("record_json", pa.string()),
        pa.field("account_active", pa.bool_()),
        pa.field("account_status", pa.string()),
        pa.field("raw_bytes", pa.int32(), nullable=False),
        pa.field("contract_version", pa.int32(), nullable=False),
        pa.field("kafka_partition", pa.int32(), nullable=False),
        pa.field("kafka_offset", pa.int64(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


def parse(raw: bytes) -> Envelope:
    try:
        return Envelope.model_validate_json(raw)
    except ValidationError as e:
        # Keep the message short: it travels as a Kafka header on the DLQ.
        first = e.errors()[0]
        loc = ".".join(str(p) for p in first["loc"])
        raise ContractError(f"{loc}: {first['msg']}") from None


def to_bronze_row(
    raw: bytes, *, partition: int, offset: int, ingested_at: datetime
) -> dict[str, Any]:
    env = parse(raw)
    c, a = env.commit, env.account
    return {
        "event_id": event_id(env),
        "cursor": env.cursor,
        "did": env.did,
        "time_us": env.time_us,
        "event_ts": _EPOCH + timedelta(microseconds=env.time_us),  # exact, no float
        "kind": env.kind,
        "operation": c.operation if c else None,
        "collection": c.collection if c else None,
        "rkey": c.rkey if c else None,
        "rev": c.rev if c else None,
        "cid": c.cid if c else None,
        "record_json": json.dumps(c.record, separators=(",", ":"), ensure_ascii=False)
        if c and c.record is not None
        else None,
        "account_active": a.active if a else None,
        "account_status": a.status if a else None,
        "raw_bytes": len(raw),
        "contract_version": CONTRACT_VERSION,
        "kafka_partition": partition,
        "kafka_offset": offset,
        "ingested_at": ingested_at,
    }
