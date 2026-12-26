"""Iceberg catalog access and the bronze table definition."""

from __future__ import annotations

import json
import logging
import os
import secrets

import boto3
import pyarrow as pa
from botocore.exceptions import ClientError
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import (
    CommitFailedException,
    NoSuchTableError,
    ServerError,
    TableAlreadyExistsError,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    ListType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

from firehose.config import Settings
from firehose.contracts import BRONZE_SCHEMA

log = logging.getLogger(__name__)

OFFSETS_PROPERTY_PREFIX = "firehose.offsets."


def catalog(s: Settings) -> Catalog:
    props: dict[str, str] = {"s3.region": s.s3_region}
    if s.s3_endpoint:  # S3-compatible store (local); absent = AWS S3
        props |= {"s3.endpoint": s.s3_endpoint, "s3.path-style-access": "true"}
    if s.s3_access_key:  # static keys (local); absent = IAM role
        props |= {"s3.access-key-id": s.s3_access_key, "s3.secret-access-key": s.s3_secret_key}
    if s.catalog_type == "glue":
        return load_catalog("lake", type="glue", **{"glue.region": s.s3_region}, **props)
    return load_catalog("lake", type="rest", uri=s.rest_uri, **props)


def ensure_bucket(s: Settings) -> None:
    if not s.s3_endpoint:
        return  # AWS: the bucket is created by Terraform, not by the app
    client = boto3.client(
        "s3",
        endpoint_url=s.s3_endpoint,
        aws_access_key_id=s.s3_access_key,
        aws_secret_access_key=s.s3_secret_key,
        region_name=s.s3_region,
    )
    try:
        client.head_bucket(Bucket=s.bucket)
    except ClientError:
        client.create_bucket(Bucket=s.bucket)
        log.info("created bucket %s", s.bucket)
    # Versioned, so the lake can be restored to a point in time (firehose.dr).
    from firehose import dr

    dr.ensure_versioning(s)


_ARROW_TO_ICEBERG = {
    pa.string(): StringType(),
    pa.int32(): IntegerType(),
    pa.int64(): LongType(),
    pa.bool_(): BooleanType(),
    pa.timestamp("us", tz="UTC"): TimestamptzType(),
    pa.float64(): DoubleType(),
}

_TS = pa.timestamp("us", tz="UTC")
ERASURE_REQUESTS_SCHEMA = pa.schema(
    [
        pa.field("request_id", pa.string()),
        pa.field("scope", pa.string()),  # record | account
        pa.field("did", pa.string()),
        pa.field("collection", pa.string()),
        pa.field("rkey", pa.string()),
        pa.field("uri", pa.string()),
        pa.field("event_ts", _TS),  # when upstream deleted it
        pa.field("source_ingested_at", _TS),
        pa.field("detected_at", _TS),
        pa.field("applied_at", _TS),  # null until every layer is clean
    ]
)
ERASURE_RUNS_SCHEMA = pa.schema(
    [
        pa.field("run_started_at", _TS),
        pa.field("detected", pa.int64()),
        pa.field("applied", pa.int64()),
        pa.field("rows_deleted", pa.int64()),
        pa.field("seconds", pa.float64()),
    ]
)


def _assign_ids(arrow: pa.Schema) -> Schema:
    """Iceberg schema (with field ids) from the Arrow contract: one source of truth.

    Top-level fields get ids 1..n; list elements get ids after them."""
    next_id = len(arrow) + 1
    fields = []
    for i, f in enumerate(arrow, start=1):
        if pa.types.is_list(f.type):
            kind = ListType(next_id, _ARROW_TO_ICEBERG[f.type.value_type], element_required=False)
            next_id += 1
        else:
            kind = _ARROW_TO_ICEBERG[f.type]
        fields.append(NestedField(i, f.name, kind, required=not f.nullable))
    return Schema(*fields)


def ensure_bronze(cat: Catalog, s: Settings) -> Table:
    namespace, _ = s.bronze_table.split(".", 1)
    cat.create_namespace_if_not_exists(namespace)
    try:
        table = cat.load_table(s.bronze_table)
    except NoSuchTableError:
        schema = _assign_ids(BRONZE_SCHEMA)
        spec = PartitionSpec(
            PartitionField(
                source_id=schema.find_field("event_ts").field_id,
                field_id=1000,
                transform=DayTransform(),
                name="event_day",
            ),
            PartitionField(
                source_id=schema.find_field("kind").field_id,
                field_id=1001,
                transform=IdentityTransform(),
                name="kind",
            ),
        )
        try:
            table = _create(cat, s, schema, spec)
        except TableAlreadyExistsError:  # another writer won the race
            return cat.load_table(s.bronze_table)
        except ServerError:
            # The reference REST catalog on Postgres reports the race as a 500
            # (the duplicate key surfaces as "UncheckedSQLException: Unknown
            # failure"), not a 409. Lost the race if the table now exists.
            if not cat.table_exists(s.bronze_table):
                raise
            log.info("%s created concurrently by another writer", s.bronze_table)
            return cat.load_table(s.bronze_table)
        log.info("created %s", s.bronze_table)
        return table
    # Additive schema evolution: new contract columns are added in place; a
    # removed or retyped column fails loudly here instead of corrupting data.
    try:
        with table.update_schema() as upd:
            upd.union_by_name(_assign_ids(BRONZE_SCHEMA))
    except CommitFailedException:
        pass  # a concurrent writer evolved it first; the reload below sees it
    return cat.load_table(s.bronze_table)


def _create(cat: Catalog, s: Settings, schema: Schema, spec: PartitionSpec) -> Table:
    return cat.create_table(
        s.bronze_table,
        schema=schema,
        partition_spec=spec,
        properties={
            "format-version": "2",
            "write.parquet.compression-codec": "zstd",
            "write.target-file-size-bytes": str(128 * 1024 * 1024),
            # Trino row-level DELETE (erasure) writes position deletes
            # instead of rewriting whole files: cheap and fast to apply,
            # compacted away later by the maintenance job.
            "write.delete.mode": "merge-on-read",
            "write.update.mode": "merge-on-read",
            "write.merge.mode": "merge-on-read",
            "comment": "Raw Jetstream events. Contains personal data: restricted.",
        },
    )


def ensure_governance(cat: Catalog) -> None:
    """Erasure bookkeeping tables. Created at init so dbt tests can read them
    before the first erasure run."""
    cat.create_namespace_if_not_exists("governance")
    requests = _assign_ids(ERASURE_REQUESTS_SCHEMA)
    spec = PartitionSpec(
        PartitionField(
            source_id=requests.find_field("event_ts").field_id,
            field_id=1000,
            transform=DayTransform(),
            name="event_day",
        )
    )
    for name, schema, part in (
        ("governance.erasure_requests", requests, spec),
        ("governance.erasure_runs", _assign_ids(ERASURE_RUNS_SCHEMA), PartitionSpec()),
    ):
        try:
            cat.create_table(
                name,
                schema=schema,
                partition_spec=part,
                properties={
                    "format-version": "2",
                    "write.delete.mode": "merge-on-read",
                    "write.update.mode": "merge-on-read",
                },
            )
            log.info("created %s", name)
        except TableAlreadyExistsError:
            pass
    ensure_pseudonym_key(cat)
    ensure_query_log(cat)


def ensure_query_log(cat: Catalog) -> None:
    """The access audit table (firehose.audit), partitioned by day."""
    from firehose.audit import QUERY_LOG_SCHEMA, QUERY_LOG_TABLE

    schema = _assign_ids(QUERY_LOG_SCHEMA)
    spec = PartitionSpec(
        PartitionField(
            source_id=schema.find_field("created_at").field_id,
            field_id=1000,
            transform=DayTransform(),
            name="created_day",
        )
    )
    try:
        cat.create_table(
            QUERY_LOG_TABLE,
            schema=schema,
            partition_spec=spec,
            properties={"format-version": "2", "write.delete.mode": "merge-on-read"},
        )
        log.info("created %s", QUERY_LOG_TABLE)
    except TableAlreadyExistsError:
        pass


TRENDING_TABLE = "gold.trending_windows"
# Written by the Flink trending job (flink/jobs/trending.sql), exactly once:
# the Iceberg sink commits on Flink checkpoints. Holds post URIs, so the
# erasure job and the analyst masks cover it.
TRENDING_SCHEMA = pa.schema(
    [
        pa.field("window_start", pa.timestamp("us", tz="UTC")),
        pa.field("window_end", pa.timestamp("us", tz="UTC")),
        pa.field("rank", pa.int64()),
        pa.field("post_uri", pa.string()),
        pa.field("likes", pa.int64()),
        pa.field("reposts", pa.int64()),
        pa.field("score", pa.int64()),
    ]
)


def ensure_trending(cat: Catalog) -> None:
    """History of the trending windows, partitioned by day."""
    cat.create_namespace_if_not_exists("gold")
    schema = _assign_ids(TRENDING_SCHEMA)
    spec = PartitionSpec(
        PartitionField(
            source_id=schema.find_field("window_start").field_id,
            field_id=1000,
            transform=DayTransform(),
            name="window_day",
        )
    )
    try:
        cat.create_table(
            TRENDING_TABLE,
            schema=schema,
            partition_spec=spec,
            properties={"format-version": "2", "write.delete.mode": "merge-on-read"},
        )
        log.info("created %s", TRENDING_TABLE)
    except TableAlreadyExistsError:
        pass


PSEUDONYM_KEY_TABLE = "governance.pseudonym_key"


def ensure_pseudonym_key(cat: Catalog) -> None:
    """Secret key for the analyst-facing identifier masks (Trino rules.json).

    Masks are keyed HMACs, not plain hashes: DIDs are public, so an unkeyed
    hash can be reversed by hashing a list of known DIDs. The key lives in a
    governance table the analyst role cannot read. PSEUDONYM_KEY (hex) sets it
    from a secret store; otherwise a random key is generated once. Changing the
    key changes every pseudonym, so analysts' saved joins across the change break.
    """
    schema = pa.schema([pa.field("key_hex", pa.string(), nullable=False)])
    try:
        table = cat.create_table(PSEUDONYM_KEY_TABLE, schema=_assign_ids(schema))
        log.info("created %s", PSEUDONYM_KEY_TABLE)
    except TableAlreadyExistsError:
        table = cat.load_table(PSEUDONYM_KEY_TABLE)
    if table.scan(limit=1).to_arrow().num_rows:
        return
    key = os.environ.get("PSEUDONYM_KEY") or secrets.token_hex(32)
    bytes.fromhex(key)  # fail early on a malformed secret
    table.append(pa.Table.from_pylist([{"key_hex": key}], schema=schema))
    log.info("stored pseudonym key in %s", PSEUDONYM_KEY_TABLE)


def committed_offsets(table: Table, topic: str) -> dict[int, int]:
    raw = table.properties.get(OFFSETS_PROPERTY_PREFIX + topic)
    return {int(k): int(v) for k, v in json.loads(raw).items()} if raw else {}


def offsets_property(topic: str, offsets: dict[int, int]) -> dict[str, str]:
    return {
        OFFSETS_PROPERTY_PREFIX + topic: json.dumps(
            {str(k): v for k, v in sorted(offsets.items())}, separators=(",", ":")
        )
    }
