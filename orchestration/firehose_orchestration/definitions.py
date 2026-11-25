"""Dagster definitions: one asset graph from bronze to gold.

    bronze/events (streaming, written by the lake writer)
        -> silver/* (dbt, incremental merges)
        -> governance/erasure_requests (delete propagation)
        -> gold/* (dbt)

The erasure asset is wired *between* silver and gold through dbt's source
lineage, so gold never builds from rows that a pending delete should remove.
"""

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, TopicPartition
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    AssetSpec,
    DefaultScheduleStatus,
    Definitions,
    MaterializeResult,
    MetadataValue,
    RetryPolicy,
    ScheduleDefinition,
    asset,
    asset_check,
    define_asset_job,
    job,
    op,
)
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from firehose import erasure, maintenance
from firehose.config import get_settings
from firehose.lake import catalog, committed_offsets

DBT_DIR = Path(os.environ.get("DBT_PROJECT_DIR", Path(__file__).resolve().parents[2] / "dbt"))
dbt_project = DbtProject(project_dir=DBT_DIR, profiles_dir=DBT_DIR)
dbt_project.prepare_if_dev()


class Translator(DagsterDbtTranslator):
    """Asset keys follow the lake layout: [schema, table]."""

    def get_asset_key(self, props: Mapping[str, Any]) -> AssetKey:
        if props["resource_type"] == "source":
            return AssetKey([props["source_name"], props["name"]])
        return AssetKey([props["config"]["schema"], props["name"]])

    def get_group_name(self, props: Mapping[str, Any]) -> str | None:
        if props["resource_type"] == "source":
            return props["source_name"]
        return props["config"]["schema"]


@dbt_assets(manifest=dbt_project.manifest_path, dagster_dbt_translator=Translator())
def lake_models(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


bronze_events = AssetSpec(
    key=AssetKey(["bronze", "events"]),
    group_name="bronze",
    description="Written continuously and exactly-once by `firehose write` (not by Dagster).",
    kinds={"iceberg", "kafka"},
    metadata={"contains_pii": True},
)


@asset(
    key=AssetKey(["governance", "erasure_requests"]),
    group_name="governance",
    deps=[AssetKey(["silver", t]) for t in ("events", "posts", "likes", "reposts", "follows")],
    kinds={"iceberg", "trino"},
    retry_policy=RetryPolicy(max_retries=2, delay=10),
    description="Detects upstream deletes and erases them from bronze, silver and gold.",
)
def erasure_requests(context: AssetExecutionContext) -> MaterializeResult:
    r = erasure.run(get_settings())
    return MaterializeResult(
        metadata={
            "new_requests": r.detected,
            "applied": r.applied,
            "rows_deleted": r.rows_deleted,
            "seconds": MetadataValue.float(r.seconds),
        }
    )


@asset_check(asset=erasure_requests, blocking=False)
def erasure_within_slo() -> AssetCheckResult:
    """No delete may wait longer than 15 minutes to be applied."""
    conn = erasure.connect(get_settings())
    pending, oldest = erasure.execute(
        conn,
        """SELECT count(*), coalesce(to_milliseconds(current_timestamp - min(event_ts)), 0)
           FROM lake.governance.erasure_requests WHERE applied_at IS NULL""",
    )[0]
    breaches = erasure.execute(
        conn,
        """SELECT count(*) FROM lake.governance.erasure_requests
           WHERE applied_at > current_timestamp - INTERVAL '1' DAY
             AND applied_at - event_ts > INTERVAL '15' MINUTE""",
    )[0][0]
    return AssetCheckResult(
        passed=oldest / 1000 < 900 and breaches == 0,
        severity=AssetCheckSeverity.ERROR,
        metadata={"pending": pending, "oldest_pending_s": oldest / 1000, "breaches_24h": breaches},
    )


@asset_check(asset=bronze_events.key, blocking=False)
def bronze_fresh_and_caught_up() -> AssetCheckResult:
    """Bronze must be < 10 min stale and < 100k messages behind Kafka."""
    s = get_settings()
    conn = erasure.connect(s)
    stale = erasure.execute(
        conn,
        """SELECT to_milliseconds(current_timestamp - max(ingested_at)) / 1000.0
           FROM lake.bronze.events WHERE event_ts > current_timestamp - INTERVAL '1' DAY""",
    )[0][0]
    table = catalog(s).load_table(s.bronze_table)
    stored = committed_offsets(table, s.raw_topic)
    c = Consumer({"bootstrap.servers": s.kafka_bootstrap, "group.id": "dagster-check"})
    try:
        lag = sum(
            c.get_watermark_offsets(TopicPartition(s.raw_topic, p), timeout=10)[1] - o
            for p, o in stored.items()
        )
    finally:
        c.close()
    return AssetCheckResult(
        passed=stale is not None and stale < 600 and lag < 100_000,
        metadata={"staleness_s": stale, "kafka_lag_messages": lag},
    )


@op
def maintain_tables(context) -> None:
    report = maintenance.run(get_settings(), retention=os.environ.get("RETENTION", "1h"))
    for table, r in report.items():
        context.log.info(f"{table}: {r}")


@job(description="Compaction, retention, snapshot expiry, orphan removal (physical erasure).")
def maintenance_job():
    maintain_tables()


transform_job = define_asset_job(
    "transform",
    selection=AssetSelection.all() - AssetSelection.keys(bronze_events.key),
    tags={"dagster/max_concurrent_runs": "1"},
)

defs = Definitions(
    assets=[bronze_events, lake_models, erasure_requests],
    asset_checks=[erasure_within_slo, bronze_fresh_and_caught_up],
    jobs=[transform_job, maintenance_job],
    schedules=[
        ScheduleDefinition(
            job=transform_job,
            cron_schedule="*/5 * * * *",
            default_status=DefaultScheduleStatus.RUNNING,
        ),
        ScheduleDefinition(
            job=maintenance_job,
            cron_schedule="17 * * * *",
            default_status=DefaultScheduleStatus.RUNNING,
        ),
    ],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
