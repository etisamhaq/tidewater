"""Dagster definitions: one asset graph from bronze to gold.

    bronze/events (streaming, written by the lake writer)
        -> silver/* (dbt, incremental merges)
        -> governance/erasure_requests (delete propagation)
        -> gold/* (dbt)

The erasure asset is wired *between* silver and gold through dbt's source
lineage, so gold never builds from rows that a pending delete should remove.
"""

import json
import os
import re
import sys
import urllib.request
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, TopicPartition
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    AssetSpec,
    DailyPartitionsDefinition,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    Failure,
    MaterializeResult,
    MetadataValue,
    PipesSubprocessClient,
    RetryPolicy,
    RetryRequested,
    RunFailureSensorContext,
    ScheduleDefinition,
    asset,
    asset_check,
    build_schedule_from_partitioned_job,
    define_asset_job,
    job,
    op,
    run_failure_sensor,
)
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from firehose import erasure, maintenance
from firehose.config import get_settings
from firehose.lake import catalog, committed_offsets
from firehose.reconcile import ReconciliationError, reconcile_day, reconcile_lake_day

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
    # Deployed, dbt authenticates to Trino with the pod's projected service
    # account token (dbt profile target prod). The kubelet rotates the file, so
    # read it fresh for every run.
    if token_file := os.environ.get("TRINO_JWT_FILE"):
        os.environ["TRINO_JWT"] = Path(token_file).read_text().strip()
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
    c = Consumer({**s.kafka_client, "group.id": "dagster-check"})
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
    selection=AssetSelection.all()
    - AssetSelection.keys(bronze_events.key, AssetKey(["gold", "daily_rollup"])),
    tags={"dagster/max_concurrent_runs": "1"},
)

# ---- Daily batch: exact rollup with Spark, verified by Trino ----------------
# One partition per UTC day. Spark runs in local mode through Dagster Pipes: a
# subprocess of this process locally, its own pod on Kubernetes
# (SPARK_LAUNCHER=k8s), so a heavy day never starves the daemon. Backfilling a
# range of days is a Dagster partition backfill; the job is idempotent per day.
_REPO = Path(__file__).resolve().parents[2]
SPARK_JOB = Path(os.environ.get("SPARK_JOBS_DIR", _REPO / "spark" / "jobs")) / "daily_rollup.py"
# Silver must have been built past the end of the day, plus the dbt lookback,
# before the day is final. Late events inside that margin are included.
SETTLE_MINUTES = 30
daily = DailyPartitionsDefinition(start_date="2026-11-25", timezone="UTC")


def _day_is_complete(day: date) -> bool:
    rows = erasure.execute(
        erasure.connect(get_settings()),
        f"SELECT max(_ingested_at) > TIMESTAMP '{day} 00:00:00 UTC' + INTERVAL '1' DAY "
        f"+ INTERVAL '{SETTLE_MINUTES}' MINUTE FROM lake.silver.events",
    )
    return bool(rows[0][0])


def _spark_image() -> str:
    """The Spark image built from the same commit as this daemon's image.

    Both are published together (…/orchestration:SHA, …/spark:SHA; locally
    firehose-orchestration:dev, firehose-spark:dev), so promoting the daemon's
    tag promotes the job too.
    """
    if image := os.environ.get("SPARK_IMAGE"):
        return image
    from kubernetes import client, config

    config.load_incluster_config()
    pod = client.CoreV1Api().read_namespaced_pod(
        os.environ["POD_NAME"], os.environ["POD_NAMESPACE"]
    )
    repo, _, tag = pod.spec.containers[0].image.rpartition(":")
    return re.sub(r"orchestration(?=[^/]*$)", "spark", repo) + ":" + tag


def _run_spark(context: AssetExecutionContext, day: date):
    args = ["--day", str(day)]
    if os.environ.get("SPARK_LAUNCHER") == "k8s":
        from dagster_k8s import PipesK8sClient

        return PipesK8sClient().run(
            context=context,
            image=_spark_image(),
            command=["python", "/app/spark/jobs/daily_rollup.py", *args],
            namespace=os.environ.get("POD_NAMESPACE", "firehose"),
            base_pod_spec={
                "serviceAccountName": os.environ.get("SPARK_SERVICE_ACCOUNT", "default"),
                "securityContext": {
                    "runAsNonRoot": True,
                    "runAsUser": 10001,
                    "seccompProfile": {"type": "RuntimeDefault"},
                },
                "containers": [
                    {
                        "envFrom": [
                            {"configMapRef": {"name": "firehose-config"}},
                            {"secretRef": {"name": "lake-credentials"}},
                        ],
                        "resources": {
                            "requests": {"cpu": "1", "memory": "2Gi"},
                            "limits": {"memory": "2560Mi"},
                        },
                        "securityContext": {
                            "allowPrivilegeEscalation": False,
                            "capabilities": {"drop": ["ALL"]},
                        },
                    }
                ],
            },
        )
    return PipesSubprocessClient().run(
        context=context, command=[sys.executable, str(SPARK_JOB), *args], env=dict(os.environ)
    )


@asset(
    key=AssetKey(["gold", "daily_rollup"]),
    group_name="gold",
    partitions_def=daily,
    deps=[AssetKey(["silver", "events"])],
    kinds={"spark", "iceberg"},
    description="Exact daily counts (PySpark, count DISTINCT) at a pinned silver snapshot.",
    check_specs=[
        AssetCheckSpec("silver_matches_bronze", asset=AssetKey(["gold", "daily_rollup"])),
        AssetCheckSpec("reconciles_with_trino", asset=AssetKey(["gold", "daily_rollup"])),
    ],
    retry_policy=RetryPolicy(max_retries=2, delay=300),
)
def daily_rollup(context: AssetExecutionContext):
    day = date.fromisoformat(context.partition_key)
    if not _day_is_complete(day):
        # Wait for silver to pass the end of the day; give up after 6 hours.
        raise RetryRequested(max_retries=36, seconds_to_wait=600)
    # The whole day, bronze against silver, before Spark computes from silver:
    # an exact rollup of incomplete data would be exactly wrong.
    try:
        swept = reconcile_lake_day(get_settings(), day)
    except ReconciliationError as e:
        yield AssetCheckResult(
            check_name="silver_matches_bronze",
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            metadata={"error": str(e)},
        )
        raise Failure(f"silver.events is not complete for {day}; not computing the rollup") from e
    yield AssetCheckResult(check_name="silver_matches_bronze", passed=True, metadata=swept)
    yield from _run_spark(context, day).get_results()
    # Trino recomputes the same day at the same snapshot: two engines must agree.
    try:
        result = reconcile_day(get_settings(), day)
        yield AssetCheckResult(check_name="reconciles_with_trino", passed=True, metadata=result)
    except ReconciliationError as e:
        yield AssetCheckResult(
            check_name="reconciles_with_trino",
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            metadata={"error": str(e)},
        )


daily_batch_job = define_asset_job(
    "daily_batch", selection=AssetSelection.keys(daily_rollup.key), partitions_def=daily
)


ALERTMANAGER_URL = os.environ.get("ALERTMANAGER_URL", "http://alertmanager:9093")


@run_failure_sensor(
    description="Sends every failed run to Alertmanager, so it reaches the same humans as "
    "every other alert instead of waiting in the Dagster UI.",
    default_status=DefaultSensorStatus.RUNNING,
    monitor_all_code_locations=False,
)
def run_failure_to_alertmanager(context: RunFailureSensorContext) -> None:
    run = context.dagster_run
    now = datetime.now(UTC)
    error = context.failure_event.message or "run failed"
    alert = {
        "labels": {
            "alertname": "DagsterRunFailed",
            "job": run.job_name,
            "severity": "warn",
        },
        "annotations": {
            "summary": f"Dagster run of {run.job_name} failed: {error[:300]}",
            "run_id": run.run_id,
            "runbook": "docs/runbooks/transform.md#run-failed",
        },
        "startsAt": now.isoformat(),
        # Resolves by itself unless a later run fails again; a sustained outage
        # also burns the freshness SLOs, which page.
        "endsAt": (now + timedelta(minutes=15)).isoformat(),
    }
    req = urllib.request.Request(
        f"{ALERTMANAGER_URL}/api/v2/alerts",
        data=json.dumps([alert]).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        context.log.info("alert sent for run %s (HTTP %s)", run.run_id, resp.status)


defs = Definitions(
    assets=[bronze_events, lake_models, erasure_requests, daily_rollup],
    asset_checks=[erasure_within_slo, bronze_fresh_and_caught_up],
    jobs=[transform_job, maintenance_job, daily_batch_job],
    schedules=[
        # 00:30 UTC runs the day that just ended.
        build_schedule_from_partitioned_job(
            daily_batch_job,
            hour_of_day=0,
            minute_of_hour=30,
            default_status=DefaultScheduleStatus.RUNNING,
        ),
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
    sensors=[run_failure_to_alertmanager],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
