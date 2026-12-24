"""Daily rollup with exact distinct counts (PySpark).

The 5-minute Trino models use approx_distinct (HyperLogLog, ~2% error) because
they recompute often. Once a day is complete, this batch job computes the exact
figures with Spark and writes them to gold.daily_rollup.

Properties that matter:
* Pinned input: it reads silver.events at one Iceberg snapshot and records the
  snapshot id in every output row, so the result can be reproduced and checked
  by another engine at exactly the same version (firehose.reconcile does that).
* Idempotent: output is partitioned by day and written with
  overwritePartitions(), so a retry or a backfill replaces the day, never
  appends a second copy.

    python spark/jobs/daily_rollup.py --day 2026-11-25

Launched by Dagster (asset gold/daily_rollup, one partition per day) through
Dagster Pipes; run by hand it works the same without Dagster.
"""

from __future__ import annotations

import argparse
import os
from datetime import UTC, date, datetime, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from firehose.config import get_settings
from firehose.sparkconf import spark_conf

SOURCE = "lake.silver.events"
TARGET = "lake.gold.daily_rollup"

DDL = f"""
CREATE TABLE IF NOT EXISTS {TARGET} (
    day                 date,
    collection          string,
    operation           string,
    events              bigint,
    distinct_actors     bigint,
    source_snapshot_id  bigint,
    computed_at         timestamp
) USING iceberg
PARTITIONED BY (day)
TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')
"""


# How long the input snapshot is kept for re-checking (reconciliation, a manual
# re-run of it). Bounded because a tagged snapshot keeps erased rows readable by
# time travel: 6 h plus hourly maintenance stays well inside the 24 h
# physical-erasure target (ADR 0005).
TAG_RETAIN_HOURS = 6


def current_snapshot(spark: SparkSession, table: str) -> int:
    """The snapshot the table's main branch points at.

    Not the most recently committed snapshot: after a rollback those differ, and
    the current one is what every other reader sees.
    """
    row = spark.table(f"{table}.refs").where("name = 'main'").select("snapshot_id").first()
    if row is None:
        raise RuntimeError(f"{table} has no current snapshot")
    return int(row.snapshot_id)


def tag_name(day: date) -> str:
    return f"daily_rollup_{day:%Y%m%d}"


def pin_snapshot(spark: SparkSession, table: str, day: date, snapshot_id: int) -> None:
    """Tag the input so hourly snapshot expiry cannot remove it before it is re-checked."""
    spark.sql(
        f"ALTER TABLE {table} CREATE OR REPLACE TAG `{tag_name(day)}` "
        f"AS OF VERSION {snapshot_id} RETAIN {TAG_RETAIN_HOURS} HOURS"
    )


def rollup(events: DataFrame, day: date, snapshot_id: int) -> DataFrame:
    """Per (collection, operation) plus one '*' total row for the day."""
    # A range on event_ts (not to_date(event_ts) = day) so Iceberg prunes to the
    # day's partition instead of reading the whole table.
    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    in_day = (F.col("event_ts") >= F.lit(start)) & (F.col("event_ts") < F.lit(start + timedelta(1)))
    day_events = events.where(in_day).select(
        F.coalesce("collection", F.lit("(none)")).alias("collection"),
        F.coalesce("operation", F.lit("(none)")).alias("operation"),
        "did",
    )
    by_type = day_events.groupBy("collection", "operation").agg(
        F.count(F.lit(1)).alias("events"),
        F.countDistinct("did").alias("distinct_actors"),
    )
    total = day_events.agg(
        F.lit("*").alias("collection"),
        F.lit("*").alias("operation"),
        F.count(F.lit(1)).alias("events"),
        F.countDistinct("did").alias("distinct_actors"),
    )
    return (
        by_type.unionByName(total)
        .withColumn("day", F.lit(day))
        .withColumn("source_snapshot_id", F.lit(snapshot_id).cast("bigint"))
        .withColumn("computed_at", F.current_timestamp())
        .select(
            "day",
            "collection",
            "operation",
            "events",
            "distinct_actors",
            "source_snapshot_id",
            "computed_at",
        )
    )


def run(day: date) -> dict:
    builder = SparkSession.builder.appName(f"daily_rollup_{day}")
    for k, v in spark_conf(get_settings()).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
        spark.sql(DDL)
        snapshot_id = current_snapshot(spark, SOURCE)
        pin_snapshot(spark, SOURCE, day, snapshot_id)
        events = spark.read.option("snapshot-id", snapshot_id).table(SOURCE)
        out = rollup(events, day, snapshot_id).cache()
        rows = out.count()
        if rows <= 1:  # only the '*' row: no events that day
            raise SystemExit(f"no events in {SOURCE} for {day}; refusing to write an empty day")
        out.writeTo(TARGET).overwritePartitions()
        total = out.where("collection = '*'").first()
        return {
            "day": str(day),
            "source_snapshot_id": snapshot_id,
            "rows": rows,
            "events": int(total.events),
            "distinct_actors": int(total.distinct_actors),
        }
    finally:
        spark.stop()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--day", type=date.fromisoformat, default=(datetime.now(UTC) - timedelta(days=1)).date()
    )
    args = ap.parse_args()
    # Dagster Pipes sets this variable when it launches the job.
    if "DAGSTER_PIPES_CONTEXT" not in os.environ:  # run by hand
        print(run(args.day))
        return
    from dagster_pipes import open_dagster_pipes

    with open_dagster_pipes() as pipes:
        result = run(args.day)
        pipes.log.info(f"daily_rollup {result}")
        pipes.report_asset_materialization(metadata=result)


if __name__ == "__main__":
    main()
