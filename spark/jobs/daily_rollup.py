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

    spark-submit spark/jobs/daily_rollup.py --day 2026-11-25
"""

from __future__ import annotations

import argparse
from datetime import UTC, date, datetime, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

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


def latest_snapshot(spark: SparkSession, table: str) -> int:
    row = (
        spark.table(f"{table}.snapshots")
        .orderBy(F.col("committed_at").desc())
        .select("snapshot_id")
        .first()
    )
    if row is None:
        raise RuntimeError(f"{table} has no snapshots")
    return int(row.snapshot_id)


def rollup(events: DataFrame, day: date, snapshot_id: int) -> DataFrame:
    """Per (collection, operation) plus one '*' total row for the day."""
    day_events = events.where(F.to_date("event_ts") == F.lit(day)).select(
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


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--day", type=date.fromisoformat, default=(datetime.now(UTC) - timedelta(days=1)).date()
    )
    args = ap.parse_args()

    spark = SparkSession.builder.appName(f"daily_rollup_{args.day}").getOrCreate()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
    spark.sql(DDL)
    snapshot_id = latest_snapshot(spark, SOURCE)
    events = spark.read.option("snapshot-id", snapshot_id).table(SOURCE)
    out = rollup(events, args.day, snapshot_id).cache()
    rows = out.count()
    if rows <= 1:  # only the '*' row: no events that day
        raise SystemExit(f"no events in {SOURCE} for {args.day}; refusing to write an empty day")
    out.writeTo(TARGET).overwritePartitions()
    total = out.where("collection = '*'").first()
    print(
        f"daily_rollup day={args.day} snapshot={snapshot_id} rows={rows} "
        f"events={total.events} distinct_actors={total.distinct_actors}"
    )
    spark.stop()


if __name__ == "__main__":
    main()
