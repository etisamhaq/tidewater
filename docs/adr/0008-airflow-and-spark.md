# 0008: A daily batch on Spark, orchestrated by Airflow

**Superseded by [ADR 0010](0010-one-orchestrator.md)**: Airflow is retired; the
daily batch is a partitioned Dagster asset.

**Status:** accepted

## Context
The 5-minute Trino models count distinct accounts with `approx_distinct`
(HyperLogLog). That is the right trade-off for numbers recomputed every few
minutes, but a finished day should have exact figures, computed once, from a
fixed input, and checked.

## Decision
- **PySpark** (`spark/jobs/daily_rollup.py`) on a Spark standalone cluster
  computes `gold.daily_rollup`: events and *exact* distinct accounts per record
  type and operation, plus a day total. It reads `silver.events` at one pinned
  Iceberg snapshot, stores that snapshot id in every row, and writes with
  `overwritePartitions()`, so a retry or backfill replaces the day.
- **Trino reconciles** (`firehose.reconcile`): it reads `silver.events FOR
  VERSION AS OF <snapshot>` and recomputes every group. Same immutable input,
  two independent engines, so the check demands exact equality.
- **Airflow** schedules it (`airflow/dags/daily_batch.py`): a rescheduling
  sensor waits until silver has been built 30 minutes past midnight, then
  `SparkSubmitOperator` (client mode; the driver runs in the Airflow task and
  ships the Iceberg jars to the executors), then the reconciliation.
  `catchup=True` backfills missed days.
- **Dagster stays** for the 5-minute transform. Each scheduler owns different
  tables, so they never contend for a commit.

## Evidence (25 Nov 2026, the first full day of live data)
- 845,382 events, 128,236 exact distinct accounts, 376 groups; Spark job ~27 s,
  reconciliation ~11 s, **0 mismatches**.
- Trino's `approx_distinct` on the same snapshot: 126,523, an undercount of 1.3%.
- Re-running the day left exactly 376 rows from one snapshot (idempotent).

## Consequences
- Two orchestrators is more to run than one. It is a deliberate split (stream-
  adjacent assets in Dagster, calendar batch in Airflow) and it mirrors how many
  teams operate; collapsing onto either is a configuration change, not a rewrite.
- Spark and Airflow run under the Compose profile `batch` (≈ 3 GB more RAM).
- PySpark is pinned to 3.5.4 because Airflow 2.10.5's constraints pin it; the
  cluster image is 3.5.4 to match the driver.
