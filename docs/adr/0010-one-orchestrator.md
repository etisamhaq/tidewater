# 0010: One orchestrator; Spark in local mode, launched by Dagster

## Status

Accepted (December 2026). Supersedes [ADR 0008](0008-airflow-and-spark.md).
Roadmap decision D1.

## Context

ADR 0008 split scheduling between Dagster (the 5-minute transform, erasure,
maintenance) and Airflow (one daily Spark job). That cost a second scheduler, a
second metadata database, a standalone Spark cluster and an image with 14
fixable HIGH/CRITICAL findings, for one job a day. Airflow 2 reached end of
life in April 2026, so keeping it meant a 3.x migration anyway. The erasure
ordering already lives in Dagster's asset graph (ADR 0007).

## Decision

- The rollup is the Dagster asset `gold/daily_rollup`, partitioned by UTC day,
  scheduled at 00:30 for the day that just ended. Backfilling a range is a
  partition backfill in the UI or CLI; the job overwrites its day, so reruns
  are safe.
- Before running, the asset waits (retries every 10 minutes, up to 6 hours)
  until silver has data 30 minutes past the end of the day.
- Spark runs in **local mode**, one JVM: a day is ~1M rows and computes in
  under a minute. It is launched with **Dagster Pipes**: a subprocess of the
  daemon in Compose, its own pod from the orchestration image on Kubernetes
  (`PipesK8sClient`, the daemon's service account may only manage pods in its
  namespace). Logs and the result metadata (snapshot id, rows, totals) stream
  back to Dagster.
- The Trino reconciliation is the asset check `reconciles_with_trino`, run
  after each partition.
- `spark/jobs/daily_rollup.py` still runs by hand without Dagster
  (`make daily-batch DAY=…`).

## Consequences

- One scheduler, one UI, one alert path (the run-failure sensor) for every job.
- No Spark cluster to run or patch. If the historical backfill (roadmap D2)
  needs distributed Spark, the same script runs with `SPARK_MASTER` pointing at
  a cluster or via the Spark Operator; nothing in the asset changes.
- The orchestration image grows by a JRE and the Iceberg jars (~250 MB).
- PySpark is no longer pinned by Airflow's constraints (now 3.5.8).
