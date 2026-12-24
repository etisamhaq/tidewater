# Runbook: transform (Dagster + dbt)

## Stale
Alert `SilverStale`: `silver.events` older than 15 minutes.

1. Dagster UI (http://localhost:3000) → Runs. Is `transform` failing, or not running?
2. Not running: Overview → Schedules, `transform_schedule` must be on. Daemon health
   is under Deployment → Daemons.
3. Failing in dbt: the step logs show the model and Trino's error. Re-run a model
   by hand: `cd dbt && uv run dbt build --select silver.posts --profiles-dir .`.
4. Only one transform runs at a time (`dagster/max_concurrent_runs`), so a long run
   delays the next. Check the run duration trend before raising the interval.

## Trino
Alert `LakeMetricsFailing`, or every query errors.
`curl localhost:8080/v1/info`. If it is up but slow, check memory: the container
limit is 2.3 GB with a 1.4 GB heap; `docker stats firehose-trino-1`.

## Run failed

`DagsterRunFailed`: a Dagster run (`transform` every 5 min, `maintenance`
hourly) failed; the sensor `run_failure_to_alertmanager` sends each failure.
The alert resolves 15 minutes after the last failure, so a single transient
failure clears by itself after the next good run.

1. Open the run in Dagster (the alert's `run_id`) and read the failed step.
2. `transform`: a dbt model or test failed. A data test failure means the data
   is wrong, not the pipeline: read the test's SQL in `dbt/tests/`. A Trino
   memory error after an outage: run `make catch-up`
   ([ADR 0004](../adr/0004-incremental-models.md)).
3. `maintenance`: `MaintenanceIncomplete` names partitions too large to compact;
   see [maintenance](maintenance.md).
4. Repeated failures also burn the silver freshness SLO, which pages.

## Daily batch failed
The `daily_batch` run for a day (partition of `gold/daily_rollup`) failed; the
run-failure sensor alerts. Its steps, in order:

1. **Waiting for the day to close.** The asset retries every 10 minutes until
   silver has data 30 minutes past the end of the day, for up to 6 hours. If
   it gave up, silver is stale: see [Stale](#stale) first.
2. **`silver_matches_bronze` failed.** For that day bronze and silver.events do
   not hold the same event ids; the check's metadata gives the counts. Missing
   in silver: rebuild the day's silver rows
   (`cd dbt && uv run dbt build --select silver --full-refresh --profiles-dir .`
   is the blunt version; check the bronze_window macro first). Not in bronze:
   a silver row without its source is a bug; do not delete it until it is
   understood. The rollup is not computed until this passes.
3. **Spark failed.** The step logs carry Spark's output (Dagster Pipes). On
   Kubernetes the pod is `dagster-pipes-*`; `kubectl logs` it if the run log
   is cut short. Usual causes: out of memory (raise `SPARK_DRIVER_MEMORY` and
   the pod limit), or the catalog unreachable.
4. **`reconciles_with_trino` failed.** Spark and Trino disagree at the same
   snapshot: a bug in one of them, not timing. Compare the groups in the error.

Re-run a day: Dagster UI → Assets → gold/daily_rollup → Materialize → pick the
partition (or a range: a backfill). By hand: `make daily-batch DAY=2026-12-24`.
