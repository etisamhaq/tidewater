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
