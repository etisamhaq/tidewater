# Runbook: maintenance

The hourly `maintenance_job` applies retention to the event logs (`bronze.events`, `silver.events`: 30 days), then for each
table runs `OPTIMIZE`, `expire_snapshots` and `remove_orphan_files` (1 h minimum
retention in production).

## Small files
Alert `SmallFilesAccumulating`: bronze has > 500 data files averaging < 16 MB for 2 h.
Maintenance is not running or failing. Dagster → Runs → `maintenance_job`. Run once:
`make maintain`. A failure on one table does not stop the others' next run, but
check the error: a commit conflict with the writer is retried by Trino; a
permission or storage error is not.

Never lower `remove-orphan-files.min-retention` below the writer's longest batch
in an environment with a running writer: orphan removal would delete Parquet files
the writer has uploaded but not yet committed.
