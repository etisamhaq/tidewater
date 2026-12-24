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

## `MaintenanceIncomplete: partitions not compacted`

Compaction runs one partition at a time, partitions holding delete files
first. A partition too large to rewrite within Trino's per-query memory (after
an outage or a traffic burst left hundreds of MB of small files in one day) is
skipped; every other partition, snapshot expiry and orphan removal still run,
then the run fails and names the skipped partitions.

Rows erased in a skipped partition are hidden (logically deleted) but their
bytes are still on storage, so the 24 h physical-erasure SLO is at risk.
Compact the partition on a larger Trino (or raise `query.max-memory-per-node`
for one run) with the statement from the log:

    ALTER TABLE <table> EXECUTE optimize(file_size_threshold => '96MB') WHERE <partition>

Once compacted, files are large and later hourly runs only rewrite the new
small files, so this does not recur for that partition.
