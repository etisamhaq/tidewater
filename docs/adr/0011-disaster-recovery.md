# 0011: Disaster recovery with a versioned bucket inside the erasure window

## Status

Accepted (December 2026). Amends [ADR 0005](0005-erasure.md): the 24 h
physical-erasure bound now includes noncurrent object versions.

## Context

The lake had no backup. The historical backfill was dropped (roadmap,
Phase 4), so the only data that can be replayed from the source is Jetstream's
~36 h lookback. Losing the bucket's contents, or one table's files, through an
operator mistake, a bad maintenance run or a buggy job lost everything older
than that.

The standard answers each conflict with erasure (ADR 0005: unreadable within
15 minutes, bytes gone within 24 hours):

- **Snapshots or copies in a second bucket** hold erased records for as long
  as the copy lives. Re-running erasure against every copy multiplies the work
  and the ways it can be missed.
- **Long Iceberg snapshot retention** keeps the old data files that hold
  erased records, which is exactly what maintenance expires after 1 h.
- **S3 versioning with defaults** keeps every deleted Parquet file forever as
  a noncurrent version. Maintenance would "delete" a file and its bytes would
  stay.

## Decision

**Version the lake bucket, and keep noncurrent versions for a restore window
short enough that erasure still finishes within 24 hours.**

- The bucket is versioned (Terraform on AWS; `firehose init` locally, on
  SeaweedFS 4.59, the first version here that supports S3 versioning).
- **Restore window: 20 hours.** Hourly maintenance ends by deleting every
  version that has been noncurrent for longer than the window
  (`firehose.dr.purge_noncurrent`, `LAKE_RESTORE_WINDOW_HOURS`). An erased
  record leaves the current state within about 3 hours (the erasure job within
  15 minutes, then snapshot expiry and orphan removal at the 1 h retention),
  sits as a noncurrent version for 20 hours, and is purged by the next hourly
  run: 24 hours in all.
- **Backstop:** an S3 lifecycle rule expires noncurrent versions after one day
  and removes delete markers with nothing behind them. It is not the
  mechanism: S3 runs lifecycle asynchronously, up to a day late. If
  maintenance fails, Dagster's run-failure sensor alerts (physical erasure is
  then late for other reasons too), and the rule bounds how long.
- **Restore re-applies erasure.** `firehose dr restore TABLE --as-of T` puts
  every object under the table back to its version at T, registers the table
  at that time's metadata file, then re-applies every erasure request applied
  since T (and any pending). A restore never brings back a record that was
  erased after the restore point. `governance.erasure_requests` itself is never
  restored to the past: that would forget requests.
- **Proof covers versions.** `erasure.physical_scan` decodes noncurrent
  versions too, so "no file holds this identifier" includes what versioning
  keeps.
- **Catalog loss:** `firehose dr register` re-registers every table found in
  the bucket at its newest metadata file. Glue is regional and managed; this
  covers a dropped table or a lost catalog database.
- **Dagster state** moves to RDS Postgres on AWS (point-in-time recovery from
  automated backups, Multi-AZ in prod). Locally it stays SQLite on a volume.

## Targets

| Failure | Recovery | RPO | RTO target |
|---|---|---|---|
| A table's files deleted or corrupted | `firehose dr restore` to just before | 0, if noticed within 20 h | 15 min |
| Catalog entries lost | `firehose dr register` | 0 | 15 min |
| A gold table lost | rebuild from silver with dbt | 0 | 30 min |
| Live stream down | Kafka RF 3, `min.insync.replicas=2`; Jetstream ~36 h lookback | 0 | 30 min |
| Dagster state lost (AWS) | RDS point-in-time restore | 5 min | 30 min |
| Region lost | Terraform and Argo CD into a new region; data older than the lookback is lost | lookback | 1 day |

The drill results are in [the runbook](../runbooks/disaster-recovery.md).

## Consequences

- Damage found after more than 20 hours cannot be undone from versions.
  Lengthening the window means shortening something else in the erasure
  chain, or restating the 24 h SLO.
- Storage grows by about one window of churn. Hourly compaction rewrites recent
  partitions, so this is roughly 20 hours of rewritten files, not a copy of the
  lake.
- Cross-region loss is not covered. Replicating the bucket would need the same
  purge in the replica, and the lake is derived data; revisit if the lake
  becomes the only copy of something.
- The pipeline role can read old versions; only Dagster's role can delete
  them, and only through maintenance.
