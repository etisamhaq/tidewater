# 0005: Delete propagation with two service levels

**Status:** accepted

## Context
Users delete posts, unlike, unfollow and delete accounts. A lake that keeps
that data after the user removed it is a liability, and "we run DELETE" is not
erasure in Iceberg: the old data file and every earlier snapshot still hold the
bytes.

## Decision
**Policy.** A record delete erases that record. An account whose status becomes
`deleted` or `takendown` has all of its content erased. `deactivated` and
`suspended` are reversible and are only hidden: a Trino row filter removes those
accounts' rows for analysts, based on their status in `silver.accounts`
(`infra/trino/build_rules.py`). Delete
and account events are kept: they hold identifiers only and are the audit trail.

**Logical erasure, < 15 min.** The erasure step runs inside every transform
(after silver, before gold): detect new delete events into
`governance.erasure_requests`, freeze the pending set, `DELETE` matching rows
from bronze, silver and gold, then stamp `applied_at`. Requests applied in the
last 2 hours are swept again, because an ingest rewind can re-deliver a create.

**Physical erasure, < 24 h.** Hourly maintenance runs `OPTIMIZE` (rewrites
files with their deletes applied), `expire_snapshots` and `remove_orphan_files`.
Trino's minimum retention for both is 1 h in production (the default of 7 days
would keep erased data reachable by time travel for a week). Kafka's raw,
dead-letter and trending topics keep 23 h with hourly segments.

*Amended by [ADR 0011](0011-disaster-recovery.md) (December 2026):* the bucket
is now versioned for disaster recovery. Maintenance deletes noncurrent versions
older than a 20 h restore window, so erased files still leave within 24 h, and
`physical_scan` decodes noncurrent versions too. Before that, the bucket was
unversioned because noncurrent versions would have kept erased files.

## Evidence
- `tests/test_erasure.py` writes a canary post and a canary account through the
  real pipeline, deletes them upstream, and asserts: readable before; not
  readable after erasure *but still present on storage*; and after maintenance,
  absent from every Parquet file in the bucket (each file decoded, not grepped).
- First live run: 682 requests, 414 rows removed across 6 tables in 6.9 s.
- Live latency is reported in [benchmarks](../benchmarks.md#erasure-on-live-data).

## Consequences
- Erasure deletes scan bronze; a 30-day bronze retention bounds that cost.
- Locally Trino's minimum retention is 0 s so the test can run maintenance
  immediately. That is unsafe with a live writer (orphan removal could delete
  uploaded-but-uncommitted files), so it is local-only and documented in the config.
