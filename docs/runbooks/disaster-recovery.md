# Runbook: disaster recovery

Strategy and targets: [ADR 0011](../adr/0011-disaster-recovery.md). The lake
bucket is versioned; anything deleted or overwritten in the last **20 hours**
can be put back. After that, versions are purged so erased data stays erased.

**Act fast.** Every hour, maintenance purges versions older than the window.
If the damage is close to 20 hours old, pause the `maintenance` schedule in
Dagster first, then recover. Turn it back on as soon as you finish: while it
is off, the 24 h physical-erasure SLO is being spent.

Before any recovery, stop writes to the affected table: for bronze, scale the
writer to zero (`kubectl scale deploy/writer --replicas=0`, or `docker compose
stop writer`); for silver and gold, pause the `transform` schedule.

Check the bucket state: `firehose dr status` (expect `"versioning": "Enabled"`).

## A table's files were deleted or corrupted

Symptom: Trino `ICEBERG_MISSING_DATA` or `NoSuchKey` on a table, or wrong data
after a bad job.

1. Find the last good time T: the failing job's start time in Dagster, the
   first error in Grafana, or `SELECT committed_at, operation FROM
   lake.<ns>."<table>$snapshots" ORDER BY 1 DESC` while it still reads.
2. Restore:
   ```bash
   firehose dr restore silver.posts --as-of 2026-12-25T18:00:00Z
   ```
   It prints the objects restored, the metadata file registered, and the rows
   re-erased: every erasure request applied since T is applied again, so the
   restore brings back nothing deleted since T.
   If the table left the catalog too, add `--location warehouse/silver/posts-<suffix>/`
   (list them with `aws s3 ls s3://<bucket>/warehouse/silver/`).
3. Check: `SELECT count(*) FROM lake.silver.posts` reads, and the numbers look
   like T's.
4. Downstream tables were built from the damaged data: rebuild them with
   `dbt build --select silver.posts+ --full-refresh` (or, for incremental
   models, let the next transform catch up if T is recent).
5. Resume writes. Files written after T are now orphans; maintenance removes
   them within the hour.

Never restore `governance.erasure_requests` (the command refuses): it is the
record of what must stay deleted.

## The catalog lost tables

Symptom: `TABLE_NOT_FOUND` for tables whose files are still in the bucket (a
dropped Glue database, a wiped catalog database locally, an accidental
`DROP TABLE` that did not purge).

```bash
firehose dr register                      # bronze, silver, gold, governance
firehose dr register --namespace silver   # one layer
```

Each missing table is registered at its newest metadata file; tables the
catalog still has are left alone. A table dropped *with* purge has no files
left: restore its prefix first (above, with `--location`), then register.

## A gold table was lost

Gold is derived from silver. Rebuild it:

```bash
cd dbt && dbt build --select post_engagement_7d --profiles-dir .
```

For `gold.daily_rollup`, run a partition backfill of the lost days from the
Dagster UI.

## Dagster's state was lost (AWS)

Dagster's runs, events and schedules are in RDS Postgres with automated
backups (7 days, point-in-time).

1. RDS console → the `firehose-<env>-dagster-*` instance → *Restore to point in
   time*, latest restorable time, new identifier.
2. Point `DAGSTER_PG_HOST` in the overlay (`k8s/overlays/aws-<env>`) at the new
   endpoint and sync with Argo CD.
3. Schedules and sensors resume from the restored state. Asset partitions
   materialised after the restore point show as missing: backfill them.

Locally, Dagster's SQLite lives in the `dagster-home` volume; losing it loses run
history only (the lake is unaffected).

## The live stream was down

Kafka is RF 3 with `min.insync.replicas=2` on MSK. After an outage, ingest
resumes from its stored cursor; Jetstream replays about 36 hours. Longer than
that is lost from the source. See the [ingest runbook](ingest.md).

## Drills

`scripts/dr_drill.py` breaks and recovers the Compose stack for real, timing
each recovery. Stop the writer first so counts are stable.

```bash
uv run python scripts/dr_drill.py all --out .scratch/dr-drills.jsonl
```

| Drill | What breaks | Recovery | Measured RTO | RPO |
|---|---|---|---|---|
| `lost-files` | all 215 objects of `silver.posts` (391,037 rows) deleted | `firehose dr restore` | 1.2 s | 0 |
| `lost-catalog` | catalog entries of all 6 `silver` tables dropped (7.1M rows) | `firehose dr register` | 1.1 s | 0 |
| `lost-gold` | `gold.fct_engagement` (2.75M rows) dropped | dbt rebuild from silver | 20.9 s | 0 |

Measured 25 Dec 2026 on the Compose stack (22 CPUs) against the recorded
lake; every drill read back the same row counts. Restore time grows with the
number of objects, not rows: it copies one version per changed object.
Targets in ADR 0011 (15 min for a table, 30 min for gold) leave room for
finding the restore point, which takes longer than the restore.

The first run of `lost-catalog` found two bugs, both fixed: leftover
`*__dbt_tmp` directories from failed dbt runs were registered as tables, and
one table the catalog rejected stopped the rest from being recovered.

Run every quarter, and after any change to maintenance, erasure or the
bucket's configuration. CI runs the same paths on small tables
(`tests/test_dr.py`).
