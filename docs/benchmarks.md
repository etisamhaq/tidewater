# Benchmarks

Every number here was produced by code in this repo on one machine
(x86_64, 22 CPUs, 15 GB RAM, everything in Docker on the same host). Raw
results are appended to `docs/benchmarks/*.jsonl`; rerun with `make bench`.
Nothing is extrapolated to a cloud cluster.

## Live stream volume

| Sample | Duration | Events | Rate | Raw JSON |
|---|---|---|---|---|
| 25 Nov 2026, us-east instance | 70 s | 14,466 | 206/s | 122 KiB/s (≈ 10.8 GB/day) |
| 25 Nov 2026, recording used below | 180 s | 44,714 | 248/s | 28.5 MB |

Mix in the first sample: likes 64%, posts 12%, reposts 10%, follows 6%, then
blocks, profile updates and dozens of third-party record types (64 distinct
collections in the first two minutes of bronze).

## Writer throughput

`scripts/bench_writer.py`: the 180 s recording replayed 20 times (894,280
events, each copy with distinct ids) into a 6-partition topic, then drained by
K writers into a fresh table. Batches of up to 50,000 rows.

| Writers | Events | Rows in table | Seconds | Events/s | × live rate |
|---|---|---|---|---|---|
| 1 | 894,280 | 894,280 | 36.3 | 24,620 | ≈ 99× |
| 3 | 894,280 | 894,280 | 29.6 | 30,165 | ≈ 122× |

Where the time goes (single writer, measured separately):

| Stage | Throughput |
|---|---|
| Kafka fetch only (no parsing, no commit) | 380,610 events/s |
| Contract validation + bronze row build (pydantic) | 91,301 events/s per core |
| Arrow table build | 528,395 events/s |
| Iceberg commit of 50,000 rows | 0.4 to 0.6 s |

So one writer is bound by its own serial loop (consume, parse, commit, repeat),
not by Kafka. Three writers do not scale linearly: they joined the consumer
group one after another, so each went through two rebalances, and commits to
one table serialize (some took 1.5 s under contention). Fixes if they were ever
needed: cooperative-sticky rebalancing with static membership, and overlapping
the next batch's parsing with the current commit. At ~99× headroom on one
writer, extra replicas are for availability, not throughput.

### The fixes named above, measured (25 Dec 2026)

Same benchmark, same machine, one writer, 894,280 recorded events, A/B on the
same day (Superset and the monitoring stack running, hence lower than above):

| Writer | Runs (events/s) | Kept |
|---|---|---|
| Unchanged | 28,637 · 27,312 | |
| Iceberg commit on a background thread, overlapping the next batch's parsing | 28,619 · 27,262 | no |
| Lag metric read from the fetch cache instead of a broker round trip | 26,901 · 26,827 | no |
| Three writers, cooperative-sticky rebalancing (vs 27,580 eager) | 27,268 | no |

None of them moves throughput, so none was kept: each adds concurrency or
rebalance logic that the exactly-once argument then has to cover. A profile of
one writer (224k events) shows why the first could not help: five Iceberg
commits took 1.3 s in all; the time is in contract validation and row building
(5.3 s, of which 1.7 s re-encoding each record to JSON) and in the Kafka
consume loop. Kept: static membership (`WRITER_INSTANCE_ID`, the pod name on
Kubernetes), so a crashed writer that restarts within the 10 s session timeout
resumes without a group rebalance.

CI now runs this benchmark on synthetic events after the integration tests and
fails below 5,000 events/s for one writer (20x live) or if the table does not
hold every event exactly once.

## Small files and compaction

`scripts/bench_compaction.py`: 178,856 real events written with 2,000-row
batches (what a too-low `WRITER_BATCH_SECONDS` produces), then the same
`OPTIMIZE` the maintenance job runs. Median of 5 runs per query.

| | Data files | Avg file | count by collection | one account's history | hourly distinct actors |
|---|---|---|---|---|---|
| Before | 108 | 0.30 MB | 0.167 s | 0.526 s | 0.566 s |
| After (`OPTIMIZE`, 4.4 s) | 3 | 8.7 MB | 0.143 s | 0.411 s | 0.157 s |
| Speed-up | | | 1.2× | 1.3× | 3.6× |

At this size the effect is real but modest; the full-scan aggregation gains
most. The penalty grows with file count, so the alert watches the count rather
than query time.

## Erasure on live data

`governance.erasure_requests` on the live stack, 25 Nov 2026. Latency is
`applied_at - event_ts`: from Jetstream receiving the delete to the record
being unreadable in every layer.

| Window | Requests | p50 | p95 | Max | > 15 min |
|---|---|---|---|---|---|
| First erasure run, by hand, on deletes that had queued since ingest started ~20 min earlier | 682 | 1,226 s | | 1,271 s | 682 |
| Scheduled every 5 min, 08:45 to 08:57 UTC | 16,002 | 151 s | 446 s | 512 s | 0 |

The first row is a real breach and is kept: it is what happens when the
pipeline starts with a backlog. In steady state the latency is bounded by the
writer's 60 s batch plus the 5-minute schedule plus the run itself (an erasure
run averaged 6.4 s). The steady-state window is short (12 minutes); a
multi-hour measurement is still to do.

Physical erasure is verified by `tests/test_erasure.py`, which decodes every
Parquet file in the bucket before and after maintenance.

## Footprint

Whole compose stack, idle-to-steady (from `docker stats`): about 4 GB, of
which Trino 1.8 GB, Kafka 0.4 GB, Dagster 0.6 GB, the three Python services
0.3 GB.
