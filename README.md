# Tidewater

**A streaming lakehouse for the Bluesky firehose.**

[![Tidewater demo video (2 min)](https://img.youtube.com/vi/5Dbkty5fw-Y/maxresdefault.jpg)](https://www.youtube.com/watch?v=5Dbkty5fw-Y)

▶ **[Watch the 2-minute demo on YouTube](https://www.youtube.com/watch?v=5Dbkty5fw-Y)**

Tidewater is a streaming lakehouse for the live Bluesky network. It ingests every public
action (posts, likes, follows, deletes, account takedowns) from the Jetstream
firehose, lands it **exactly once** in Apache Iceberg, models it with dbt on
Trino, and **propagates upstream deletes through every layer**, down to the
bytes on storage, with the latency measured rather than assumed.

The core is not the pipeline shape (Kafka → Iceberg → dbt is common). It is
the guarantees, and the tests that try to break them:

| Claim | Proof |
|---|---|
| Bronze is exactly-once across crashes | [`test_survives_repeated_sigkill`](tests/test_exactly_once.py): 60,000 events arriving live, writer SIGKILLed 5× mid-stream, table equals the topic exactly |
| A stale second writer cannot duplicate data | [`test_zombie_writer_is_fenced`](tests/test_exactly_once.py): two writers read the same partitions; fencing fires (asserted) and the table is still exact |
| A deleted post stops being readable, then stops existing | [`test_erasure`](tests/test_erasure.py): canary post and account go through the real pipeline; after erasure no query returns them **but the bytes are still on storage**; after maintenance no Parquet file in the bucket contains them (every file and every old object version decoded) |
| A lost or damaged table can be put back without undoing erasure | [`test_dr`](tests/test_dr.py): a table's files deleted and its catalog entry dropped, restored to a point in time, and an account erased after that point stays erased; lost catalog entries rebuilt from the bucket |
| Silver matches bronze, and holds nothing erased | dbt tests [`bronze_reconciles_with_silver`](dbt/tests/bronze_reconciles_with_silver.sql), [`no_erased_records_in_silver`](dbt/tests/no_erased_records_in_silver.sql), run on every transform as Dagster asset checks |
| Spark's daily batch agrees with an independent engine | [`reconciles_with_trino`](orchestration/firehose_orchestration/definitions.py): Trino recomputes every group Spark wrote, at the same Iceberg snapshot; first live day: 376 groups, 0 mismatches |
| Real-time output survives a crash exactly once | Flink TaskManager killed and down for an hour: 69 consecutive committed windows afterwards, 0 duplicates, 0 gaps ([ADR 0009](docs/adr/0009-flink-trending.md)) |
| A truncated or recreated topic cannot silently rewrite history | The writer stops with `OffsetRegressionError` (found on the live stack, [runbook](docs/runbooks/writer.md#offset-regression)) |

## Architecture

```mermaid
flowchart LR
  J[Bluesky Jetstream<br/>WebSocket] -->|cursor resume| I[ingest]
  I -->|key = DID| K[(Kafka<br/>jetstream.raw<br/>23 h retention)]
  K --> W[lake writer<br/>contract check]
  K --> F[Flink SQL<br/>trending posts<br/>5 min sliding window]
  F -->|exactly-once| TP[(trending.posts)]
  TP -->|exactly-once| TH[(gold.trending_windows<br/>history)]
  W -->|rejects| D[(jetstream.dlq)]
  W -->|data + offsets<br/>in one commit| B[(bronze.events<br/>Iceberg)]
  subgraph Dagster every 5 min
    B --> S[dbt silver<br/>dedup, current state]
    S --> E[erasure<br/>DELETE in every layer]
    E --> G[dbt gold<br/>aggregates, star schema]
  end
  M[maintenance hourly<br/>OPTIMIZE, expire, orphans] -.-> B & S & G
  subgraph Dagster daily partitions
    S --> X[PySpark rollup<br/>exact counts, pinned snapshot]
    X --> R[Trino reconciliation]
  end
  T[Trino<br/>column masks, RBAC] --- B & S & G
  P[Prometheus + Grafana<br/>9 alerts → runbooks] -.-> I & W & T
```

| Layer | Tech |
|---|---|
| Ingest | Python, `websockets`, idempotent Kafka producer |
| Streaming | Kafka 3.9 (KRaft); MSK on AWS |
| Table format | Apache Iceberg v2, merge-on-read deletes, `day(event_ts)` partitions |
| Catalog / storage | Iceberg REST on Postgres + SeaweedFS locally; Glue + S3 on AWS |
| Query engine | Trino 476 (distributed SQL, `MERGE`, `DELETE`, `OPTIMIZE`) |
| Transform | dbt (incremental keyed merges), Dagster software-defined assets |
| Batch | PySpark 3.5 in local mode, launched by Dagster Pipes (a pod per run on Kubernetes) |
| Real-time | Flink 1.20 SQL: event-time sliding windows, Top-N, transactional Kafka sink |
| Quality | Pydantic envelope contract + DLQ, 32 dbt tests, Dagster asset checks |
| Governance | Trino file-based access control, column masks, erasure with audit table |
| Observability | Prometheus metrics from every service and from the lake itself, Grafana, alert rules with runbooks |
| BI | Superset 6.1: dashboards as code, every query run in Trino as the logged-in user |
| Delivery | Docker (multi-target), GitHub Actions, Kustomize (kind + AWS overlays), Terraform (VPC, EKS, MSK, S3, Glue, IRSA) |

Design and trade-offs: [docs/design.md](docs/design.md) and nine
[ADRs](docs/adr/). Why one orchestrator: [ADR 0010](docs/adr/0010-one-orchestrator.md). Why there is no Flink or Spark: [ADR 0006](docs/adr/0006-processing-engines.md).

## Results

Measured on one machine (22 CPUs, 15 GB RAM) against the live network on
25 Nov 2026. Details and raw output: [docs/benchmarks.md](docs/benchmarks.md).

| | |
|---|---|
| Live volume | 206–248 events/s, ≈ 11 GB raw JSON a day |
| Writer throughput | 24,620 events/s with one writer (≈ 99× live) |
| Bronze correctness | 894,280 of 894,280 events in the load test; 339,875 live rows, 339,875 distinct ids |
| Erasure latency (scheduled, steady state) | p50 151 s, p95 446 s, max 512 s over 16,002 deletes; 0 over the 15 min target |
| Erasure latency (cold start with a 20 min backlog) | 682 deletes, all over target: kept in the table and in the docs |
| Daily batch (PySpark) | 25 Nov: 845,382 events, 128,236 exact distinct accounts in ~27 s; Trino re-derivation 0 mismatches; approx_distinct was 1.3% low |
| Real-time (Flink) | Top 10 posts every minute over 5 min windows; checkpoints ~66 ms; crash + 1 h outage: 0 duplicate or missing windows |
| Compaction | 108 → 3 files, queries 1.2–3.6× faster at 179k rows |
| Recovery drills (real lake, 25 Dec) | 215 deleted files of `silver.posts` restored in 1.2 s; 6 lost silver catalog entries rebuilt in 1.1 s; `gold.fct_engagement` (2.75M rows) rebuilt in 20.9 s; row counts identical |
| Footprint | Whole stack in ≈ 4 GB RAM |

Bugs the tests and the live stack found, all fixed and documented: corrupt
objects from the AWS SDK's default checksums on SeaweedFS; a table-creation
race between writers; a zombie-writer test that passed without exercising
fencing; Kafka data lost on container recreation, followed by a silent offset
rewind; governance tables missing on a fresh cluster; SeaweedFS OOM-killed
under maintenance with no restart policy; the SQLite-backed catalog failing
with `SQLITE_BUSY` under concurrent commits (moved to Postgres, all tables
migrated with `register_table`); after that move, the Postgres-backed catalog
reporting a lost table-creation race as a 500 instead of a 409, which crashed
the second writer; and, in the first recovery drill, leftover dbt temp tables
re-registered as real ones.

## Concepts

The data-engineering ideas this project puts into practice, in plain words,
with where to find each one. A study list as much as a description.

### Streaming and ingestion

| Concept | What it means | Where |
|---|---|---|
| Event streaming (pub/sub) | Producers write events to a log; any number of consumers read them independently | Kafka `jetstream.raw` |
| Partitioning and keys | Events with the same key go to the same partition, so their order is kept | Key = account DID, 6 partitions |
| Consumer groups and rebalancing | Partitions are shared out among the readers of a group, and reassigned when one joins or dies | Lake writer; [benchmarks](docs/benchmarks.md) |
| Offsets and replay | Every event has a position; a reader can rewind and read again | Table-held offsets, Jetstream cursor resume |
| Delivery semantics | At-most-once, at-least-once or exactly-once: what a failure can do to your data | [design.md](docs/design.md#delivery-guarantees-layer-by-layer) |
| Idempotent producer | Retries never create duplicate messages in Kafka | Ingest and DLQ producers |
| Backpressure | When the next stage is slow, stop reading instead of running out of memory | `Ingest._produce` |
| Dead-letter queue (DLQ) | Bad events go aside with a reason instead of stopping the pipeline | `jetstream.dlq` |
| Data contracts | A written rule for what a valid event looks like, enforced in code | `contracts.py` (Pydantic) |
| Schema evolution | Handling new fields and new event types without breaking | Raw JSON payload in bronze, `gold.collections_seen` |

### Correctness

| Concept | What it means | Where |
|---|---|---|
| Exactly-once processing | Each event affects the result once, even across crashes | [ADR 0002](docs/adr/0002-exactly-once-bronze.md) |
| Atomic commit | Data and progress marker saved together, or not at all | One Iceberg commit = data files + Kafka offsets |
| Deduplication and deterministic IDs | The same event always gets the same ID, so copies can be removed | `event_id`, `silver.events` |
| Fencing (zombie writers) | A stale process is stopped from overwriting newer work | Writer fencing check |
| Optimistic concurrency control | Commit, and if someone else committed first, reload and retry | Iceberg commit retries |
| Fail-stop | Stop loudly on an impossible state instead of guessing | `OffsetRegressionError` |
| Reconciliation | Recompute a result independently and compare | dbt tests, Spark vs Trino check |

### Lakehouse and storage

| Concept | What it means | Where |
|---|---|---|
| Lakehouse | Cheap object storage plus database features (transactions, updates, schemas) | Iceberg on S3 / SeaweedFS |
| Medallion architecture | Bronze (raw) → silver (clean, current) → gold (aggregated) layers | `bronze`, `silver`, `gold` schemas |
| Dimensional modelling | Facts at a declared grain, conformed dimensions, slowly changing dimensions | `fct_posts`, `fct_engagement`, `dim_date`, `dim_account` (SCD type 2, dbt snapshot) |
| Data contracts | A model's columns and types are enforced at build time | dbt contracts on every gold model |
| Open table format | Table metadata on top of files so many engines can read and write safely | Apache Iceberg v2 |
| Snapshots and time travel | Every commit is a version you can read later | `FOR VERSION AS OF`, pinned Spark input |
| ACID transactions | Writes are all-or-nothing and isolated from readers | Iceberg commits |
| Hidden partitioning and pruning | Data split by day, and queries skip days they do not need | `day(event_ts)` |
| Merge-on-read deletes | Deletes recorded in small delete files and applied when reading | Erasure `DELETE`s |
| Catalog | The service that knows where each table's current metadata is | Iceberg REST on Postgres, Glue |
| Columnar storage | Data stored by column, compressed: fast scans of a few columns | Parquet + zstd |
| Small-files problem and compaction | Many tiny files slow queries; merging them fixes it | Maintenance `OPTIMIZE`, [benchmarks](docs/benchmarks.md) |
| Snapshot expiry and orphan files | Old versions and unreferenced files must be cleaned up | Maintenance job |
| Disaster recovery (RPO / RTO) | How much data a failure may lose, and how fast service returns | Versioned bucket with a 20 h restore window inside the erasure SLO, `firehose dr`, timed drills ([ADR 0011](docs/adr/0011-disaster-recovery.md)) |
| Retention policies | Data kept only as long as needed | Kafka 23 h, bronze and silver.events 30 days |

### Processing

| Concept | What it means | Where |
|---|---|---|
| ELT | Load raw data first, transform inside the warehouse | Bronze → dbt models |
| Incremental models | Process only new data each run | dbt `merge` models |
| Lookback window | Re-read a margin of recent data so late rows are not missed | `lookback_minutes` ([ADR 0004](docs/adr/0004-incremental-models.md)) |
| Upsert (merge) | Insert new rows and update existing ones by key | Silver models |
| Batch, micro-batch, streaming | Daily jobs, every few minutes, continuously | Spark, Dagster/dbt, Flink |
| Distributed SQL (MPP) | One query split across many workers | Trino |
| Event time vs processing time | When it happened vs when we saw it | Flink uses Jetstream `time_us` |
| Watermarks | "Events up to time T have arrived", so a window can close | Flink job |
| Windowing and Top-N | Aggregations over time slices, then the highest ranked | 5-min sliding windows, top 10 |
| Stateful processing and checkpoints | A stream job keeps state and snapshots it so it can recover | Flink checkpoints |
| Transactional sink (two-phase commit) | Output becomes visible only when the checkpoint completes | Flink Kafka sink, `read_committed` |
| Approximate vs exact counting | HyperLogLog is fast but estimates; exact distinct costs more | `approx_distinct` vs Spark `countDistinct` |
| Idempotent backfills | Rerunning a day replaces it instead of adding a copy | `overwritePartitions()`, Dagster partition backfills |

### Orchestration

| Concept | What it means | Where |
|---|---|---|
| Partitioned assets | One run per day, any range backfilled in one click | Dagster `gold/daily_rollup` |
| Asset-based orchestration | Schedule tables (assets) and their lineage, not just tasks | Dagster asset graph |
| Sensors | Wait for a condition before running | `wait_for_complete_day` |
| Retries with backoff | Try again after failures, waiting longer each time | Dagster retry policies |
| Concurrency limits | Never run two jobs that write the same tables at once | Dagster run queue |

### Data quality and observability

| Concept | What it means | Where |
|---|---|---|
| Data tests | Automatic checks on table contents (unique, not null, valid values) | 32 dbt tests |
| Asset checks | Quality checks attached to a table in the orchestrator | Dagster checks |
| Freshness | How old the newest data is | `firehose_lake_freshness_seconds` |
| SLIs and SLOs | A measured number and the target it must meet | [design.md](docs/design.md#service-levels) |
| Metrics, alerts and runbooks | Measure everything, alert on breaches, document the fix | Prometheus, Grafana, [runbooks](docs/runbooks/) |
| Data observability | Monitoring the data itself, not just the services | `lake-metrics` exporter |

### Governance and security

| Concept | What it means | Where |
|---|---|---|
| Role-based access control (RBAC) | What each user may read or change | Trino rules: `pipeline` vs `analyst` |
| Column masking and pseudonymization | Hide or hash sensitive columns for some users | Post text nulled, DIDs hashed |
| PII classification | Labelling which data is personal | dbt `meta` tags |
| Right to erasure | When a user deletes, their data is removed everywhere | [ADR 0005](docs/adr/0005-erasure.md) |
| Logical vs physical deletion | Not readable any more vs bytes actually gone | Erasure job vs maintenance |
| Audit trail | A record of what was deleted and when | `governance.erasure_requests` |
| Least privilege and workload identity | Each service gets only the permissions it needs, without static keys | IRSA role (Terraform) |
| Encryption at rest and in transit | Data encrypted on disk and on the network | KMS, S3, MSK settings |

### Platform and delivery

| Concept | What it means | Where |
|---|---|---|
| Containerization | Each service packaged with its dependencies | Dockerfiles, Compose |
| Infrastructure as code | Cloud resources defined in files, created by a tool | Terraform |
| Environment overlays | One base config, small changes per environment | Kustomize `kind` and `aws` |
| CI/CD | Every push is linted, tested and built automatically | GitHub Actions |
| Health checks, probes and restart policies | Detect broken services and restart them | Compose healthchecks, k8s probes |
| Resource limits | Cap memory and CPU per service | `mem_limit`, k8s limits |
| Pod security and network policies | Containers run without root powers and only allowed traffic gets in | `restricted` PSS, NetworkPolicies |

### Engineering practice

| Concept | What it means | Where |
|---|---|---|
| Failure injection (chaos testing) | Deliberately crash things to prove recovery works | SIGKILL tests, Flink crash test |
| Benchmarking and headroom | Measure the limit, compare with real load | 24,620 vs ~250 events/s |
| Architecture decision records | Short documents explaining each major choice and trade-off | [docs/adr](docs/adr/) |
| Cost awareness | Design choices that keep the bill small | Single NAT, S3 endpoint, `terraform destroy` |

## Quickstart

Needs Docker (with Compose v2), [uv](https://docs.astral.sh/uv/), ~6 GB free RAM.

```bash
make setup          # Python deps
make up             # build images, start everything; live ingest starts immediately
make status
make daily-batch DAY=2026-12-24   # exact Spark rollup for a day, reconciled with Trino
make up-bi          # optional: Superset, four dashboards from Git (~1.5 GB more)
make up-stream      # optional: Flink + the trending-posts job (~2.5 GB more)
make trending       # latest committed trending window
make gameday SCENARIO=writer-down   # break a service, check its alert fires
make dr-drill DRILL=lost-files      # delete a table's files, restore them, time it
uv run firehose dr status           # bucket versioning and the restore window
```

| UI | URL |
|---|---|
| Dagster (assets, runs, checks) | http://localhost:3000 |
| Grafana (dashboard, anonymous) | http://localhost:3001 |
| Prometheus (alerts) | http://localhost:9090/alerts |
| Alertmanager (routing, silences) | http://localhost:9093 |
| Logs (Loki, via Grafana Explore) | http://localhost:3001/explore |
| Superset (dashboards; admin/admin, or analyst/analyst to see masked data) | http://localhost:8088 |
| Flink | http://localhost:8091 |
| Trino | `docker compose exec trino trino --user pipeline` |

```sql
-- as user "pipeline"
SELECT collection, sum(events) FROM lake.gold.activity_hourly GROUP BY 1 ORDER BY 2 DESC LIMIT 10;
SELECT * FROM lake.gold.erasure_sla_daily;
-- as user "analyst": bronze is denied, silver text is null and DIDs are hashed
SELECT did, text FROM lake.silver.posts LIMIT 5;
```

Tests:

```bash
make test               # unit tests, no services
make test-integration   # crash, fencing and erasure proofs against the real stack
make dbt-build          # models + 32 data tests
make bench              # record 3 min of live traffic, run both benchmarks
```

If Docker Desktop is installed but not running, point Compose at the system
daemon: `export DOCKER_HOST=unix:///var/run/docker.sock`.

## Deploying

**Kubernetes (kind), tested:** `make kind-up` builds the images, loads them
into a kind cluster and applies [`k8s/overlays/kind`](k8s/overlays/kind). Ingest,
writer, the Dagster transform and maintenance jobs, and the Trino access rules
were verified on a fresh cluster. The pipeline pods meet the `restricted` Pod
Security Standard; only the local platform images need `baseline`.

**AWS, not deployed:** [`infra/terraform`](infra/terraform) has one platform
module and three environments (`envs/dev`, `envs/staging`, `envs/prod`, remote
state in S3 created by `bootstrap/`). Each creates a VPC, EKS 1.36, MSK, a
KMS-encrypted S3 bucket, versioned for recovery with noncurrent versions purged
inside the erasure window, Glue databases, RDS Postgres for Dagster, and an
IRSA role per workload; CI validates all of them. The overlays
`k8s/overlays/aws-{dev,staging,prod}` switch the app to MSK, S3 and Glue, and
[Argo CD](k8s/argocd) deploys them: every green build of `main` reaches dev,
and `make promote FROM=dev TO=staging` opens the promotion PR for the next
environment. None of it has run against a real account yet (roadmap phase 2).

## Repository

```
src/firehose/        ingest, writer, contracts, erasure, maintenance, recovery, lake metrics, CLI
dbt/                 silver + gold models, data tests
orchestration/       Dagster asset graph, schedules, asset checks
spark/jobs/          PySpark batch jobs
flink/jobs/          Flink SQL jobs
tests/               unit + integration (exactly-once, fencing, erasure, recovery)
scripts/             benchmarks, game days, recovery drills
infra/               Trino config + access rules, Prometheus alerts, Grafana, Terraform
k8s/                 Kustomize base, platform components, kind and AWS overlays
docs/                design, ADRs, runbooks, benchmarks
```

## Limitations

- **Flink runs one job on a session cluster** with checkpoints on a local
  volume. Production would use the Flink Kubernetes Operator and S3 checkpoints.
- **Writer scale-out is sub-linear** (1.2× from three writers): commits to one
  table serialize, and a single writer is bound by parsing and the Kafka
  consume, not the commit. Not needed at 99× headroom.
- **Local auth is a demo.** Trino has no authentication locally, so the
  `analyst` role is self-declared. Production needs TLS plus OAuth2/password.
- **Reference catalog server.** The local Iceberg REST server (Postgres-backed)
  has no authentication. AWS uses Glue.
- **Dagster storage is SQLite locally**, so one daemon. The AWS overlays use
  RDS Postgres.
- **Recovery reaches back 20 hours.** Damage noticed later cannot be undone
  from object versions, and there is no cross-region copy (ADR 0011).
- **No historical backfill.** The lake starts when ingest starts. A backfill
  from account repositories was built and then dropped: it was not needed, and
  it meant holding more personal data. History that is lost cannot be rebuilt
  from the source beyond Jetstream's ~36 h replay.

## Data handling

The data is public, but it belongs to real people. Raw posts stay inside the
lake: nothing here publishes post text or a dataset, gold tables hold counts
and identifiers only, upstream deletes are honoured in every layer, and Kafka
keeps raw events for 23 h. Recordings for benchmarks go to `.data/`, which is
git-ignored. Tests use fake `did:plc:test…` identifiers.
