# Tidewater

**A streaming lakehouse for the Bluesky firehose.**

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
| A deleted post stops being readable, then stops existing | [`test_erasure`](tests/test_erasure.py): canary post and account go through the real pipeline; after erasure no query returns them **but the bytes are still on storage**; after maintenance no Parquet file in the bucket contains them (every file decoded) |
| Silver matches bronze, and holds nothing erased | dbt tests [`bronze_reconciles_with_silver`](dbt/tests/bronze_reconciles_with_silver.sql), [`no_erased_records_in_silver`](dbt/tests/no_erased_records_in_silver.sql), run on every transform as Dagster asset checks |
| Spark's daily batch agrees with an independent engine | [`reconcile_with_trino`](airflow/dags/daily_batch.py): Trino recomputes every group Spark wrote, at the same Iceberg snapshot; first live day: 376 groups, 0 mismatches |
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
  W -->|rejects| D[(jetstream.dlq)]
  W -->|data + offsets<br/>in one commit| B[(bronze.events<br/>Iceberg)]
  subgraph Dagster every 5 min
    B --> S[dbt silver<br/>dedup, current state]
    S --> E[erasure<br/>DELETE in every layer]
    E --> G[dbt gold<br/>aggregates]
  end
  M[maintenance hourly<br/>OPTIMIZE, expire, orphans] -.-> B & S & G
  subgraph Airflow daily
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
| Batch | PySpark 3.5 on a Spark standalone cluster, orchestrated by Airflow 2.10 |
| Real-time | Flink 1.20 SQL: event-time sliding windows, Top-N, transactional Kafka sink |
| Quality | Pydantic envelope contract + DLQ, 32 dbt tests, Dagster asset checks |
| Governance | Trino file-based access control, column masks, erasure with audit table |
| Observability | Prometheus metrics from every service and from the lake itself, Grafana, alert rules with runbooks |
| Delivery | Docker (multi-target), GitHub Actions, Kustomize (kind + AWS overlays), Terraform (VPC, EKS, MSK, S3, Glue, IRSA) |

Design and trade-offs: [docs/design.md](docs/design.md) and nine
[ADRs](docs/adr/). Why both Airflow and Dagster: [ADR 0008](docs/adr/0008-airflow-and-spark.md). Why there is no Flink or Spark: [ADR 0006](docs/adr/0006-processing-engines.md).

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
| Footprint | Whole stack in ≈ 4 GB RAM |

Bugs the tests and the live stack found, all fixed and documented: corrupt
objects from the AWS SDK's default checksums on SeaweedFS; a table-creation
race between writers; a zombie-writer test that passed without exercising
fencing; Kafka data lost on container recreation, followed by a silent offset
rewind; governance tables missing on a fresh cluster; SeaweedFS OOM-killed
under maintenance with no restart policy; the SQLite-backed catalog failing
with `SQLITE_BUSY` under concurrent commits (moved to Postgres, all tables
migrated with `register_table`).

## Quickstart

Needs Docker (with Compose v2), [uv](https://docs.astral.sh/uv/), ~6 GB free RAM.

```bash
make setup          # Python deps
make up             # build images, start everything; live ingest starts immediately
make status
make up-batch       # optional: Spark cluster + Airflow for the daily batch (~3 GB more)
make up-stream      # optional: Flink + the trending-posts job (~2.5 GB more)
make trending       # latest committed trending window
```

| UI | URL |
|---|---|
| Dagster (assets, runs, checks) | http://localhost:3000 |
| Grafana (dashboard, anonymous) | http://localhost:3001 |
| Prometheus (alerts) | http://localhost:9090/alerts |
| Airflow (daily batch, admin/admin) | http://localhost:8088 |
| Spark master | http://localhost:8090 |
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
make test-dags          # every Airflow DAG imports in the real image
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

**AWS, not deployed:** [`infra/terraform`](infra/terraform) (validated with
`terraform validate`) creates a VPC, EKS, MSK, a KMS-encrypted unversioned S3
bucket (versioning would keep erased files), Glue databases and an IRSA role.
[`k8s/overlays/aws`](k8s/overlays/aws) switches the app to MSK, S3 and Glue.
It renders in CI but has never run against a real account.

## Repository

```
src/firehose/        ingest, writer, contracts, erasure, maintenance, lake metrics, CLI
dbt/                 silver + gold models, data tests
orchestration/       Dagster asset graph, schedules, asset checks
spark/jobs/          PySpark batch jobs
airflow/dags/        Airflow DAGs
flink/jobs/          Flink SQL jobs
tests/               unit + integration (exactly-once, fencing, erasure)
scripts/             writer and compaction benchmarks
infra/               Trino config + access rules, Prometheus alerts, Grafana, Terraform
k8s/                 Kustomize base, platform components, kind and AWS overlays
docs/                design, ADRs, runbooks, benchmarks
```

## Limitations

- **Flink runs one job on a session cluster** with checkpoints on a local
  volume. Production would use the Flink Kubernetes Operator and S3 checkpoints.
- **Writer scale-out is sub-linear** (1.2× from three writers): commits to one
  table serialize and eager rebalances stall joiners. Not needed at 99× headroom.
- **Local auth is a demo.** Trino has no authentication locally, so the
  `analyst` role is self-declared. Production needs TLS plus OAuth2/password.
- **Reference catalog server.** The local Iceberg REST server (Postgres-backed)
  has no authentication. AWS uses Glue.
- **Dagster storage is SQLite**, so one daemon. Production would use Postgres.
- **No historical backfill.** The lake starts when ingest starts; Jetstream's
  replay archive could fill history, but it is not wired up.

## Data handling

The data is public, but it belongs to real people. Raw posts stay inside the
lake: nothing here publishes post text or a dataset, gold tables hold counts
and identifiers only, upstream deletes are honoured in every layer, and Kafka
keeps raw events for 23 h. Recordings for benchmarks go to `.data/`, which is
git-ignored. Tests use fake `did:plc:test…` identifiers.
