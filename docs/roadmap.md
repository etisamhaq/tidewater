# Assessment and enterprise roadmap

Written 25 Dec 2026. Scope: every tracked file in the repo (≈7,000 lines of
source, config, infrastructure and docs). Lint and the unit suite were run (all
pass); the Docker stack was not running, so nothing below was re-measured live.
Findings marked **verified** were traced through the code; **inferred** ones
follow from the code and the tools' documented behaviour but were not reproduced.

---

## 1. Summary

Tidewater is unusually strong where most portfolio pipelines are weakest: its
correctness claims (exactly-once bronze, fencing, delete propagation to the
bytes on disk, cross-engine reconciliation) are each backed by a test that
tries to break them, and the trade-offs are written down in nine ADRs.

What keeps it from being enterprise-grade is everything *around* that core:

1. **It has never run anywhere but one machine.** The AWS path is rendered and
   validated, never applied; the Kubernetes path covers only half the services.
2. **A few latent defects** would surface only after weeks of operation or in
   a failure the tests do not cover (section 3.1). Two of them are on the
   critical path of the project's headline guarantees.
3. **No security boundary.** No authentication on Trino, Kafka, the catalog,
   Grafana or Airflow; masking that is reversible; one IAM role for everything.
4. **Alerting goes nowhere**, and the most important alerts cannot fire when a
   service is dead rather than slow.
5. **No disaster-recovery story**, and the obvious ones (bucket versioning,
   cross-region replication) conflict with the erasure guarantee, so it needs
   design, not a checkbox.
6. **Too many engines for the load.** Python writer, Trino, Spark, Flink,
   Dagster *and* Airflow for ~250 events/s. Enterprise practice is fewer moving
   parts with a reason for each, not more.

The roadmap therefore does **not** add a warehouse, a second table format, a
schema registry or another orchestrator. It fixes the defects, puts the existing
design into a real cloud environment with proper security, delivery and
operations, consolidates where the stack is redundant, and adds one feature that
makes the scale story honest: a historical backfill, which also turns out to be
the disaster-recovery mechanism.

---

## 2. What is already enterprise-grade (keep it)

| Area | Evidence |
|---|---|
| Exactly-once ingestion into Iceberg | Offsets committed in the same Iceberg transaction as the data, fencing, fail-stop on offset regression (`writer.py`, ADR 0002); SIGKILL and zombie tests |
| Delete propagation with two measured SLOs | Logical < 15 min, physical < 24 h; test decodes every Parquet file (`erasure.py`, `test_erasure.py`) |
| Data contracts and DLQ | Narrow Pydantic envelope, raw payload kept, rejects with reasons (`contracts.py`) |
| Incremental ELT that is correct under late commits | Keyed merges over a lookback window (ADR 0004) |
| Reproducible batch | Snapshot-pinned Spark input, idempotent partition overwrite, independent re-derivation in Trino |
| Exactly-once streaming output | Flink transactional sink, crash test with audit |
| Operational documentation | SLO table, failure-mode table, nine ADRs, a runbook per alert, benchmarks with raw data |
| Container hygiene | Non-root images, `restricted` Pod Security, read-only root FS, NetworkPolicies, pinned versions, frozen lockfile |

These are the parts to protect while changing everything else: every phase
below keeps the existing proofs green in CI.

---

## 3. Findings

Severity: **S1** breaks a stated guarantee, **S2** a production blocker,
**S3** a weakness worth fixing, **S4** polish.

### 3.1 Correctness defects

| # | Sev | Finding | Where |
|---|---|---|---|
| F1 | S1 | **Silent data loss if the writer is down longer than Kafka retention (23 h).** The regression check only catches a stored offset *above* the topic's end. A stored offset *below* the low watermark (data already expired) makes librdkafka apply `auto.offset.reset=earliest`, the writer jumps forward, and the gap is committed as if nothing happened. Fix: on assignment also compare against the low watermark, and assert that the first message on each partition has exactly the expected offset. *Verified (code path); not reproduced.* | `writer.py:85`, `:103-111`, `:139-145` |
| F2 | S1 | **The reconciliation test starts failing once bronze retention kicks in (day 31), and takes gold, and probably erasure, down with it.** Maintenance deletes bronze older than 30 days; `silver.events` is never pruned, so `bronze_reconciles_with_silver` reports every older event as `not_in_bronze`. It has `ERROR` severity and depends on `silver.events`, so `dbt build` skips downstream gold models. Because Dagster runs silver → erasure → gold as separate steps, a failed silver step most likely also skips erasure, breaking the 15-minute SLO. Live data started 25 Nov, so a stack left running hits this now. Fix: bound the test to the bronze retention window and add an explicit silver retention policy. *Dependency and severity verified from the dbt manifest; the effect on erasure is inferred.* | `dbt/tests/bronze_reconciles_with_silver.sql`, `maintenance.py:54-59` |
| F3 | S1 | **Raw events outlive the 24 h physical-erasure target in the DLQ.** `jetstream.dlq` holds full raw messages for 14 days, and erasure never looks there. Fix: 23 h retention like the raw topic, or store only offset + reason in the DLQ and keep the bytes elsewhere under erasure. *Verified.* | `cli.py:70-75` |
| F4 | S1 | **"Hidden" accounts are not hidden.** ADR 0005 says content of `deactivated`/`suspended` accounts is hidden via `silver.accounts`; nothing in dbt, Trino rules or views references that table, so the content stays visible in silver and gold. *Verified.* | ADR 0005, `dbt/models` |
| F5 | S2 | **Pseudonymisation is reversible.** Analyst-facing DIDs are masked with unsalted SHA-256. DIDs are public, so anyone can hash a list of known DIDs and join. Fix: keyed HMAC with a secret held outside the rules file, or a surrogate-key mapping table. *Verified.* | `infra/trino/etc/rules.json` |
| F6 | S2 | **Masking is inconsistent.** `silver.posts.uri` is nulled for analysts, but `gold.post_engagement_7d.post_uri` (which embeds the author's DID) is readable in full. *Verified.* | `rules.json`, `gold/post_engagement_7d.sql` |
| F7 | S2 | **Dead services do not alert.** `WriterStalled` and `IngestDisconnected` are computed from the service's own metrics. If the pod is gone, the series goes stale and the expression returns nothing, so the alert cannot fire. There are no `up == 0` or `absent()` rules, and no Alertmanager, so even firing alerts reach no one. *Verified.* | `infra/prometheus/alerts.yml`, `prometheus.yml` |
| F8 | S3 | **Reconciliation cannot be re-run after an hour.** It time-travels to the snapshot Spark read; hourly maintenance expires snapshots older than 1 h. Clearing the task later fails with a missing snapshot. Fix: tag the snapshot with a short `max-ref-age`, or re-run Spark and reconciliation together. *Inferred.* | `reconcile.py:53`, `maintenance.py:67` |
| F9 | S3 | Spark picks the *most recently committed* snapshot, not the table's *current* snapshot; after a rollback these differ. | `spark/jobs/daily_rollup.py:139-148` |
| F10 | S3 | Snapshots of `gold.daily_rollup`, `governance.erasure_runs` and `governance._erasure_batch` are never expired; the last holds identifiers of deleted records. | `maintenance.py:22-34` |
| F11 | — | *Withdrawn after review.* The writer PDB (`maxUnavailable: 1`) is moot with the one local replica and correct with the AWS overlay's two; a stricter PDB would block node drains. | `k8s/base/writer.yaml` |
| F12 | S1 | **Silver could not recover from an outage.** Found while fixing the others: after a transform outage, the next run merged the whole backlog in one query per model, exceeded Trino's memory, and failed the same way on every retry (2.9M rows, about three hours of traffic, was enough). Erasure runs after silver, so its SLO went with it. Fixed with row-bounded batches, bounds inlined so Trino prunes files, the lookback skipped while catching up, and `make catch-up`; the real 2.9M-row backlog then drained in under 4 minutes (ADR 0004 revision). *Verified on the live stack.* | `dbt/macros/incremental.sql` |
| F13 | S2 | **Trino's memory settings could crash it.** 700 MB per query on a 1.4 GB heap with several concurrent queries: two dbt models exhausted the heap and the JVM exited, killing every running query. Thread pools were also sized from the host's 22 cores, so ~44 parallel scans of JSON payloads used 360 MB on their own. Fixed: 450 MB per query with heap headroom, threads sized to the heap. *Verified on the live stack.* | `infra/trino/etc/config.properties` |
| F14 | S2 | **Two data tests grew with the lake until they stopped finishing.** `no_erased_records_in_silver` joined on `record match OR account match`, which Trino cannot hash-join: it compared every record with every request and ran over 10 minutes on a month of data (now two equi-joins, 30 s). `bronze_reconciles_with_silver` compared all ~4M ids every 5 minutes and ran out of memory (now a 2-hour window below silver's watermark, 7 s; a full sweep belongs in a daily per-partition job). A one-off full comparison after the fixes: 3,787,695 ids in bronze, the same in silver, no duplicates. *Verified on the live stack.* | `dbt/tests/` |

### 3.2 Architecture and pipeline design

- **Engine sprawl.** Six runtimes (Python writer, Trino, Spark, Flink, Dagster,
  Airflow) for ~250 events/s, with two orchestrators by design (ADR 0008). Each
  is defensible alone; together they double the operational surface, the
  upgrade work and the security perimeter. Spark processes one day (~850k rows)
  in 27 s, which Trino could do with exact `count(DISTINCT)` in seconds; Spark
  is only justified by data that does not fit Trino comfortably, which the
  live stream never produces.
- **No historical backfill.** The lake only knows what it saw. This is also
  why nothing ever exercises distributed processing at a scale that needs it.
- **Single-table write path.** Commits to `bronze.events` serialise (1.2× from
  three writers). Fine at 99× headroom, but a backfill or a 10× traffic spike
  would want a separate backfill table or branch, not more writers.
- **No consumption layer.** Nothing shows the data being used by someone who
  is not an engineer at a SQL prompt: no BI tool, no dashboards on the gold
  tables (Grafana shows pipeline health, not the data), no API. The design
  lists serving an application as a non-goal, which is right, but analysts
  still need a governed way in.
- **No environments.** One `local` dbt target, one Compose project, one AWS
  overlay with `REPLACE_WITH_…` placeholders. No dev/staging/prod separation,
  no promotion.

### 3.3 Data modelling and ELT

- Silver is current-state and good. Gold is a handful of aggregate tables with
  no dimensional model: no conformed dimensions, no facts at a declared grain,
  no account history.
- No dbt model contracts (`contract: enforced`), no versioned models, no dbt
  unit tests, no exposures, no generated docs. Breaking a column that a
  consumer uses is caught by nobody.
- Full rebuilds every 5 minutes (`language_daily` over 30 days,
  `post_engagement_7d` over 7 days). Fine now; linear in data volume.
- **No retention policy beyond bronze.** Silver and gold keep identifiers and
  post text forever (until deleted upstream). The governance story is about
  deletes, not about storage limitation.

### 3.4 Governance and security

| Gap | Today |
|---|---|
| Authentication | None on Trino, Kafka, Iceberg REST catalog; Grafana anonymous; Airflow `admin/admin` |
| Encryption in transit | Plaintext everywhere locally; MSK set to `TLS_PLAINTEXT` |
| Authorisation | Trino file rules keyed on a self-declared user name; one IRSA role shared by every pod, including Trino and Dagster |
| Secrets | Literals in Compose and Kustomize `secretGenerator`; no secret store |
| Masking | Reversible (F5), inconsistent (F6) |
| Lineage and catalogue | Dagster asset graph only; no column lineage, no business glossary, no ownership beyond a `meta` tag |
| Audit | Erasure is audited; data *access* is not (no Trino query log retained) |
| Supply chain | No image scanning, SBOM, signing, dependency audit or secret scanning in CI |

### 3.5 Reliability and observability

- Alerts with no receiver; liveness gaps (F7).
- Only the three Python services are scraped. Kafka, Trino, Flink, Spark,
  Dagster, Airflow, Postgres and the object store expose nothing to Prometheus.
- No log aggregation (JSON logs exist; nothing collects them), no tracing.
- Data observability covers freshness, file counts and erasure backlog; it does
  not cover volume anomalies, null-rate drift, or new collections appearing.
- No error budget or burn-rate alerting, although the SLOs are already defined.
- **No disaster recovery.** Unversioned bucket (correctly, for erasure), no
  catalog backup procedure, no RPO/RTO, no restore drill. Dagster state is
  SQLite on one PVC.

### 3.6 Infrastructure, Kubernetes and CI/CD

- Terraform: no remote state backend, one environment, EKS API public, EKS 1.31
  (past the end of AWS extended support, about late November 2026), MSK
  plaintext, no budget alarms.
- Kubernetes covers ingest, writer, lake-metrics, Dagster and the local
  platform. Airflow, Spark, Flink, Prometheus and Grafana exist only in Compose.
- No GitOps or CD: images are pushed to GHCR on `main`, nothing deploys them.
  Only two of five images are published.
- Dagster runs every job inside the daemon pod (no `K8sRunLauncher`), so one
  bad run can starve the scheduler.
- CI is solid on tests (unit, integration with the real stack, dbt build, DAG
  import, manifest rendering) but has no security gates, no slim dbt CI, and
  integration tests take the whole stack every time.

### 3.7 Testing

- 13 unit tests cover the contract only. The writer's protocol, erasure SQL
  generation, the Spark `rollup()` function and the Flink SQL have no unit
  tests; they are covered by the (excellent but slow) integration tests or not
  at all (Flink, Spark).
- No coverage measurement, no performance regression check, no tests of the
  Trino access rules (that `analyst` really cannot read bronze).

### 3.8 Performance and scalability

- **Erasure scans all of bronze every 5 minutes.** The `DELETE … WHERE uri IN
  (…)` cannot prune partitions (a deleted record can be any day old), and the
  2-hour re-sweep means the batch is never empty. At the live rate that is
  ~600M rows (30 days) per run once retention is full. ADR 0005 acknowledges
  the cost but nothing bounds it. Fix: look up the record's `event_day` in
  silver (which has it) and add day predicates, and bucket bronze by `did` so
  account erasure prunes too.
- Hourly `OPTIMIZE` runs over whole tables; it should target recent partitions
  and partitions that received deletes.
- The single Trino node (1.4 GB heap) serves dbt, erasure, maintenance,
  lake-metrics and analysts at once; there is no resource-group isolation.

### 3.9 Version and lifecycle debt

| Component | Pinned | Note |
|---|---|---|
| Airflow | 2.10.5 | Airflow 2.x reached end of life on 22 Apr 2026: no more security fixes |
| EKS | 1.31 | Past extended support; AWS force-upgrades control planes |
| MSK / local Kafka | 3.8.x / 3.9.1 | Versions differ between environments; plan the move to 4.x (KRaft-only) |
| Spark | 3.5.4 | Pinned by Airflow 2's constraints; unpinned once Airflow goes |

---

## 4. Target architecture

### Principles

1. **One reason per technology.** Every component must do something no other
   component in the stack already does.
2. **Every guarantee keeps its proof.** A change that touches the write path,
   erasure or reconciliation keeps or extends the test that proves it.
3. **Environments are code.** dev, staging and prod come from the same modules
   and overlays with different values; nothing is configured by hand.
4. **Erasure is in scope for every copy.** Backups, replicas, DLQs, logs and
   derived topics included.

### Technology decisions

| Keep | Why |
|---|---|
| Kafka (MSK in cloud) | Durable buffer and fan-out to the writer and Flink |
| Python writer | Owns the exactly-once protocol explicitly; 99× headroom |
| Iceberg + Glue + S3 | Open format; Glue is the managed catalog with IAM |
| Trino | The warehouse: SQL, MERGE/DELETE, maintenance, access control |
| dbt | ELT, tests, docs, contracts |
| Dagster | Single orchestrator (see decision D1) |
| Flink | The only true stream processor in the stack; production via the operator |
| Prometheus / Grafana | Already integrated; extend, do not replace |
| Terraform, Kustomize, GitHub Actions | Already in place |

| Add | Why (and nothing more) |
|---|---|
| Argo CD | GitOps deployment; today nothing deploys the built images |
| External Secrets Operator + AWS Secrets Manager | Secrets out of Git, rotated |
| Alertmanager, kube-prometheus-stack, Loki | Alerts that reach someone; metrics for every component; logs |
| Flink Kubernetes Operator | Application mode, S3 checkpoints, savepoint upgrades |
| Spark Operator, only if backfill needs Spark (D2) | Runs the backfill on Kubernetes, no standalone cluster |
| OPA authorizer for Trino | Policy as code with tests; replaces the self-declared user model alongside OIDC |
| OIDC (Cognito or the org IdP) | Real identities for Trino, Grafana, Dagster, Argo CD |
| Trivy, gitleaks, pip-audit, cosign | Supply-chain gates in CI |
| Apache Superset | The consumption layer: dashboards and SQL exploration on gold, querying Trino *as the logged-in user* so masks and row filters apply per person |

| Avoid | Why |
|---|---|
| Snowflake / BigQuery / Databricks / Redshift | Trino + Iceberg already is the warehouse; a second copy doubles erasure scope |
| Delta Lake, Hudi | One table format |
| Schema Registry, Avro/Protobuf on the raw topic | The source is JSON from a third party; the contract check is the right boundary |
| Kafka Connect, Airbyte, Fivetran, NiFi | One source, already handled with exactly-once semantics |
| Great Expectations / Soda alongside dbt tests | dbt tests + Dagster checks cover it; one quality framework |
| Service mesh | NetworkPolicies + TLS on each client are enough here |
| DataHub / OpenMetadata (until there are several teams) | dbt docs + Dagster catalog + OpenLineage events cover a single-team platform |
| Keeping both Airflow and Dagster | See D1 |
| A custom web frontend, or a second BI tool (Metabase, Streamlit) | Superset covers dashboards and exploration; a bespoke app adds code without showing more data engineering |

### Target picture

```
 Jetstream ──▶ ingest ──▶ MSK (TLS + IAM) ──▶ writer ──▶ S3 / Iceberg / Glue
                              │                   └─▶ DLQ (23 h, offsets + reason)
                              └─▶ Flink (operator, S3 checkpoints) ──▶ trending (topic + Iceberg)
 Repo backfill (Spark on k8s) ──▶ bronze_backfill ──▶ merged into silver
 Dagster (Postgres, K8sRunLauncher): silver → erasure → gold → daily exact rollup → reconcile
 Trino (coordinator + autoscaled workers, OIDC, OPA, resource groups) ◀── Superset (OIDC, user impersonation)
 Argo CD (dev → staging → prod) · External Secrets · kube-prometheus-stack + Alertmanager + Loki
```

---

## 5. Roadmap

Each phase lists what to build, the technology, and the exit criteria that
define "done". Durations assume one engineer working part time and are rough.

### Phase 0: Fix the defects (1 week)

Make the existing guarantees true before building on them.

| Task | Fixes |
|---|---|
| Writer: low-watermark check on assignment; first-offset continuity check per partition; new metric + alert `firehose_writer_offset_gaps_total`; integration test that expires data under a stopped writer | F1 |
| Bound `bronze_reconciles_with_silver` to the bronze retention window; define and implement silver retention; make the test `warn` for the shrinking edge only | F2 |
| DLQ: 23 h retention (or offsets + reason only), set on existing topics by `init` | F3 |
| Either hide deactivated/suspended accounts (a filtering view or Trino row filter for analysts) or correct ADR 0005; pick one and test it | F4 |
| Masking: HMAC with a secret; mask `post_uri` in gold for analysts; a test per masked column | F5, F6 |
| `up == 0` and `absent()` alerts for every service; Alertmanager with one real receiver | F7 |
| Snapshot tag for reconciliation, current-snapshot lookup in Spark, complete maintenance table list | F8–F10 |
| Bounded silver batches and `make catch-up`; safe Trino memory and thread settings; data tests that scale | F12–F14 |

**Exit:** every finding in 3.1 closed with a test or a corrected document.

### Phase 1: Delivery foundations (2 weeks)

- **Environments:** Terraform restructured into `modules/` and
  `envs/{dev,staging,prod}`, S3 + DynamoDB remote state; Kustomize overlays
  `aws-dev`, `aws-staging`, `aws-prod`; dbt targets `dev` (per-developer
  schemas), `ci`, `prod`.
- **CI:** split into fast (lint, unit, dbt parse, policy tests, under 5 min) and
  full (integration) lanes; dbt slim CI (`state:modified+` against the prod
  manifest); coverage reported; Trivy image scan, gitleaks, pip-audit, SBOM
  (Syft), cosign signing; all five images published.
- **CD:** Argo CD app-of-apps; image tags promoted by PR from dev → staging →
  prod; Argo CD health checks gate promotion.
- **Lifecycle:** upgrade EKS to a supported version; decide D1 before touching
  Airflow.

**Exit:** a merged PR reaches dev automatically and prod by an approved
promotion PR; a vulnerable base image fails CI.

**Status (Dec 2026): done in the repository, except where noted.**
Terraform is one module and three environments with S3 remote state; locking
uses S3's native lock file (Terraform 1.10+) rather than a DynamoDB table, one
fewer resource for the same guarantee. EKS moved to 1.36 with AL2023 nodes
(Amazon Linux 2 AMIs stop at 1.32); prod's EKS API is private. CI fails on a
committed secret (gitleaks), a vulnerable Python dependency (pip-audit: the
first run found 14, fixed by upgrading Dagster to 1.13, dbt-core to 1.12 and
pytest to 9), or a fixable HIGH/CRITICAL vulnerability in the images built from
our code (Trivy); all five images get an SBOM and, on `main`, a keyless cosign
signature with the SBOM attested. Unit coverage is reported. Argo CD app of
apps per environment; CI commits dev's image tags after every green `main`;
`make promote` opens the staging and prod PRs and refuses unless Argo CD shows
the source environment synced and healthy on those tags; CODEOWNERS guards prod.
dbt has `local`, `ci`, `dev` (per-developer schemas) and `prod` targets.
*Not yet:* dbt slim CI needs a prod manifest to compare against, so it waits
for phase 2; the exit criterion "reaches dev" is wired but unproven until a
cluster exists. Images built on third-party bases (catalog, Flink, Airflow) are
scanned and reported, not gated: their fixes are upstream version bumps, and
Airflow's depends on decision D1.

### Phase 2: Real cloud deployment (3 weeks)

- Apply Terraform to a real AWS account (dev first). Private EKS endpoint,
  managed node groups plus Karpenter for spot capacity in batch jobs.
- MSK with TLS and IAM auth; client `security.protocol=SASL_SSL` with
  `AWS_MSK_IAM`; ingest and writer get separate IAM roles from Trino and Dagster
  (least privilege per workload).
- Glue + S3 catalog; migrate local tables with the `register_table` procedure
  already used once (ADR 0001).
- Dagster via Helm: Postgres on RDS, `K8sRunLauncher` (one pod per run),
  run monitoring.
- Trino: coordinator + worker Deployment with HPA (or KEDA on queued queries),
  resource groups separating pipeline, maintenance and analyst workloads.
- Flink Kubernetes Operator: application mode, checkpoints and savepoints on
  S3, upgrade by savepoint.
- External Secrets Operator for every credential.
- **Superset** (consumption layer) via its Helm chart: metadata database on
  the same RDS instance as Dagster (separate database), Redis for caching and
  async queries, a Trino connection pointed at gold. Dashboards stored as code
  (exported YAML in `infra/superset/`, imported by a CI/CD step), like the
  Grafana dashboard:
  - *Network activity*: `gold.activity_hourly`, `language_daily`, `collections_seen`
  - *Engagement*: `post_engagement_7d`, later `fct_engagement` (Phase 4)
  - *Governance*: `erasure_sla_daily`, so the erasure SLO is visible to
    non-engineers
  - *Daily exact figures*: `daily_rollup` next to the approximate counts
  Locally: a `superset` service under a Compose profile `bi`, with a
  `make up-bi` target.

**Exit:** the full pipeline runs in AWS dev for 7 days with the integration
proofs re-run there (SIGKILL, fencing, erasure against S3), the four
Superset dashboards are deployed from Git, and the measured cost is recorded
in `docs/benchmarks.md`.

### Phase 3: Security and governance (2–3 weeks)

- OIDC for Trino (TLS + OAuth2), Grafana, Superset, Dagster (via an auth
  proxy), Argo CD.
- **Superset per-user access:** enable user impersonation on the Trino
  connection, so every query runs as the logged-in person and Trino's OPA
  policies (masks, row filters, schema denials) decide what each user sees.
  Superset's own roles control only which dashboards someone can open, never
  which data. A CI test logs in as an analyst and a pipeline user and asserts
  that the same chart returns masked versus unmasked values.
- Superset caches query results in Redis: cache TTL kept well under the
  15-minute logical-erasure target, so an erased record cannot be served from
  cache after it is gone from the lake.
- Trino OPA authorizer: today's rules translated to Rego with unit tests
  (`analyst` denied bronze, masks applied, row filters for hidden accounts).
- Retention policy per layer written down and enforced: Kafka 23 h, bronze 30 d,
  silver N days for content, gold aggregates indefinitely (no identifiers).
- Trino query event logging to S3 (who read what) with its own retention.
- OpenLineage events from Dagster, Spark and Flink, so column lineage is
  available without adding a catalogue product.
- PII classification in dbt `meta` enforced by a CI check: a new column without
  a classification fails the build.
- Erasure extended to every copy: DLQ, trending topic (already 23 h), logs that
  could contain payloads, backups (Phase 6).

**Exit:** no unauthenticated endpoint; policy tests in CI; an access audit
query answers "who read silver.posts last week", including reads made through
Superset (attributed to the person, not to a shared service account).

**Status (Dec 2026): done in the repository, except where noted.**
Access audit: Trino's Kafka event listener publishes every completed query;
`firehose audit` lands it exactly once in `governance.query_log` (who, client,
resource group, tables and columns read; a hash of the query text, never the
text; 400 days), with an alert when it stalls and an integration test that an
analyst's read is recorded. People are authorised by group from a reviewed
`groups.txt`; every dbt column is classified (`meta.pii`) and CI fails on an
unclassified column or an unmasked personal column readable by analysts.
Retention of every copy is written down (`docs/retention.md`). On AWS: Trino
HTTPS-only with OIDC sign-in for people and service-account JWTs for
workloads (each workload its own identity, unknown service accounts denied),
MSK TLS-only, secrets from Secrets Manager via External Secrets, cert-manager
for certificates, a separate IAM role per workload that touches the lake.
Locally every port is bound to 127.0.0.1.
*Decided differently:* the Trino OPA authorizer is not adopted. The file rules
are generated from code, tested end to end against Trino in CI
(`test_access.py`) and cross-checked against the dbt classification; OPA would
add a server and a second policy language for the same rules. Revisit if
policies need data from outside Trino.
Superset user impersonation and a per-user results cache with a 10-minute TTL
came with Superset in phase 4. *Not yet:* OpenLineage (column-level reads are already in the audit log;
lineage needs a backend such as Marquez, deferred); OIDC in front of Grafana,
Dagster and Argo CD (configuration at deployment, phase 2).

### Phase 4: Data platform depth (3–4 weeks)

- **Historical backfill.** Fetch account repositories from the AT Protocol
  (repo export endpoints; confirm current options and rate limits) into a
  separate `bronze_backfill` table, then merge into silver with the same
  keys. Repos reflect current state, so content deleted before the backfill is
  never ingested, which keeps erasure consistent. This is the data volume
  (billions of records) that genuinely justifies distributed processing (D2).
- **Dimensional gold layer:** `fct_engagement` (grain: one like or repost),
  `fct_posts`, `dim_account` (SCD type 2 from account events, with erasure
  rules: a deleted account's history rows are erased too), `dim_date`. Keep
  the existing aggregates as marts on top.
- **dbt hardening:** model contracts on every gold model, versioned models for
  breaking changes, dbt unit tests for the incremental macros, exposures for
  Grafana and the trending consumer, docs published by CI.
- **Incremental gold** for the full-rebuild models once volume warrants it.
- **Stream:** Flink also writes trending windows to Iceberg (queryable history),
  exactly-once via the Iceberg sink; unit tests with Flink's MiniCluster.
- **Consolidate orchestration** per D1: move the daily rollup and
  reconciliation into Dagster (as partitioned assets with backfill support),
  run Spark via Dagster Pipes on Kubernetes, retire Airflow, the standalone
  Spark cluster and the second metadata database.

**Exit:** a historical backfill of a defined slice (for example, 1 million
accounts) completes with reconciliation and erasure tests passing; gold has a
documented star schema with contracts.

**Status (Dec 2026), in progress.** *Orchestration consolidated (D1, ADR 0010):*
Airflow, the standalone Spark cluster and the Airflow metadata database are
gone. The exact rollup is the partitioned Dagster asset `gold/daily_rollup`
(00:30 UTC, partition backfills), with Trino reconciliation as its asset check;
Spark runs in local mode through Dagster Pipes, as a pod from its own image on
Kubernetes. An integration test runs the job and reconciles it in CI.
*Star schema:* `fct_posts`, `fct_engagement`, `dim_account` (SCD type 2, a dbt
snapshot of account status) and `dim_date` in gold, erasure-covered, masked and
filtered for analysts like silver, with enforced contracts on every gold model.
`dim_account` history starts when the snapshot is first built (account events
before that are not replayed).
*Full reconciliation:* every daily partition first checks that bronze and
silver.events hold exactly the same event ids for the day (16 hash buckets per
day to stay inside Trino's memory; 2.9M ids in 52 s locally), as the asset
check `silver_matches_bronze`; the rollup is not computed from an incomplete day.
*Superset:* 6.1 under the Compose profile `bi` (`make up-bi`), the four
dashboards from phase 2 generated as code from the dbt contracts and imported
at startup, Trino user impersonation, a per-user Redis cache with a 10-minute
TTL, and the CI test from phase 3 (the same query returns pseudonyms to
`analyst`, raw values to `admin`, and the cache never crosses users). The
Kubernetes deployment (Helm chart, metadata on RDS, OIDC sign-in) is part of
the AWS deployment in phase 2.
*dbt hardening:* contracts on every gold model; unit tests for the silver
dedup and extraction logic and the engagement fact (with a deliberately wrong
expectation confirmed to fail); exposures for the four dashboards; the docs
site (with catalog) published by CI as an artifact on every run.
*Stream history:* the Flink job also writes its trending windows to
`gold.trending_windows` (Iceberg sink, exactly once, from the committed topic),
covered by erasure, masks and maintenance; verified locally (CI does not run
Flink). MiniCluster unit tests are not done (the job is SQL, not Java).
*Historical backfill: dropped (Dec 2026).* Built and tested (repo exports
into a separate bronze table, merged into silver insert-only and
erasure-aware), then removed before merging: the lake does not need history to
work, and a slice of real accounts' full repositories is more personal data to
hold for little gain. Consequences: the lake cannot be rebuilt from source
(phase 6 needs another strategy), and D2's condition for keeping Spark no
longer holds. *Remaining:* versioned models (none needed until a breaking
change).

### Phase 5: Observability and reliability (2 weeks)

- kube-prometheus-stack with exporters/ServiceMonitors for Kafka (MSK open
  monitoring), Trino (JMX), Flink, Dagster, Postgres, Karpenter.
- Multi-window, multi-burn-rate SLO alerts for bronze freshness, silver
  freshness and logical erasure; error budgets on the dashboard.
- Loki for logs (the services already log JSON); log retention aligned with
  erasure.
- Data observability: volume anomaly check per collection per hour, null-rate
  checks on extracted fields, an alert when `collections_seen` grows sharply,
  dbt source freshness as Dagster freshness checks.
- Dagster run-failure sensor → Alertmanager.
- Superset health and slow-query metrics scraped; Trino resource group for BI
  traffic so a heavy dashboard cannot delay the 5-minute transform.
- Game days: scripted chaos on Kubernetes (kill writer, broker, Trino worker,
  catalog), each with an expected outcome and a runbook link.

**Exit:** every alert has fired at least once in a drill and reached a human;
SLO dashboard shows 30 days of error budget.

**Status (Dec 2026): done in the repository, except where noted.**
Multi-window, multi-burn-rate alerts for bronze freshness, silver freshness and
logical erasure, with error-budget recording rules (generated by
`infra/prometheus/build_slo_rules.py`, tested with promtool; Prometheus keeps
31 days). Data observability: volume per collection against the same hour
yesterday and last week, null rates of extracted fields, and a surge in new
collections, each with an alert and a runbook. Failed Dagster runs go to
Alertmanager. Trino (its own `/metrics`, as a `monitoring` user that can read
no data), Kafka and the catalog database are scraped, with alerts. Trino
resource groups keep pipeline queries ahead of BI and ad-hoc ones (verified:
`pipeline` lands in `global.pipeline`, `analyst` in `global.bi`). Logs go to
Loki through Grafana Alloy with 23 h retention. On Kubernetes,
kube-prometheus-stack and Loki run per environment from Argo CD, with the
pipeline's scrape targets and alert rules generated from the same files.
`make gameday` breaks one service at a time and checks its alert reaches
Alertmanager. *Not yet:* the exit criterion (every alert fired in a drill and
reached a human, 30 days of error budget on a dashboard) needs a real receiver
and a month of running; Flink, Dagster and Superset metrics, Karpenter, and
scraping Trino on Kubernetes (needs JWT auth, phase 3) are still to do.

### Phase 6: Disaster recovery and business continuity (2 weeks)

Design first, because the standard answers break erasure:

| Asset | Strategy | RPO / RTO target |
|---|---|---|
| Live stream | Kafka multi-AZ (RF 3, `min.insync.replicas=2`); Jetstream lookback (~36 h) covers short outages | 0 / 30 min |
| Lake (bronze, silver, gold) | ~~Rebuild from source with the Phase 4 backfill~~ (dropped). Versioned bucket; maintenance purges noncurrent versions older than 20 h, so erasure still completes within 24 h (ADR 0011) | 0 within 20 h / 15 min |
| Catalog | Glue is regional and managed; metadata files live in S3. Documented `register_table` recovery (already exercised once) | Minutes / 1 h |
| Dagster state, Airflow state, Superset metadata | RDS Multi-AZ, automated snapshots; dashboards also restorable from Git | 5 min / 30 min |
| Infrastructure | Terraform + Argo CD: a new region from code | n/a / 1 day |

- Quarterly restore drill, automated where possible: delete a gold table and
  rebuild it; restore Dagster from a snapshot; recover a table with
  `register_table`.

**Exit:** RPO/RTO documented and met in a drill; a DR runbook that someone
other than the author has executed.

**Status (Dec 2026): done locally; the AWS parts are written and validated,
not applied.** Strategy in [ADR 0011](adr/0011-disaster-recovery.md): the lake
bucket is versioned (SeaweedFS upgraded 3.85 → 4.59 for it), hourly
maintenance deletes noncurrent versions older than a 20 h restore window, an
S3 lifecycle rule is the backstop, and `physical_scan` decodes noncurrent
versions, so the erasure test now proves versions are gone too. `firehose dr
restore` returns a table to a time T and re-applies erasure since T;
`firehose dr register` rebuilds lost catalog entries. Dagster moves to RDS
Postgres on AWS (point-in-time recovery, Multi-AZ in prod), with its own IAM
role that may only purge expired versions. Drills (`scripts/dr_drill.py`) and
their measured RTOs are in the [runbook](runbooks/disaster-recovery.md);
`tests/test_dr.py` runs the same paths in CI.
*Not yet:* the runbook executed by someone other than its author; an RDS
restore drill (needs AWS, phase 2); cross-region copies (not planned, see the
ADR).

### Phase 7: Performance, scale and cost (2 weeks, ongoing)

- Erasure pruning: day predicates from silver, `bucket(did)` partitioning on
  bronze for account erasure; benchmark before and after (3.8).
- Targeted maintenance: `OPTIMIZE … WHERE` recent and delete-bearing
  partitions only; sort order on `did` for account lookups.
- Writer: pipeline parsing with the previous commit; cooperative-sticky
  rebalancing with static membership (the fixes named in benchmarks.md).
- Load test at 10× and 100× live with the existing `loadgen`, run in staging
  on every release; regression threshold in CI.
- Cost: AWS budgets and alarms in Terraform, cost allocation tags per
  component, spot for batch, a monthly cost line in the benchmarks doc.

**Exit:** 100× live sustained in staging for 1 hour with SLOs met; erasure run
time independent of bronze size; cost per million events published.

**Status (Dec 2026): started.**
*Writer:* the two named fixes (overlapping parsing with the commit;
cooperative-sticky rebalancing) were built and measured A/B, and moved nothing
(about 28k events/s either way; a profile shows commits are 1.3 s of a run, so
the loop is bound by parsing and the Kafka consume, not the commit). Neither
was kept; static membership was ([benchmarks](benchmarks.md)).
*Load regression in CI:* the writer benchmark runs on synthetic events after
the integration tests, with a floor of 5,000 events/s (20× live) and an
exactly-once check. *Targeted maintenance* was already in place: compaction is
per partition, delete-bearing partitions first, untouched ones skipped.
*Sort order on `did`:* not done; it only prunes when a partition spans many
files or row groups, which no local table does, so the gain cannot be measured
here and the cost (sorting inside the erasure-critical compaction) would be
taken on faith.
*Erasure pruning by day does not work as proposed (3.8).* Measured on 136,158
local delete requests, by the creation time in each record key (a TID): 25%
of deleted records were under an hour old, 59% under 30 days (bronze's
retention), spread across all of those days. A 5-minute batch holds thousands
of requests, so the union of their days covers every retained partition and
day predicates prune nothing. Bounding erasure needs a different mechanism,
which is an open decision.
*Not yet:* 10× and 100× load in staging, and cost (budgets, tags, spot) need
AWS.

### Timeline

| Phase | Weeks | Depends on |
|---|---|---|
| 0 Defects | 1 | — |
| 1 Delivery foundations | 2 | 0 |
| 2 Cloud deployment | 3 | 1 |
| 3 Security and governance | 2–3 | 2 |
| 4 Data platform depth | 3–4 | 2 (backfill and D1 can start after 1) |
| 5 Observability | 2 | 2 |
| 6 Disaster recovery | 2 | 4 (backfill) |
| 7 Performance and cost | 2+ | 2 |

About four to five months part time. Phases 3, 4, 5 and 7 can overlap once
Phase 2 is done.

---

## 6. Decisions needed

| # | Decision | Recommendation |
|---|---|---|
| D1 | One orchestrator: Dagster or Airflow | **Dagster.** The erasure ordering is a property of its asset graph (ADR 0007), it already owns most of the work, and Airflow 2 is end-of-life, so staying on Airflow means a 3.x migration anyway |
| D2 | Keep Spark | **Only for the backfill.** If the backfill is not built, compute the exact daily rollup in Trino and drop Spark . *Dec 2026:* the backfill was dropped; Spark still runs the daily rollup (ADR 0010) and is the next thing to remove if its image's findings or cost matter |
| D3 | AWS spend for a real deployment | Dev environment only, torn down when idle; MSK Serverless or a single small cluster; budget alarm from day one |
| D4 | Hidden-account policy (F4) | Implement hiding with a Trino row filter for analysts; it matches the ADR and is testable |
| D5 | Backup vs erasure | Rebuild-from-source as primary DR; no versioned bucket |
