# Design

## Problem

Bluesky's Jetstream is a public WebSocket stream of every public action on the
network: posts, likes, reposts, follows, blocks, profile edits, and the deletes
and account takedowns that undo them. The goal is a lakehouse that

1. keeps a complete, exactly-once copy of the stream as queryable tables,
2. turns it into current-state and aggregate tables on a schedule, and
3. honours upstream deletes in every layer, within a stated time, with proof.

The third point drives most of the design. Analytics on a social stream is
ordinary; doing it while a user's delete actually removes their data from the
lake, including old snapshots and files no query can see, is not.

## Non-goals

- Serving an application. Trino answers analyst and pipeline queries; there is no API.
- Full-network backfill. The lake starts when ingest starts. Jetstream's replay
  archive could backfill history; the cursor plumbing supports it but it is not wired up.
- Republishing content. Gold tables hold counts and identifiers, never post text.

## Service levels

| What | Target | How it is measured |
|---|---|---|
| Bronze completeness | Every Kafka offset lands exactly once | `tests/test_exactly_once.py`; dbt test `bronze_reconciles_with_silver` |
| Bronze freshness | < 10 min behind Kafka | Dagster check `bronze_fresh_and_caught_up`; alert `WriterStalled` |
| Silver freshness | < 15 min | `firehose_lake_freshness_seconds`; alert `SilverStale` |
| Logical erasure | Deleted record unreadable < 15 min after the upstream delete | `governance.erasure_requests.applied_at - event_ts`; `gold.erasure_sla_daily`; alert `ErasureSLOBreach` |
| Physical erasure | Bytes gone from storage < 24 h, noncurrent object versions included | Maintenance hourly; Kafka retention 23 h; `tests/test_erasure.py` decodes every Parquet file and version in the bucket |
| Recovery | Lake tables restorable to any point in the last 20 h; RTO 15 min for a table, 30 min for gold | `scripts/dr_drill.py`, `tests/test_dr.py`; [ADR 0011](adr/0011-disaster-recovery.md) |

## Data flow

```
Jetstream ──ws──▶ ingest ──▶ Kafka jetstream.raw (6 partitions, key = DID, 23 h retention)
                                 │
                                 ▼
                    writer ── contract check ──▶ jetstream.dlq
                                 │  one Iceberg commit = data files + Kafka offsets
                                 ▼
                         bronze.events (Iceberg, day(event_ts) × kind)
                                 │  Dagster, every 5 min
                                 ▼
             dbt silver: events (dedup) · posts · likes · reposts · follows · accounts
                                 │
                                 ▼
             erasure: detect deletes → DELETE in bronze, silver, gold → applied_at
                                 │
                                 ▼
             dbt gold: activity_hourly · post_engagement_7d · language_daily ·
                       collections_seen · erasure_sla_daily ·
                       star schema: fct_posts · fct_engagement · dim_account · dim_date
                                 │  hourly
                                 ▼
             maintenance: retention → OPTIMIZE → expire_snapshots → remove_orphan_files
```

## Delivery guarantees, layer by layer

| Hop | Guarantee | Mechanism |
|---|---|---|
| Jetstream → Kafka | At least once | Exact cursor resume while running; after a crash, resume from the newest event time in Kafka minus 60 s. Idempotent producer, `acks=all`. |
| Kafka → bronze | Exactly once | Offsets stored *in the Iceberg table*, committed atomically with the data; fencing against concurrent writers ([ADR 0002](adr/0002-exactly-once-bronze.md)). |
| Bronze → silver | Effectively once | Keyed `MERGE` on `event_id` / record URI over a 5 min lookback window, at most 150k new rows per run ([ADR 0004](adr/0004-incremental-models.md)). Bronze duplicates from ingest rewinds collapse here. |
| Rejected events | At least once to the DLQ | Produced and flushed before the bronze commit. |

## Failure modes

| Failure | What happens | Covered by |
|---|---|---|
| Writer killed mid-batch or mid-commit | Restarts from table offsets; no loss, no duplicates | `test_survives_repeated_sigkill` (5 kills) |
| Two writers on the same partitions (stale deploy) | Loser detects moved offsets, drops its batch, re-seeks | `test_zombie_writer_is_fenced` |
| Two writers start at once on a new table | Loser of the create race loads the winner's table | Found by the zombie test; fixed in `lake.ensure_bronze` |
| Kafka topic recreated or truncated | Writer **stops** (`OffsetRegressionError`) instead of rewinding silently | Reproduced on the live stack; [runbook](runbooks/writer.md#offset-regression) |
| Kafka broker restart | Writer's partitions are revoked, in-flight batch dropped, re-read from table offsets | Observed on the live stack |
| Jetstream socket drops | Exponential backoff, resume at `cursor + 1` | Alert `IngestDisconnected` |
| Kafka slow or down | Producer queue fills, ingest stops reading the socket; reconnect by cursor if dropped | `BACKPRESSURE` metric |
| Malformed event | Dead-letter topic with reason and source offset; pipeline continues | Unit tests; alert `DeadLetterRateHigh` |
| New record type upstream | Lands in bronze untouched; appears in `gold.collections_seen` | 64 types seen in the first 2 minutes |
| Trino maintenance commits while writer commits | Writer's Iceberg commit fails optimistically, reloads, re-checks fence, retries | `COMMIT_RETRIES` metric |
| Delete event re-delivered create (ingest rewind after erasure) | Erasure re-sweeps requests applied in the last 2 h | `RESWEEP_HOURS` in `erasure.py` |
| A table's files deleted or corrupted (operator error, bad job) | `firehose dr restore` returns every object to its version at a time T, re-registers the table, and re-applies erasure since T | `lost-files` drill; `test_restore_returns_a_deleted_table…` |
| Catalog entries lost | `firehose dr register` re-registers each table at its newest metadata file | `lost-catalog` drill; `test_register_all_rebuilds…` |
| Gold table lost | Rebuilt from silver with dbt | `lost-gold` drill |

## Data model

`bronze.events`: one row per Jetstream message as received. Envelope columns
are typed (`did`, `kind`, `operation`, `collection`, `rkey`, `rev`, `event_ts`,
account status); the record payload is kept as JSON text so upstream schema
changes never break ingestion. Lineage columns: `kafka_partition`,
`kafka_offset`, `ingested_at`, `contract_version`. Contains personal data;
the `analyst` role cannot read it.

`silver.*`: current state per record (`uri` = `at://did/collection/rkey`),
deduplicated, typed fields extracted from the payload. `silver.posts.text`,
`did` and `uri` are masked for `analyst` by Trino column masks.

`gold.*`: no post text. Aggregates (`activity_hourly`, `language_daily`,
`collections_seen`, `erasure_sla_daily`, `post_engagement_7d`) and a star schema
for BI:

| Table | Grain | Keys |
|---|---|---|
| `fct_posts` | one post (current version) | `post_uri`; `author_did` → `dim_account`, `date_day` → `dim_date` |
| `fct_engagement` | one like or repost | `engagement_uri`; `actor_did`, `subject_did` → `dim_account`; `subject_uri` → `fct_posts`; `date_day` → `dim_date` |
| `dim_account` | one account status over a time range (SCD type 2, a dbt snapshot of `silver.accounts`) | `did`, `valid_from`, `valid_to` (null when current) |
| `dim_date` | one day, 2024–2030 | `date_day` |

The facts merge incrementally from silver after the erasure step; rows erased
later are deleted from them (and from `dim_account` for erased accounts) by the
erasure job, and `no_erased_records_in_silver` checks the facts too. Every gold
model has an enforced dbt contract (names and types), so a breaking change
fails the build, not a dashboard.

## Dashboards

Superset (Compose profile `bi`) is the consumption layer. Its four dashboards
(network activity, engagement, governance, daily exact figures) are generated
from `infra/superset/build_assets.py`, with dataset columns read from the dbt
contracts, and imported at startup, so a dashboard change is a reviewed PR and
CI fails if the committed YAML is stale.

The Trino connection impersonates the logged-in user: every query runs in
Trino as that person, so masks, row filters and denials apply exactly as in
any other client. Superset roles decide only which dashboards someone can
open. Results are cached in Redis for 10 minutes, under the 15-minute erasure
target, and per user (`CACHE_IMPERSONATION`, off by default in Superset: without
it the first viewer's unmasked results were served to every later viewer of
the chart; `tests/test_superset.py` checks both cases in CI). On AWS Superset
authenticates to Trino as its own service account and may impersonate people
but never a service identity (an `impersonation` rule in the Trino rules).

## Access control

Trino file-based rules, generated by `infra/trino/build_rules.py` (edit there;
CI checks the generated `rules.json` copies):

| Role | bronze | silver | gold | governance |
|---|---|---|---|---|
| `pipeline`, `admin` | read/write | read/write | read/write | read/write |
| `analyst` | denied | read, masked, rows of hidden accounts filtered | listed tables only; identifiers masked, hidden accounts filtered in the star schema | denied |

For `analyst`, every identifier (DIDs and `at://` URIs, including reply and
subject references) is replaced by a **keyed HMAC-SHA256** pseudonym. Keyed,
because DIDs are public: a plain hash can be reversed by hashing a list of known
DIDs. The key is in `governance.pseudonym_key` (set from `PSEUDONYM_KEY` or
generated at init), which analysts cannot read; the masks read it with the
pipeline identity. The same value gets the same pseudonym in every table, so
analysts can still join likes to posts. Post text and content ids are null.
Rows of `deactivated` and `suspended` accounts are filtered out (ADR 0005).
`tests/test_access.py` checks all of this against the running stack.

People are authorised by group, not by name: rules match the `analysts`
group, and membership is a file in Git (`infra/trino/etc/groups.txt`), so
access is granted or revoked by a reviewed PR. Service identities (`pipeline`,
`admin`, `monitoring`) are matched by user. `scripts/check_pii.py` fails CI if
a dbt column has no `meta.pii` classification (identifier, content, none), or
if an identifier or content column is readable by analysts without a mask.

**Access audit.** Every completed query is published by Trino's Kafka event
listener and landed exactly once in `governance.query_log` (400 days): user,
client, resource group, the tables and columns read, and a SHA-256 of the query
text but never the text, which can contain identifiers. "Who read silver.posts
last week" is a query ([runbook](runbooks/audit.md)). Retention of every copy is
in [retention.md](retention.md).

**Authentication.** Locally Trino has no authentication and the user name is
self-declared, so every port is published on 127.0.0.1 only. On AWS Trino
serves HTTPS only (cert-manager, a cluster CA) and authenticates everyone:
people with the organisation's OIDC provider (OAuth2), workloads with their own
projected Kubernetes service-account token, verified against the EKS cluster's
OIDC keys and mapped to a Trino user (`k8s/aws/trino/user-mapping.json`: Dagster
to `pipeline`, lake-metrics to `monitoring`, any other service account denied).
MSK accepts TLS only. Secrets (OIDC client, Trino's internal secret, the
pseudonym key) come from AWS Secrets Manager through External Secrets; only the
writer, audit and init jobs and Trino have an IAM role for the lake.

## Capacity

Measured on the live stream (25 Nov 2026): 206–248 events/s, about 120 KiB/s,
roughly 18–21 million events and 11 GB of raw JSON a day. One writer drains
24,620 events/s (≈ 99× live); see [benchmarks](benchmarks.md). The whole local
stack runs in about 4 GB of RAM.
