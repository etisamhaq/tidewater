# Retention

How long each copy of the data lives, and what enforces it. The binding limit
is erasure (ADR 0005): a deleted record must be unreadable within 15 minutes
and its bytes gone within 24 hours, so every copy that can hold record content
or identifiers either expires in under 24 h or is reached by the erasure job.

| Copy | Holds | Kept | Enforced by |
|---|---|---|---|
| Kafka `jetstream.raw`, `jetstream.dlq`, `trending.posts`, `trino.query-completed` | raw events, identifiers, query text | 23 h | topic config (`firehose init`) |
| `bronze.events` | raw events | 30 days | `firehose.maintenance` (`RETENTION_DAYS`); erasure deletes within it |
| `silver.events` | typed events | 30 days | same |
| `silver.posts`, `likes`, `reposts`, `follows`, `accounts` | current records, identifiers, post text | while the record exists upstream | erasure job (deletes propagate); open decision D6 below |
| `gold.*` aggregates | counts; `post_engagement_7d` holds post URIs | indefinitely; URIs leave with erasure | erasure job |
| `gold.fct_posts`, `fct_engagement`, `dim_account` | identifiers and measures, no text | while the record (or account) exists upstream | erasure job; snapshots expired hourly by maintenance |
| `governance.erasure_requests`, `erasure_runs` | the deletion audit trail (identifiers of deleted records) | indefinitely | needed to prove erasure happened |
| `gold.trending_windows` | post URIs and counts per window (Flink) | indefinitely; URIs leave with erasure | erasure job; snapshots expired hourly by maintenance |
| Superset results cache (Redis) | query results, per user | 10 minutes | `CACHE_TTL_SECONDS` in `infra/superset/superset_config.py` |
| `governance.query_log` | user names, table and column names; no query text | 400 days | `firehose.maintenance` (`AUDIT_RETENTION_DAYS`) |
| Iceberg snapshots | old versions of every table | 1 h | maintenance `expire_snapshots` |
| Noncurrent object versions (versioned lake bucket) | every deleted or overwritten lake file, including erased records | 20 h after it stopped being current | maintenance (`firehose.dr.purge_noncurrent`); S3 lifecycle after 1 day as a backstop ([ADR 0011](adr/0011-disaster-recovery.md)) |
| Dagster run storage (RDS on AWS) | run logs, asset metadata; no record content | 7 days of backups | RDS `backup_retention_period` |
| Loki logs | service logs (may contain identifiers) | 23 h | Loki `retention_period` |
| Prometheus | metrics, no identifiers | 31 days | `--storage.tsdb.retention.time` |

**Decision D6 (open):** silver record tables mirror the network as it is
today, so they are kept as long as the upstream record exists. If the purpose
of the lake only needs recent content, a fixed window (for example 90 days for
`silver.posts.text`) would shrink the personal data held; that is a product
decision, not an engineering one.
