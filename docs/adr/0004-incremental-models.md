# 0004: Incremental dbt models with keyed merges and a lookback window

**Status:** accepted

## Context
Silver models must not rescan all of bronze every 5 minutes, but a strict
"rows newer than the last high-water mark" filter is wrong here: each writer
stamps `ingested_at` when a row enters its batch and commits up to a minute
later, and multiple writers can commit out of order. A row can become visible
with an `ingested_at` older than the mark.

## Decision
Every silver model re-reads `max(_ingested_at) - 15 minutes` and `MERGE`s on a
natural key (`event_id`, or the record's `at://` URI). Re-reading is idempotent;
missing rows is not. Gold `activity_hourly` recomputes every hour that received
new events (clamped to 2 days back) with `delete+insert`. Small gold tables
(`post_engagement_7d`, `language_daily`) rebuild fully each run, which keeps them
consistent with erasure without any incremental repair logic.

## Consequences
Each run re-merges ~15 minutes of data (tens of thousands of rows), a few
seconds of Trino time. The window must stay larger than the writer batch
interval plus commit retry time.
