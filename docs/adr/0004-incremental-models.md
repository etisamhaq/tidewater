# 0004: Incremental dbt models with keyed merges and a lookback window

**Status:** accepted

## Context
Silver models must not rescan all of bronze every 5 minutes, but a strict
"rows newer than the last high-water mark" filter is wrong here: each writer
stamps `ingested_at` when a row enters its batch and commits up to a minute
later, and multiple writers can commit out of order. A row can become visible
with an `ingested_at` older than the mark.

## Decision
Every silver model re-reads `max(_ingested_at) - 5 minutes` (first 15; see
the revision below) and `MERGE`s on a
natural key (`event_id`, or the record's `at://` URI). Re-reading is idempotent;
missing rows is not. Gold `activity_hourly` recomputes every hour that received
new events (clamped to 2 days back) with `delete+insert`. Small gold tables
(`post_engagement_7d`, `language_daily`) rebuild fully each run, which keeps them
consistent with erasure without any incremental repair logic.

## Consequences
Each run re-merges ~5 minutes of data (tens of thousands of rows), a few
seconds of Trino time. The window must stay larger than the writer batch
interval plus commit retry time.

## Revision (Dec 2026): bounded batches, 5-minute lookback

**Problem.** A transform outage left 2.9M rows in bronze that silver had not
seen. The next run tried to merge all of them in one query per model: it
exceeded Trino's per-query memory and, with the old memory settings, crashed the
Trino JVM. Every retry did the same, so the pipeline could never recover on its
own; about three hours of live traffic was enough.

**Decision.**
- Each run takes at most `max_batch_rows` new bronze rows per model (150k
  locally; posts get a third, their rows carry the text). The cap is the
  `ingested_at` of the N-th *matching* row past the model's watermark, so every
  run makes progress, across gaps in bronze and for rare row types. Bounds are
  looked up first and inlined as literals, so Trino prunes files by
  `ingested_at` instead of reading all of bronze. `make catch-up` repeats runs
  until silver has everything.
- The lookback is 5 minutes, not 15. It only has to cover how late a row can
  become visible after its `ingested_at` stamp: one writer batch (60 s) plus
  commit retries (under 30 s). 15 minutes was 10x that, and during the writer's
  own catch-up (over 1M rows an hour) it alone exceeded the memory budget.
- `bronze_reconciles_with_silver` compares only rows below silver's own
  watermark, so a silver that is behind but catching up does not fail it.

**Consequences.** A backlog drains at about twice real time on the local stack
(more with more Trino memory: raise `max_batch_rows`). The lookback must stay
above `WRITER_BATCH_SECONDS` plus commit retry time; raising either means
raising it.
