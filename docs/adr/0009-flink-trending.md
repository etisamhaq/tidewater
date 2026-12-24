# 0009: Flink for real-time trending posts

**Status:** accepted. Narrows [ADR 0006](0006-processing-engines.md), which
named sub-minute stateful aggregation as the gap Flink would fill.

## Context
Everything else in the lake is micro-batch (5-minute dbt runs) or daily batch
(Spark). "What is being liked right now" needs a continuously updated, stateful
windowed aggregation, which is what a stream processor is for.

## Decision
A Flink SQL job (`flink/jobs/trending.sql`) on a Flink 1.20 session cluster:

- **Source:** `jetstream.raw`, read as one raw string per message; fields are
  pulled with `JSON_VALUE` because the payload shape differs per record type
  (a follow's subject is a string, a like's is an object).
- **Event time:** `time_us` from Jetstream with a 10 s watermark, plus an idle
  timeout so quiet partitions do not stall it. Replays and backlogs produce the
  same windows as live processing.
- **Logic:** likes and reposts per post in a 5-minute window sliding every
  minute (`HOP`), top 10 per window (`ROW_NUMBER`).
- **Sink:** Kafka topic `trending.posts` with `sink.delivery-guarantee =
  exactly-once`: a transactional producer committed on each 30 s checkpoint.
  Readers use `isolation.level=read_committed` (`firehose trending`).
- The output holds post URIs, which contain the author's DID, so the topic has
  the same 23 h retention as the raw topic (ADR 0005).

## Evidence (26 Nov 2026, live data)
- Checkpoints of ~2.4 MB state completing in ~66 ms.
- Crash test: the TaskManager was SIGKILLed and stayed down for about an hour.
  On restart, Flink restored checkpoint 3 and replayed the backlog from its
  checkpointed Kafka offsets. Audit of all committed output afterwards:
  69 consecutive one-minute windows (03:05–04:13 UTC), **0 duplicate
  (window, rank) rows, 0 missing windows, ranks 1–10 complete in every window**.

## Problems hit on the way (all fixed)
- The SQL client mis-split statements on quotes and semicolons inside `--`
  comments, and on a trailing comment. `flink-submit` strips comment lines.
- A `CREATE TEMPORARY VIEW` used in the `INSERT` failed with "relational
  expression belongs to a different planner"; replaced by a `WITH` clause.
- `JSON_VALUE ... RETURNING BIGINT` is not supported in code generation; `CAST`.
- Fetches failed with `NoClassDefFoundError: ZstdOutputStreamNoFinalizer`: the
  topics are zstd-compressed and the connector jar lacks the codec; `zstd-jni`
  added to `/opt/flink/lib`.
- The checkpoint volume was root-owned; the image now creates it as `flink`.
- `docker kill` is treated as a manual stop, so Compose did not restart the
  TaskManager; it was restarted by hand, as Kubernetes would replace a pod.

## Consequences
- About 2.5 GB more RAM under the Compose profile `stream`.
- The job is submitted to a session cluster by the SQL client; production would
  use the Flink Kubernetes Operator with an application-mode deployment and
  checkpoints on S3 instead of a local volume.

## Update (December 2026): history in Iceberg

The same job now also copies every window it publishes into
`lake.gold.trending_windows`, so past windows are queryable in Trino and
Superset. The copy reads `trending.posts` back with `read_committed` (rather
than computing the windows twice), so the table holds exactly what the feed
published; the Iceberg sink commits on the same checkpoints, exactly once.
The table holds post URIs: the erasure job deletes from it, analysts see
pseudonyms, and maintenance compacts the one-file-per-checkpoint commits.

