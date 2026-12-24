# Access audit

Every completed Trino query is published by Trino's Kafka event listener to
`trino.query-completed` (23 h) and landed exactly once in
`governance.query_log` by the `audit` service (400 days, pruned by
maintenance). The table records who ran each query, from which client and
resource group, and which tables and columns it read. It keeps a SHA-256 of
the query text, never the text, since the text can hold identifiers.

## Who read a table

    SELECT "user", source, count(*) AS queries, min(created_at), max(created_at)
    FROM lake.governance.query_log
    CROSS JOIN UNNEST(tables) AS t(name)
    WHERE name = 'lake.silver.posts'
      AND created_at > current_timestamp - INTERVAL '7' DAY
    GROUP BY 1, 2 ORDER BY queries DESC

Reads through Superset are attributed to the person, because Superset
impersonates the logged-in user on its Trino connection (roadmap phase 3).

## QueryAuditStalled

No query has reached `governance.query_log` for 15 minutes. lake-metrics alone
queries Trino every 30 s, so a healthy audit is never that far behind.

1. `docker compose ps audit` / `kubectl -n firehose get deploy audit`, and its
   logs. An `OffsetGapError` means audit events expired from Kafka (23 h)
   before landing: that stretch of the audit is lost; record the gap and reset
   with `firehose reset-offsets`-style care (the offsets are the
   `firehose.offsets.trino.query-completed` property of the table).
2. No events on the topic at all: Trino's listener could not reach Kafka at
   startup (it keeps serving queries rather than failing). Check the Trino log
   for `kafka-event-listener`, fix `KAFKA_BOOTSTRAP`, restart Trino.
