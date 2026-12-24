# Data quality

The pipeline can be up, fresh and exactly-once while the data inside it is
wrong: an upstream change to a record's shape, a collection that stops being
emitted, a burst of new lexicons. These alerts watch the content. They are
warnings: they need a person to look, not an immediate page.

## Volume drop

`CollectionVolumeDrop` / `CollectionVanished`: an `app.bsky.*` collection had
under half its usual events last hour (the mean of the same hour yesterday and
a week ago), or none at all.

1. Is it everything or one collection? Grafana, "Events per collection".
   Everything dropping is an ingest problem: see [ingest](ingest.md).
2. One collection: check Jetstream's own status and the Bluesky status page.
   A real-world drop (an outage upstream, a holiday) needs no action.
3. Check the DLQ rate (`DeadLetterRateHigh`): if that collection's events now
   fail the contract, they are in `jetstream.dlq` rather than bronze; see
   [writer](writer.md#dlq). The DLQ keeps 23 h, so fix the contract the same day.

## Nulls

`ExtractedFieldNulls`: a field silver extracts from the JSON payload is null in
more than 1% of the last hour's rows. Almost always the upstream record changed
shape (a renamed or nested field).

1. Find a raw example (pipeline user):

       SELECT payload FROM lake.bronze.events
       WHERE collection = 'app.bsky.feed.like' AND ingested_at > current_timestamp - INTERVAL '1' HOUR
       LIMIT 5

2. Fix the extraction in `dbt/models/silver/<table>.sql`, then rebuild the
   affected rows: silver merges are keyed, so re-running over the window is
   safe (`dbt run --select <table> --vars '{lookback_minutes: <window>}'`).

## New collections

`NewCollectionsSurge`: more than 25 new collections appeared in an hour. Usually
a third-party app launching custom lexicons; harmless to the pipeline (bronze
stores any collection), but confirm it is not a malformed stream:
`SELECT * FROM lake.gold.collections_seen ORDER BY first_seen DESC LIMIT 50`.
