# Runbook: bronze writer

## Stalled
Alert `WriterStalled`: no bronze commit for 5+ minutes.

1. Logs: a crash loop with `OffsetRegressionError` means [offset regression](#offset-regression).
2. `CommitFailedException` retries exhausted: something is committing to
   `bronze.events` continuously (a stuck maintenance job?). Check Trino's running
   queries (`SELECT * FROM system.runtime.queries WHERE state = 'RUNNING'`).
3. Catalog or S3 unreachable: `curl localhost:8181/v1/config`; S3 health
   `curl localhost:8333/healthz`.

Restarting the writer is always safe: it resumes from the offsets stored in the table.

## Lag
Alert `WriterLagGrowing`. One writer handles ~99× the live rate, so sustained lag
means it is not running at full speed. Check commit latency
(`firehose_writer_commit_seconds`) and retries (`firehose_writer_commit_retries_total`).
Scaling replicas helps only modestly (commits to one table serialize; see ADR 0002).

## DLQ
Alert `DeadLetterRateHigh`: > 1% of events fail the envelope contract.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic jetstream.dlq --from-beginning \
  --max-messages 5 --property print.headers=true
```

The `error` header names the failing field. If upstream changed the envelope on
purpose, update `contracts.py` (bump `CONTRACT_VERSION`), ship, then replay the
DLQ into `jetstream.raw`.

The DLQ holds raw events (personal data), so it has the raw topic's 23 h
retention: a replay has to happen within a day, after which the rejected events
are gone (Jetstream can resend the last ~36 h if needed).

## Offset regression
The writer refuses to start: `table committed up to N but the topic ends at M`.
Kafka no longer holds offsets the table already consumed: the topic was deleted
and recreated, truncated, or lost data.

1. Find out why. Do not just reset. (Local cause seen in this project: Kafka's
   data directory was not on a persistent volume.)
2. Events between the old and new history are not in Kafka. If they matter,
   backfill them from Jetstream replay.
3. Point the table at the start of the current topic (dry run first):
   ```bash
   docker compose stop writer
   docker compose run --rm writer reset-offsets        # prints old -> new
   docker compose run --rm writer reset-offsets --yes
   docker compose start writer
   ```

## Offset gap
The writer refuses to start: `OffsetGapError: table needs offset N but Kafka
starts at M`, or a running writer stops with `got offset X, expected Y`.
Kafka expired or removed events that never reached bronze. Almost always the
writer was down (or crash-looping) for longer than the raw topic's 23 h
retention. Before this check existed, the consumer silently jumped over the hole.

1. Find out how long the writer was down and why (`WriterDown`/`WriterStalled`
   history, pod events). Fix that first.
2. The missing events are gone from Kafka. Jetstream keeps about 36 h of history,
   so if the outage started less than that ago, recover them: restart ingest with
   `JETSTREAM_URL=...?cursor=<time_us of the outage start>`. Duplicates are fine,
   silver removes them by `event_id`.
3. Then point the table at what Kafka still has, as for an offset regression:
   ```bash
   docker compose stop writer
   docker compose run --rm writer reset-offsets        # dry run: prints old -> new
   docker compose run --rm writer reset-offsets --yes
   docker compose start writer
   ```
4. Record the incident: the gap is real data loss for that window unless step 2 recovered it.
