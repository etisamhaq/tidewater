# Runbook: ingest

## Disconnected
Alert `IngestDisconnected`: no open Jetstream socket for 3+ minutes.

1. `docker compose logs ingest --since 10m` (k8s: `kubectl -n firehose logs deploy/ingest`).
   Look for the exception in `socket error ...`.
2. Check the upstream: `curl -sI https://jetstream.us-east.bsky.network` or open a socket with
   `uv run firehose record --seconds 5 --out /dev/null`.
3. Upstream down: switch region, `JETSTREAM_URL=wss://jetstream.us-west.bsky.network/subscribe`,
   and restart ingest. `event_id` does not depend on the instance, so the failover
   produces duplicates only, which silver removes.
4. Kafka down: ingest blocks on a full producer queue (`firehose_ingest_backpressure_seconds_total`
   rising). Fix Kafka; ingest resumes by cursor.

Data is not lost while ingest is down as long as the outage is shorter than
Jetstream's live lookback (36 h on Bluesky-hosted instances). Longer outages need
a backfill from the replay archive.

## Behind
Alert `IngestFallingBehindSource`: newest event received is > 60 s old.
Usually means Kafka is slow (backpressure) or the pod is CPU-starved. Check
`rate(firehose_ingest_backpressure_seconds_total[5m])` and the pod's CPU throttling.
