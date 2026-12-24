# Runbook: service down

Alerts `ServiceDown`, `ServiceMissing`, `LakeMetricsDown`: Prometheus cannot
scrape a service, or has no target for it at all. These exist because a dead
process exports no metrics, so `WriterStalled` or `IngestDisconnected` cannot
fire on their own.

1. Is it running? `docker compose ps` (k8s: `kubectl -n firehose get pods`).
   Restarting often (`RESTARTS` rising) means a crash loop: read the last error,
   `docker compose logs --tail 50 writer` (k8s: `kubectl logs --previous`).
2. Crash loop with `OffsetGapError` or `OffsetRegressionError`: do not just
   restart, follow [writer: offset gap](writer.md#offset-gap) or
   [offset regression](writer.md#offset-regression).
3. Running but not scraped: check the metrics port (`curl localhost:9100/metrics`
   from inside the container network) and, on Kubernetes, the scrape
   annotations and the NetworkPolicy that admits the `monitoring` namespace.
4. `ServiceMissing`: the scrape target disappeared from Prometheus' config or
   service discovery (renamed Deployment, missing annotation).

Safe to restart: ingest resumes by cursor, the writer by the offsets stored in
the table, lake-metrics is stateless.
