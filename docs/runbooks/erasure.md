# Runbook: erasure

## Breach
Alert `ErasureSLOBreach`: a delete has waited more than 15 minutes.

1. Is the transform running? Erasure runs inside it ([transform runbook](transform.md)).
2. Did the erasure step fail? Dagster → asset `governance/erasure_requests`.
3. Backlog check:
   ```sql
   SELECT scope, count(*), min(event_ts)
   FROM lake.governance.erasure_requests WHERE applied_at IS NULL GROUP BY 1;
   ```
4. Run it by hand: `uv run python -c "from firehose import erasure; from firehose.config import get_settings; print(erasure.run(get_settings()))"`.

A breach after an outage is expected: deletes that arrived while the pipeline
was down are applied late. Record the incident; `gold.erasure_sla_daily.breaches_15m`
keeps the count.

## Prove a specific deletion
For a request about one account or record (e.g. a user asking whether their data
is gone):
```python
from firehose.config import get_settings
from firehose.erasure import physical_scan
physical_scan(get_settings(), "did:plc:...")   # [] means no Parquet file holds it
```
Logical erasure is visible immediately; physical needs the next maintenance run
(hourly) plus Kafka retention (23 h).
