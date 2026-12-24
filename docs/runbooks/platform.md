# Platform services

Kafka, the Iceberg catalog's database and Trino. The pipeline's own services
are in [service-down](service-down.md).

## Kafka

`KafkaBrokerDown`: fewer brokers than the cluster had in the last day.
`KafkaUnderReplicated`: partitions with fewer in-sync replicas than configured.

- Locally (one broker) a down broker stops ingest and the writer: `docker
  compose ps kafka`, `docker compose logs kafka`. Restart it; ingest resumes
  from its cursor and the writer from the offsets stored in bronze, so nothing
  is lost or duplicated.
- On MSK (three brokers, `min.insync.replicas=2`), one broker down keeps
  producing and consuming. Under-replication normally clears once the broker
  is back; check the MSK console for a broker replacement or storage full.
- Two brokers down blocks writes (`acks=all`): ingest backpressures and
  buffers in Jetstream's ~36 h window, so there is time; see
  [ingest](ingest.md).

## Catalog database

`CatalogDatabaseDown`: the Postgres behind the Iceberg REST catalog is
unreachable. Every commit (writer, dbt, erasure, maintenance) fails; reads of
already-loaded metadata may still work.

1. `docker compose ps catalog-db catalog`; on AWS the catalog is Glue and this
   alert does not apply.
2. Restart the database. Iceberg commits are atomic, so a failed commit left no
   partial state; the writer retries from its stored offsets.

## Trino queuing

`TrinoQueriesQueuing`: more than 20 queries waiting for 10 minutes. Resource
groups (`infra/trino/etc/resource-groups.json`) keep pipeline queries ahead of
dashboards, so the queue is usually BI or ad-hoc traffic:

    SELECT resource_group_id, count(*) FROM system.runtime.queries
    WHERE state = 'QUEUED' GROUP BY 1

If `global.pipeline` is queuing, the transform will miss its 5-minute slot and
the freshness SLO will start burning: find the slow query in the Trino UI
(`:8080`) and kill it, or scale Trino.
