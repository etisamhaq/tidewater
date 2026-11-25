# 0006: A Python writer and Trino, not Flink or Spark

**Status:** accepted

## Context
The usual answer for "Kafka to lakehouse" is Flink or Spark Structured
Streaming. The live stream is ~250 events/s.

## Decision
- **Ingestion** is a Python service using PyIceberg. It owns the exactly-once
  protocol explicitly ([ADR 0002](0002-exactly-once-bronze.md)), which is easy to
  test, kill and reason about. One process does ~99× the live rate.
- **Transformation, erasure and maintenance** use Trino: distributed SQL,
  Iceberg `MERGE`/`DELETE`, `OPTIMIZE`, snapshot expiry and orphan removal, so
  no Spark cluster is needed for table maintenance either.

## Consequences
- No JVM streaming cluster to operate locally (the stack fits in ~4 GB).
- The trade-off is real: there is no stateful stream processing (windowed
  joins, sub-minute aggregates). If those become requirements, Flink with the
  Iceberg sink is the natural addition: it would read the same Kafka topic and
  could replace the Python writer, keeping exactly-once via Flink checkpoints.
- Horizontal scale of the writer is limited by commit contention on one table
  (measured; see ADR 0002).
