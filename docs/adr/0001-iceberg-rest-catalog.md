# 0001: Apache Iceberg with a REST catalog, on S3-compatible storage

**Status:** accepted

## Context
The lake needs ACID commits from several engines (a Python writer, Trino for
SQL, dbt through Trino), row-level deletes for erasure, snapshot expiry, and
schema evolution. It must run on a laptop and on AWS without code changes.

## Decision
- **Iceberg** as the table format. Engine-neutral, row-level deletes
  (merge-on-read), hidden partitioning (`day(event_ts)`), snapshot expiry and
  orphan-file removal as first-class operations.
- **REST catalog** locally (`apache/iceberg-rest-fixture` plus the Postgres
  JDBC driver, `docker/catalog.Dockerfile`, metadata in Postgres);
  **AWS Glue Data Catalog** on AWS (`CATALOG_TYPE=glue`). Both are behind
  PyIceberg's and Trino's catalog abstraction, so application code is identical.
- **SeaweedFS** as the local S3 store.

## Consequences
- The catalog first ran on SQLite (the only driver the reference image ships).
  It worked until commits became concurrent (writer, Trino DELETE/OPTIMIZE, dbt
  table swaps, test cleanup), then failed with `SQLITE_BUSY: database is locked`
  and the writer could not commit. Fixed by adding the Postgres driver and
  moving the catalog to Postgres. The migration kept all history: each table's
  current `metadata_location` was exported from the old catalog and
  `register_table`'d in the new one (15 tables, bronze offsets intact).
- The reference server still has no authentication. Production uses Glue (or
  Polaris/Lakekeeper), which also handle auth and credential vending.
- MinIO stopped publishing container images, which is why SeaweedFS is used.
- Recent AWS SDKs send `aws-chunked` uploads with trailing checksums by
  default. SeaweedFS 3.85 stores the chunk framing inside the object, so every
  file was silently corrupt (first bytes `261\r`). Fixed by setting
  `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` for every client (PyIceberg,
  boto3, Trino's Java SDK). See [storage runbook](../runbooks/storage.md).
