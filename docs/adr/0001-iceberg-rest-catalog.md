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
- **REST catalog** locally (`apache/iceberg-rest-fixture`, SQLite on a volume);
  **AWS Glue Data Catalog** on AWS (`CATALOG_TYPE=glue`). Both are behind
  PyIceberg's and Trino's catalog abstraction, so application code is identical.
- **SeaweedFS** as the local S3 store.

## Consequences
- The REST fixture is a reference implementation, not a production catalog: a
  single SQLite file, no auth. Acceptable for one developer; production uses
  Glue (or Polaris/Lakekeeper with Postgres). Those were not set up here: they
  add a database, bootstrap and credential vending that the local stack does
  not need to demonstrate the table-level behaviour.
- MinIO stopped publishing container images, which is why SeaweedFS is used.
- Recent AWS SDKs send `aws-chunked` uploads with trailing checksums by
  default. SeaweedFS 3.85 stores the chunk framing inside the object, so every
  file was silently corrupt (first bytes `261\r`). Fixed by setting
  `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` for every client (PyIceberg,
  boto3, Trino's Java SDK). See [storage runbook](../runbooks/storage.md).
