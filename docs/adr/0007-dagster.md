# 0007: Dagster for orchestration

**Status:** accepted

## Context
The batch side is a dependency graph of tables (bronze → silver → erasure →
gold), with data-quality checks attached to tables.

## Decision
Dagster software-defined assets, with dbt models loaded as assets through
`dagster-dbt`. The erasure step is an asset keyed to the dbt source
`governance.erasure_requests`, and gold models that must not see deleted rows
declare that source as a dependency, so Dagster runs silver → erasure → gold in
that order from lineage alone. dbt tests surface as asset checks; two custom
checks cover bronze freshness and Kafka lag, and the erasure SLO.

## Consequences
Airflow is more common in job descriptions; the equivalent here would be a DAG
of three tasks with the ordering hand-written. Asset lineage makes the erasure
ordering a property of the graph rather than of a task list someone can reorder.
