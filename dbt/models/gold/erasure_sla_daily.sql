{{ config(materialized='table') }}
-- Delete-propagation service level: how long from an upstream delete to the
-- record being gone from every queryable layer.
select
    date(event_ts) as day,
    scope,
    count(*) as requests,
    count(applied_at) as applied,
    cast(approx_percentile(to_milliseconds(applied_at - event_ts) / 1e3, 0.5) as double) as p50_seconds,
    cast(approx_percentile(to_milliseconds(applied_at - event_ts) / 1e3, 0.95) as double) as p95_seconds,
    max(to_milliseconds(applied_at - event_ts) / 1e3) as max_seconds,
    count_if(applied_at - event_ts > interval '15' minute) as breaches_15m
from {{ source('governance', 'erasure_requests') }}
group by 1, 2
