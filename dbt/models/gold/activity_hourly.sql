{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['hour'],
    properties={"partitioning": "ARRAY['day(hour)']"}
) }}
-- Network activity by hour and record type. Counts only: no identifiers.
select
    date_trunc('hour', event_ts) as hour,
    kind,
    coalesce(collection, '(none)') as collection,
    coalesce(operation, '(none)') as operation,
    count(*) as events,
    approx_distinct(did) as approx_actors,
    (select max(_ingested_at) from {{ ref('events') }}) as _watermark
from {{ ref('events') }}
where {{ gold_since('event_ts') }}
group by 1, 2, 3, 4
