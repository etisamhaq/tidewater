{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='collection'
) }}
-- Every record type ever observed. A new third-party collection shows up here
-- the hour it first appears: schema drift becomes a dashboard row, not an outage.
with new_rows as (
    select
        collection,
        min(event_ts) as first_seen,
        max(event_ts) as last_seen,
        count(*) as events
    from {{ ref('events') }}
    where kind = 'commit'
    {% if is_incremental() %}
      and _ingested_at > (select max(_watermark) from {{ this }})
    {% endif %}
    group by 1
)
select
    n.collection,
    {% if is_incremental() %}
    coalesce(least(t.first_seen, n.first_seen), n.first_seen) as first_seen,
    greatest(coalesce(t.last_seen, n.last_seen), n.last_seen) as last_seen,
    coalesce(t.events, 0) + n.events as events,
    {% else %}
    n.first_seen, n.last_seen, n.events,
    {% endif %}
    split_part(n.collection, '.', 1) || '.' || split_part(n.collection, '.', 2) as namespace,
    (select max(_ingested_at) from {{ ref('events') }}) as _watermark
from new_rows n
{% if is_incremental() %}
left join {{ this }} t on t.collection = n.collection
{% endif %}
