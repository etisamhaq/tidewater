-- silver.events must hold exactly the distinct event_ids still in bronze.
-- Fails on lost events (bronze has ids silver lacks) or phantom events.
-- Only events inside both logs' retention window are compared, one day short of
-- it, because maintenance prunes bronze and silver in separate statements.
-- Events newer than the lookback are still in flight and ignored.
{% set since = "date_trunc('day', current_timestamp - interval '" ~ (var('event_log_retention_days') - 1) ~ "' day)" %}
with b as (
    select distinct event_id from {{ source('bronze', 'events') }}
    where ingested_at < current_timestamp - interval '{{ var("lookback_minutes") }}' minute
      and event_ts >= {{ since }}
), s as (
    select event_id from {{ ref('events') }}
    where _ingested_at < current_timestamp - interval '{{ var("lookback_minutes") }}' minute
      and event_ts >= {{ since }}
)
select 'missing_in_silver' as problem, count(*) as n from b where event_id not in (select event_id from s)
having count(*) > 0
union all
select 'not_in_bronze', count(*) from s where event_id not in (select event_id from b)
having count(*) > 0
