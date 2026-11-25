-- silver.events must hold exactly the distinct event_ids still in bronze.
-- Fails on lost events (bronze has ids silver lacks) or phantom events.
-- Restricted to events older than the lookback, so in-flight rows are ignored.
with b as (
    select distinct event_id from {{ source('bronze', 'events') }}
    where ingested_at < current_timestamp - interval '{{ var("lookback_minutes") }}' minute
), s as (
    select event_id from {{ ref('events') }}
    where _ingested_at < current_timestamp - interval '{{ var("lookback_minutes") }}' minute
)
select 'missing_in_silver' as problem, count(*) as n from b where event_id not in (select event_id from s)
having count(*) > 0
union all
select 'not_in_bronze', count(*) from s where event_id not in (select event_id from b)
having count(*) > 0
