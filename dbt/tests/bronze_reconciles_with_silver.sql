-- silver.events must hold exactly the distinct event_ids still in bronze.
-- Fails on lost events (bronze has ids silver lacks) or phantom events.
-- Only events inside both logs' retention window are compared, one day short of
-- it, because maintenance prunes bronze and silver in separate statements.
-- Only bronze rows silver has had the chance to process are compared: those
-- older than silver's own watermark minus the lookback. While silver catches
-- up after an outage (bounded batches, macros/incremental.sql) the rest are
-- simply not processed yet, which is not a reconciliation failure.
{% set since = "date_trunc('day', current_timestamp - interval '" ~ (var('event_log_retention_days') - 1) ~ "' day)" %}
with b as (
    select distinct event_id from {{ source('bronze', 'events') }}
    where ingested_at < (select max(_ingested_at) from {{ ref('events') }})
                        - interval '{{ var("lookback_minutes") }}' minute
      and event_ts >= {{ since }}
), s as (
    select event_id from {{ ref('events') }}
    where _ingested_at < (select max(_ingested_at) from {{ ref('events') }})
                         - interval '{{ var("lookback_minutes") }}' minute
      and event_ts >= {{ since }}
)
select 'missing_in_silver' as problem, count(*) as n from b where event_id not in (select event_id from s)
having count(*) > 0
union all
select 'not_in_bronze', count(*) from s where event_id not in (select event_id from b)
having count(*) > 0
