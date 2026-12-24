-- silver.events must hold exactly the distinct event_ids bronze holds.
-- Fails on lost events (bronze has ids silver lacks) or phantom events.
--
-- Runs on every transform, so it checks a recent window, not the whole lake:
-- bronze rows ingested in the `reconcile_window_hours` before silver's own
-- watermark minus the lookback. Below the watermark silver has had every chance
-- to process a row; above it a silver that is catching up is behind, not wrong.
-- A full comparison of all ~4M ids every 5 minutes ran out of Trino memory once
-- the lake held a month; a daily per-partition sweep covers the rest (roadmap,
-- phase 4). Phantom ids are looked up in all of bronze inside retention.
{% set to = "(select max(_ingested_at) from " ~ ref('events') ~ ") - interval '" ~ var('lookback_minutes') ~ "' minute" %}
{% set since = "date_trunc('day', current_timestamp - interval '" ~ (var('event_log_retention_days') - 1) ~ "' day)" %}
with b as (
    select distinct event_id from {{ source('bronze', 'events') }}
    where ingested_at < {{ to }}
      and ingested_at >= {{ to }} - interval '{{ var("reconcile_window_hours") }}' hour
      and event_ts >= {{ since }}
), s as (
    select event_id from {{ ref('events') }}
    where _ingested_at < {{ to }}
      and _ingested_at >= {{ to }} - interval '{{ var("reconcile_window_hours") }}' hour
      and event_ts >= {{ since }}
), missing as (
    select count(*) as n from b left join {{ ref('events') }} e on e.event_id = b.event_id
    where e.event_id is null
), phantom as (
    select count(*) as n from s
    left join (select distinct event_id from {{ source('bronze', 'events') }}
               where event_ts >= {{ since }}
                 and ingested_at >= {{ to }} - interval '{{ var("reconcile_window_hours") }}' hour
                                   - interval '1' day) bb
      on bb.event_id = s.event_id
    where bb.event_id is null
)
select 'missing_in_silver' as problem, n from missing where n > 0
union all
select 'not_in_bronze', n from phantom where n > 0
