{{ config(
    unique_key='event_id',
    properties={"partitioning": "ARRAY['day(event_ts)']"}
) }}
-- Deduplicated event log without record payloads. Bronze legitimately holds
-- duplicates (ingest rewinds after a crash); this is where they collapse.
with src as (
    select
        *,
        row_number() over (partition by event_id order by ingested_at) as rn
    from {{ source('bronze', 'events') }}
    where {{ bronze_window() }}
)
select
    event_id, did, time_us, event_ts, kind, operation, collection, rkey,
    account_active, account_status,
    ingested_at as _ingested_at,
    cast(current_timestamp as timestamp(6) with time zone) as _processed_at  -- when this run read bronze (macros/incremental.sql)
from src
where rn = 1
