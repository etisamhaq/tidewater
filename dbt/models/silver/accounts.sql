{{ config(unique_key='did') }}
-- Latest account status per DID (active, deactivated, takendown, deleted, ...).
with src as (
    select
        did, account_active, account_status, event_ts, ingested_at,
        row_number() over (partition by did order by time_us desc) as rn
    from {{ source('bronze', 'events') }}
    where kind = 'account' and {{ bronze_window(match="kind = 'account'") }}
)
select
    did,
    account_active as active,
    coalesce(account_status, case when account_active then 'active' end) as status,
    event_ts as status_changed_at,
    ingested_at as _ingested_at,
    cast(current_timestamp as timestamp(6) with time zone) as _processed_at  -- when this run read bronze (macros/incremental.sql)
from src
where rn = 1
