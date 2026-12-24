{{ config(
    unique_key='uri',
    properties={"partitioning": "ARRAY['day(event_ts)']"}
) }}
-- Current follow edges. An unfollow is an upstream delete of the follow record,
-- so the erasure job keeps this table equal to the live graph we have seen.
with src as (
    select
        did, rkey, record_json, event_ts, ingested_at,
        row_number() over (partition by did, rkey order by time_us desc, rev desc) as rn
    from {{ source('bronze', 'events') }}
    where kind = 'commit'
      and collection = 'app.bsky.graph.follow'
      and operation in ('create', 'update')
      and {{ bronze_window(match="kind = 'commit' and collection = 'app.bsky.graph.follow' and operation in ('create', 'update')") }}
)
select
    {{ at_uri('did', "'app.bsky.graph.follow'", 'rkey') }} as uri,
    did,
    rkey,
    json_extract_scalar(record_json, '$.subject') as subject_did,
    {{ safe_ts("json_extract_scalar(record_json, '$.createdAt')") }} as created_at,
    event_ts,
    ingested_at as _ingested_at,
    cast(current_timestamp as timestamp(6) with time zone) as _processed_at  -- when this run read bronze (macros/incremental.sql)
from src
where rn = 1
