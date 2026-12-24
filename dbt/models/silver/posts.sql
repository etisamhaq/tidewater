{{ config(
    unique_key='uri',
    properties={"partitioning": "ARRAY['day(event_ts)']"}
) }}
-- Current state of every post seen. Deleted posts are removed by the erasure
-- job (firehose.erasure), which runs right after this model.
with src as (
    select
        did, rkey, cid, record_json, event_ts, ingested_at,
        row_number() over (partition by did, rkey order by time_us desc, rev desc) as rn
    from {{ source('bronze', 'events') }}
    where kind = 'commit'
      and collection = 'app.bsky.feed.post'
      and operation in ('create', 'update')
      and {{ bronze_window(
            match="kind = 'commit' and collection = 'app.bsky.feed.post' and operation in ('create', 'update')",
            max_rows=var('max_batch_rows') // 3) }}  {#- post rows carry the text: ~3x wider -#}
)
select
    {{ at_uri('did', "'app.bsky.feed.post'", 'rkey') }} as uri,
    did,
    rkey,
    cid,
    {{ safe_ts("json_extract_scalar(record_json, '$.createdAt')") }} as created_at,
    json_extract_scalar(record_json, '$.text') as text,
    length(json_extract_scalar(record_json, '$.text')) as text_length,
    coalesce(lower(json_extract_scalar(record_json, '$.langs[0]')), 'und') as primary_lang,
    json_extract_scalar(record_json, '$.reply.parent.uri') as reply_parent_uri,
    json_extract_scalar(record_json, '$.reply.root.uri') as reply_root_uri,
    json_extract_scalar(record_json, '$.embed["$type"]') as embed_type,
    event_ts,
    ingested_at as _ingested_at,
    cast(current_timestamp as timestamp(6) with time zone) as _processed_at  -- when this run read bronze (macros/incremental.sql)
from src
where rn = 1
