-- depends_on: {{ source('governance', 'erasure_requests') }}
-- (runs after the erasure step; rows erased later are deleted by firehose.erasure)
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='post_uri',
    properties={"partitioning": "ARRAY['day(event_ts)']"}
) }}
-- Grain: one post (its current version). Text stays in silver: the fact holds
-- measures and keys only. Joins: dim_date on date_day, dim_account on author_did.
select
    uri as post_uri,
    did as author_did,
    cast(event_ts as date) as date_day,
    created_at,
    event_ts,
    primary_lang,
    text_length,
    reply_parent_uri is not null as is_reply,
    reply_root_uri,
    embed_type,
    _processed_at
from {{ ref('posts') }}
where {{ silver_since() }}
