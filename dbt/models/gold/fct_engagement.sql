-- depends_on: {{ source('governance', 'erasure_requests') }}
-- (runs after the erasure step; rows erased later are deleted by firehose.erasure)
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='engagement_uri',
    properties={"partitioning": "ARRAY['day(event_ts)']"}
) }}
-- Grain: one like or one repost (current, not undone). Joins: dim_date on
-- date_day, dim_account on actor_did or subject_did, fct_posts on subject_uri
-- (when the subject is a post we have seen).
with e as (
    select uri, 'like' as engagement_type, did, subject_uri, subject_did,
           created_at, event_ts, _processed_at
    from {{ ref('likes') }}
    where {{ silver_since() }}
    union all
    select uri, 'repost', did, subject_uri, subject_did, created_at, event_ts, _processed_at
    from {{ ref('reposts') }}
    where {{ silver_since() }}
)
select
    uri as engagement_uri,
    engagement_type,
    did as actor_did,
    subject_uri,
    subject_did,
    cast(event_ts as date) as date_day,
    created_at,
    event_ts,
    _processed_at
from e
