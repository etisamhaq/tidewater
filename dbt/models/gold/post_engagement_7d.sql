-- depends_on: {{ source('governance', 'erasure_requests') }}
-- (runs after the erasure step, so deleted posts never reach this table)
{{ config(materialized='table') }}
-- Likes and reposts per post over a rolling 7 days, rebuilt every run so it is
-- always consistent with erasure: an unliked or deleted post drops out on the
-- next build, with no incremental state to repair.
with engagement as (
    select subject_uri, 'like' as kind from {{ ref('likes') }}
    where event_ts >= current_timestamp - interval '7' day
    union all
    select subject_uri, 'repost' from {{ ref('reposts') }}
    where event_ts >= current_timestamp - interval '7' day
)
select
    subject_uri as post_uri,
    count_if(kind = 'like') as likes,
    count_if(kind = 'repost') as reposts,
    count(*) as interactions
from engagement
where subject_uri like 'at://%/app.bsky.feed.post/%'
group by 1
having count(*) >= 5
