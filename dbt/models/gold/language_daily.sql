{{ config(materialized='table') }}
-- Posting volume by declared language, last 30 days.
select
    date(event_ts) as day,
    primary_lang,
    count(*) as posts,
    count_if(reply_parent_uri is not null) as replies,
    approx_distinct(did) as approx_authors,
    avg(text_length) as avg_text_length
from {{ ref('posts') }}
where event_ts >= current_timestamp - interval '30' day
group by 1, 2
