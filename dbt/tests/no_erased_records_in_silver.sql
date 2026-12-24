-- Every applied erasure request must be absent from every silver record table
-- and from the gold facts. A row here means a deleted post, like, repost or
-- follow is still readable.
-- Two equi-joins, not one join on "record match OR account match": Trino cannot
-- hash-join an OR, so that form compared every record with every request.
with applied as (
    select uri, did, scope
    from {{ source('governance', 'erasure_requests') }}
    where applied_at is not null
),
current_records as (
    select uri, did from {{ ref('posts') }}
    union all select uri, did from {{ ref('likes') }}
    union all select uri, did from {{ ref('reposts') }}
    union all select uri, did from {{ ref('follows') }}
    union all select post_uri, author_did from {{ ref('fct_posts') }}
    union all select engagement_uri, actor_did from {{ ref('fct_engagement') }}
)
select c.uri
from current_records c
join applied a on a.scope = 'record' and a.uri = c.uri
union all
select c.uri
from current_records c
join applied a on a.scope = 'account' and a.did = c.did
