-- Every applied erasure request must be absent from every silver record table.
-- A row here means a deleted post, like, repost or follow is still readable.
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
)
select c.uri
from current_records c
join applied a
  on (a.scope = 'record' and a.uri = c.uri)
  or (a.scope = 'account' and a.did = c.did)
