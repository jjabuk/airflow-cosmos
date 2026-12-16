-- One row per event that arrived by `as_of`: the first delivery of each event_id, with the
-- time it happened (a client clock that runs ahead is repaired by the server's) and a bot flag.
-- The files' timestamps carry a zone; they become plain timestamps in UTC here, explicitly, so
-- that a view does not depend on the time zone of the session that reads it.
with arrived as (
    select * from {{ source('clickstream', 'events') }}
    where dt <= date '{{ var("as_of") }}'
)

select
    event_id,
    event_type,
    cookie_id,
    user_id,
    country,
    device,
    page_type,
    page_url,
    product_id,
    utm_campaign,
    dt as arrived_on,
    timezone('UTC', least(event_ts, server_ts)) as occurred_at,
    timezone('UTC', server_ts) as received_at,
    -- Bots send no cookie. Some also announce themselves in the user agent.
    (
        cookie_id is null
        or regexp_matches(lower(user_agent), 'bot|crawler|spider|curl|python-requests')
    ) as is_bot
from arrived
qualify row_number() over (partition by event_id order by server_ts, dt) = 1
