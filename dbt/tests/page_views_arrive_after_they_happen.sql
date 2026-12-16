-- A page view cannot arrive on a day before the one it happened on.
select event_id, occurred_at, arrived_on
from {{ ref('fct_page_views') }}
where arrived_on < cast(occurred_at as date)
