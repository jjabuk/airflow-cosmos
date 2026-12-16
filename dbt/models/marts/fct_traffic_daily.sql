-- One row per day the page views happened on (UTC): how many, by how many visitors, and how
-- many of them were of a product page. Rebuilt in full on every run, from fct_page_views.
select
    cast(occurred_at as date) as traffic_date,
    count(*) as page_views,
    count(distinct cookie_id) as visitors,
    count(*) filter (where page_type = 'product') as product_views
from {{ ref('fct_page_views') }}
group by traffic_date
