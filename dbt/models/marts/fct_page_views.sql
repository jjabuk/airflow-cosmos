{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns',
    )
}}
-- on_schema_change is not 'fail': on dbt 2.0.20 with DuckDB, 'fail' stops the second run, which
-- sees the timestamp, date and bigint columns as changed when they are not. The enforced
-- contract (_marts.yml) still fails a build whose columns differ from it, before it writes.
-- One row per page view of a human. Incremental: a run adds the page views that arrived after
-- the newest arrival day already in the table, so a late event is picked up on the day it
-- arrives, however long ago it happened. It relies on the days coming in order, each once:
-- the DAG's depends_on_past is what guarantees that (notebook 02).
select
    event_id,
    occurred_at,
    arrived_on,
    cookie_id,
    user_id,
    page_type,
    product_id
from {{ ref('stg_clickstream__events') }}
where
    event_type = 'page_view'
    and not is_bot
    {% if is_incremental() %}
        and arrived_on > (select max(loaded.arrived_on) from {{ this }} as loaded)
    {% endif %}
