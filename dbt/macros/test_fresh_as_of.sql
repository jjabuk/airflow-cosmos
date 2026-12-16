{#
    Data freshness on the simulated clock. The shop's days are January and February 2026 while
    the wall clock is not, so dbt's source freshness, which measures from the wall clock, would
    call every table months old. This test measures from `as_of` instead: the day the build, or
    whoever runs the test, says it is.

    A daily column is complete until the end of its day, so the latest value counts as its day's
    end. The test fails when that is more than `max_days_behind` days before `as_of`.
#}
{% test fresh_as_of(model, column_name, max_days_behind=0) %}
select
    max({{ column_name }}) as latest,
    date '{{ var("as_of") }}' as as_of
from {{ model }}
having
    max({{ column_name }}) is null
    or date_diff('day', max({{ column_name }})::date, date '{{ var("as_of") }}')
    > {{ max_days_behind }}
{% endtest %}
