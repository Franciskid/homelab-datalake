{#- fct_http_request as the tests that scan it need it: whole on a full build, and only
    the days an hourly build can have changed otherwise. fct_http_request is incremental
    over its last three days, so older rows are what the last full build tested. The two
    privacy tests read 57M rows every hour until 4 Dec 2026, 38 of dbt's 46 seconds. -#}
{% macro recent_http_requests() -%}
(
    select * from {{ ref('fct_http_request') }}
    {%- if not flags.FULL_REFRESH %}
    where partition_date >= (select max(partition_date) - 2 from {{ ref('fct_http_request') }})
    {%- endif %}
)
{%- endmacro %}
