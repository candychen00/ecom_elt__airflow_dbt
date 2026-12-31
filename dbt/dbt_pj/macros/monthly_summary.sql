
{% macro monthly_summary(model_name, group_cols, sum_cols) %}


with by_month as (
    select * from {{ model_name }}
)

select

    {% for col in group_cols %}
    {{ col }},
    {% endfor %}

    {% for col in sum_cols %}
    sum({{ col }}) as {{ col }},
    {% endfor %}

    count(*) as order_amt

from by_month m
group by {{ group_cols | join(', ') }}


{% endmacro %}