
{% test string_concat(model, column_name, col_a, col_b) %}


with
a_plus_b as (
    select
        {{ col_a }},
        {{ col_b }},
        concat( {{ col_a }} , " ", {{ col_b }} ) as col_a_plus_b,
        {{ column_name }} as col_concat
    from {{ model }}
)

select *
from a_plus_b
where col_concat != col_a_plus_b


{% endtest %}