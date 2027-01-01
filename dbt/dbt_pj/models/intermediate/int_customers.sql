
{{
    config(
        tags=['customers']
    ) 
}}

with src as (

    select * from {{ ref('src_customers') }}

),

ranked as (

    select
        *,
        row_number() over (
            partition by customer_id
            order by customer_id asc, created_at desc, c_sk asc
        ) as rn
    from src

)

select * except (rn)
from ranked
where rn = 1