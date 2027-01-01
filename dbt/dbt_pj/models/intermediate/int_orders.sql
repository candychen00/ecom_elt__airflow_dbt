
{{
    config(
        tags=['orders']
    ) 
}}


with src as (

    select * from {{ ref('src_orders') }}

),

ranked as (

    select
        *,
        row_number() over (
            partition by order_id
            order by order_id asc, created_at desc, o_sk asc
        ) as rn
    from src

)

select * except (rn)
from ranked
where rn = 1