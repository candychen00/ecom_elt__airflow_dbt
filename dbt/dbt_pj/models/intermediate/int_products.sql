
{{
    config(
        tags=['products']
    ) 
}}


with src as (

    select * from {{ ref('src_products') }}

),

ranked as (

    select
        *,
        row_number() over (
            partition by product_id
            order by product_id asc, created_at desc, p_sk asc
        ) as rn
    from src

)

select * except (rn)
from ranked
where rn = 1
