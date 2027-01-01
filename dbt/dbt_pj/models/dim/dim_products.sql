
{{
    config(
        tags=['products']
    ) 
}}

select

    p_sk,
    product_id,
    fruit as product_fruit,
    category as product_category,
    concat( fruit, " ", category ) as product_name,
    price as product_price,
    cast( created_at as datetime) as created_at

from {{ ref('int_products') }}

order by product_id asc