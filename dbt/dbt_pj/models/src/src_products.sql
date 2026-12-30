
select
    product_id,
    fruit as product_fruit,
    category as product_category,
    concat( fruit, " ", category ) as product_name,
    price

from {{ source('dev_raw', 'products') }}

order by product_id asc