
with 
orders as (
    select * from {{ ref('fct_orders') }}
)

select
    o.order_month,
    o.product_id,
    o.product_category,
    o.product_fruit,
    o.product_name,

    count(o.order_id) as order_amt,
    sum(o.items_sold) as items_sold,
    sum(o.order_revenue) as order_revenue

from orders o
group by o.order_month, o.product_id, o.product_category, o.product_fruit, o.product_name
order by o.product_id asc, o.order_month desc