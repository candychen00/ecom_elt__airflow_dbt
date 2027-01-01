
{{
    config(
        tags=['orders']
    ) 
}}


with
orders as (

    select * from {{ ref('int_orders') }}

),

customers as (

    select * from {{ ref('dim_customers') }}

),

products as (

    select * from {{ ref('dim_products') }}

)

select

    o.order_id,
    cast( o.ordered_at as datetime ) as ordered_at,
    date(ordered_at) as order_date,
    format_datetime('%Y-%m', cast( o.ordered_at as datetime )) as order_month,
    o.quantity as items_sold,
    o.quantity * p.product_price as order_revenue,

    c.customer_id,
    c.full_name,
    c.first_name,
    c.last_name,
    c.email,
    c.state,
    c.signup_date,

    p.product_id,
    p.product_name,
    p.product_fruit,
    p.product_category,
    p.product_price,

    cast( o.created_at as datetime ) as created_at,
    cast( o.updated_at as datetime ) as updated_at,
    o.batch_id

from orders o
left join customers c on c.customer_id = o.customer_id
left join products p on p.product_id = o.product_id

order by created_at desc
