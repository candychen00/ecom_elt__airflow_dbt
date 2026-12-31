
select
    {{ dbt_utils.generate_surrogate_key(['order_id', 'product_id', 'quantity', 'customer_id', 'ordered_at']) }} as o_sk,
    *

from {{ source('raw', 'orders') }}