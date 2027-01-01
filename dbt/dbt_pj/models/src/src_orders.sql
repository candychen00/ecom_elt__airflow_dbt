/*

airflow 執行：
dbt run --select fct_orders --vars '{"batch_id": "batch_003"}'

*/

{{
    config(
        tags=['orders']
    )
}}


select
    {{ dbt_utils.generate_surrogate_key(['order_id', 'product_id', 'quantity', 'customer_id', 'ordered_at']) }} as o_sk,
    *

from {{ source('raw', 'orders') }}
