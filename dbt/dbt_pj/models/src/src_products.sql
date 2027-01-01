
{{
    config(
        tags=['products']
    )
}}


select
    {{ dbt_utils.generate_surrogate_key(['fruit', 'category', 'price', 'product_id']) }} as p_sk,
    *

from {{ source('raw', 'products') }}