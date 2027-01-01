
{{
    config(
        tags=['customers']
    ) 
}}


select
    {{ dbt_utils.generate_surrogate_key(['name', 'email', 'state', 'signup_date', 'customer_id']) }} as c_sk,
    *

from {{ source('raw', 'customers') }}