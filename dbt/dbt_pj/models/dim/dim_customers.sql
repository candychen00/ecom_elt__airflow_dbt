
{{
    config(
        tags=['customers']
    ) 
}}

select

    c_sk,
    customer_id,
    name as full_name,
    split(name, ' ')[safe_offset(0)] as first_name,
    split(name, ' ')[safe_offset(1)] as last_name,
    email,
    state,
    cast( signup_date as date) as signup_date,
    cast( created_at as datetime) as created_at,
    cast( updated_at as datetime) as updated_at,
    batch_id

from {{ ref('int_customers') }}

order by created_at desc

