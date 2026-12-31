
with src as (
    select * from {{ source('raw', 'customers') }}
)

select distinct
    batch_id,
    cast(created_at as datetime) as created_at_dt,

    batch_id in (
        select batch_id from {{ ref('dim_customers') }}
    ) as is_added

from src
order by created_at_dt desc