
with src as (
    select * from {{ source('raw', 'orders') }}
)

select distinct

    batch_id,
    cast(created_at as datetime) as created_at_dt

from src
order by created_at_dt desc