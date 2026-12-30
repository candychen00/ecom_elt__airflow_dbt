
select *
from {{ source('dev_raw', 'orders') }}