
select *
from {{ source('dev_raw', 'customers') }}