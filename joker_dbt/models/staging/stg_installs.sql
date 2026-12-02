-- Cleaning: cast types and keep only the first install per user
select
    cast(user_id as varchar)    as user_id,
    cast(app_id as integer)     as app_id,
    min(cast(install_date as date)) as install_date
from {{ source('raw', 'installs') }}
group by 1, 2
