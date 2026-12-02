select
    cast(user_id as varchar)        as user_id,
    cast(app_id as integer)         as app_id,
    cast(session_date as date)      as session_date,
    cast(session_length_sec as integer) as session_length_sec
from {{ source('raw', 'sessions') }}
where session_length_sec > 0          -- drop broken / zero-length sessions
