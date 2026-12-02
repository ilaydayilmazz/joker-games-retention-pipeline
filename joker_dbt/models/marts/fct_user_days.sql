-- User x active-day table: day_n = days since install on which the user was active
select distinct
    i.app_id,
    i.user_id,
    i.install_date,
    s.session_date,
    datediff('day', i.install_date, s.session_date) as day_n
from {{ ref('stg_installs') }} i
join {{ ref('stg_sessions') }} s
  on s.user_id = i.user_id
 and s.app_id  = i.app_id
where s.session_date >= i.install_date
