-- Case 1.1 logic: denominator = users active on D0 (primary),
-- install-cohort denominator kept alongside as a sensitivity check
with cohort as (
    select app_id, count(distinct user_id) as installs
    from {{ ref('stg_installs') }}
    group by 1
),
active as (
    select
        app_id,
        count(distinct case when day_n = 0 then user_id end) as d0_active,
        count(distinct case when day_n = 1 then user_id end) as d1_active,
        count(distinct case when day_n = 3 then user_id end) as d3_active,
        count(distinct case when day_n = 7 then user_id end) as d7_active
    from {{ ref('fct_user_days') }}
    group by 1
),
d0_based as (   -- D1/D3/D7: returning users among those active on D0
    select
        f.app_id,
        count(distinct case when f.day_n = 1 then f.user_id end) as d1_from_d0,
        count(distinct case when f.day_n = 3 then f.user_id end) as d3_from_d0,
        count(distinct case when f.day_n = 7 then f.user_id end) as d7_from_d0
    from {{ ref('fct_user_days') }} f
    where f.user_id in (select user_id from {{ ref('fct_user_days') }} d
                        where d.day_n = 0 and d.app_id = f.app_id)
    group by 1
)
select
    c.app_id,
    c.installs,
    a.d0_active,
    round(100.0 * d.d1_from_d0 / nullif(a.d0_active, 0), 2) as d1_retention_pct,
    round(100.0 * d.d3_from_d0 / nullif(a.d0_active, 0), 2) as d3_retention_pct,
    round(100.0 * d.d7_from_d0 / nullif(a.d0_active, 0), 2) as d7_retention_pct,
    round(100.0 * a.d1_active  / nullif(c.installs, 0), 2)  as d1_retention_install_cohort_pct
from cohort c
left join active   a using (app_id)
left join d0_based d using (app_id)
order by c.app_id
