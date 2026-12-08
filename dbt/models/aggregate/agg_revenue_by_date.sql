{{ config(materialized='table') }}

select
    f.pickup_date,
    t.day_of_week,
    t.is_weekend,

    case
        when h.holiday_date is not null then true
        else false
    end as is_holiday,

    s.service_name,

    count(*) as total_trips,
    sum(f.total_amount) as total_revenue,
    sum(f.tip_amount) as total_tips,
    avg(f.total_amount) as avg_revenue_per_trip,
    avg(f.duration_minutes) as avg_duration_minutes

from {{ ref('fact_taxi_trips') }} f

left join {{ ref('dim_time') }} t
    on f.pickup_time_id = t.time_id

left join {{ ref('dim_holiday') }} h
    on f.pickup_date = h.holiday_date

left join {{ ref('dim_service_type') }} s
    on f.service_type_id = s.service_type_id

group by
    f.pickup_date,
    t.day_of_week,
    t.is_weekend,
    is_holiday,
    s.service_name

    