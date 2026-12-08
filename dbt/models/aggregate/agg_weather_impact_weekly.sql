{{ config(materialized='table') }}

select
    date_trunc(f.pickup_date, week(monday)) as week_start,
    w.weather_condition,

    round(avg(w.temperature_c), 1) as trip_weighted_avg_temp_c,
    round(avg(w.precipitation_mm), 2) as trip_weighted_avg_precip_mm,

    count(*) as total_trips,
    sum(f.total_amount) as total_revenue,
    avg(f.trip_distance) as avg_distance_miles,
    avg(f.duration_minutes) as avg_duration_minutes

from {{ ref('fact_taxi_trips') }} f

left join {{ ref('dim_weather') }} w
    on f.weather_id = w.weather_id

where w.weather_condition is not null

group by
    week_start,
    w.weather_condition

    