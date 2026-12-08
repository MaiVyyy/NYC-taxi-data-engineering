{{ config(materialized='table') }}

select
    f.pickup_date,
    t.hour,
    t.is_peak_hour,
    t.is_weekend,

    l.location_id,
    l.zone_name,
    l.borough,

    f.weather_condition,

    count(*) as total_trips,
    sum(f.total_amount) as total_revenue,
    avg(f.trip_distance) as avg_distance_miles,
    avg(f.duration_minutes) as avg_duration_minutes,
    avg(f.passenger_count) as avg_passengers

from {{ ref('fact_taxi_trips') }} f

left join {{ ref('dim_time') }} t
    on f.pickup_time_id = t.time_id

left join {{ ref('dim_location') }} l
    on f.pickup_location_id = l.location_id

group by
    f.pickup_date,
    t.hour,
    t.is_peak_hour,
    t.is_weekend,
    l.location_id,
    l.zone_name,
    l.borough,
    f.weather_condition

    