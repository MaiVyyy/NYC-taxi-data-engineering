{{ config(
    materialized='table',
    schema='nyc_taxi_gold_mart_smoke'
) }}

with trips as (

    select *
    from {{ ref('stg_taxi_trips') }}

    where pickup_date between date('2024-01-01') and date('2024-01-31')

),

vendor as (

    select *
    from {{ ref('dim_vendor') }}

),

rate_code as (

    select *
    from {{ ref('dim_rate_code') }}

),

payment as (

    select *
    from {{ ref('dim_payment') }}

),

service_type as (

    select *
    from {{ ref('dim_service_type') }}

),

weather as (

    select *
    from {{ ref('dim_weather') }}

),

holiday as (

    select *
    from {{ ref('dim_holiday') }}

),

time_dimension as (

    select *
    from {{ ref('dim_time') }}

)

select
    t.trip_id,

    pickup_time.time_id as pickup_time_id,
    dropoff_time.time_id as dropoff_time_id,

    t.pickup_date,
    t.pickup_location_id,
    t.dropoff_location_id,

    vendor.vendor_key,
    rate_code.rate_code_key,
    payment.payment_type_key,
    service_type.service_type_id,
    weather.weather_id,
    holiday.holiday_id,

    t.passenger_count,
    t.trip_distance,
    t.duration_minutes,

    t.fare_amount,
    t.tip_amount,
    t.tolls_amount,
    t.total_amount,
    t.revenue_per_mile,

    t.is_airport_trip,

    weather.temperature_c,
    weather.precipitation_mm,
    weather.weather_condition

from trips t

left join time_dimension as pickup_time
    on timestamp_trunc(t.pickup_datetime, hour)
       = pickup_time.datetime_hour

left join time_dimension as dropoff_time
    on timestamp_trunc(t.dropoff_datetime, hour)
       = dropoff_time.datetime_hour

left join vendor
    on t.vendor_id = vendor.vendor_id

left join rate_code
    on t.rate_code_id = rate_code.rate_code_id

left join payment
    on t.payment_type_id = payment.payment_type_id

left join service_type
    on t.service_type = service_type.service_type

left join weather
    on timestamp_trunc(t.pickup_datetime, hour)
       = weather.datetime_hour

left join holiday
    on t.pickup_date = holiday.holiday_date

    