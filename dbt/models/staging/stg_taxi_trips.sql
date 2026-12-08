{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('staging', 'stg_taxi_trips_clean') }}

),

standardized as (

    select
        {{ dbt_utils.generate_surrogate_key([
            'service_type',
            'vendor_id',
            'pickup_datetime',
            'dropoff_datetime',
            'pickup_location_id',
            'dropoff_location_id',
            'trip_distance',
            'fare_amount',
            'total_amount'
        ]) }} as trip_id,

        lower(trim(service_type)) as service_type,
        safe_cast(vendor_id as int64) as vendor_id,
        safe_cast(rate_code_id as int64) as rate_code_id,
        coalesce(safe_cast(payment_type as int64), 0) as payment_type_id,

        safe_cast(pickup_datetime as timestamp) as pickup_datetime,
        safe_cast(dropoff_datetime as timestamp) as dropoff_datetime,
        safe_cast(pickup_date as date) as pickup_date,

        safe_cast(pickup_location_id as int64) as pickup_location_id,
        safe_cast(dropoff_location_id as int64) as dropoff_location_id,

        safe_cast(passenger_count as int64) as passenger_count,
        safe_cast(trip_distance as float64) as trip_distance,

        safe_cast(fare_amount as float64) as fare_amount,
        safe_cast(tip_amount as float64) as tip_amount,
        safe_cast(tolls_amount as float64) as tolls_amount,
        safe_cast(total_amount as float64) as total_amount,

        safe_cast(duration_minutes as float64) as duration_minutes,
        safe_cast(revenue_per_mile as float64) as revenue_per_mile,
        safe_cast(is_airport_trip as bool) as is_airport_trip,

        trim(store_and_fwd_flag) as store_and_fwd_flag

    from source_data

),

valid_rows as (

    select *
    from standardized
    where pickup_datetime is not null
      and dropoff_datetime is not null
      and dropoff_datetime > pickup_datetime
      and trip_distance > 0
      and fare_amount > 0
      and total_amount > 0

),

deduplicated as (

    select *
    from valid_rows

    qualify row_number() over (
        partition by trip_id
        order by
            (
                if(rate_code_id is not null, 1, 0)
                + if(payment_type_id is not null and payment_type_id != 0, 1, 0)
                + if(passenger_count is not null, 1, 0)
                + if(store_and_fwd_flag is not null, 1, 0)
            ) desc,
            rate_code_id desc,
            payment_type_id desc,
            passenger_count desc
    ) = 1

)

select *
from deduplicated