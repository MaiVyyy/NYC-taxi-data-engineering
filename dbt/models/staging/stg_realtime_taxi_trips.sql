{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('realtime', 'realtime_taxi_trips_latest') }}

    where coalesce(is_deleted, false) = false
      and upper(coalesce(change_type, event_type, 'INSERT')) != 'DELETE'

),

normalized as (

    select
        safe_cast(trip_id as string) as source_trip_id,

        lower(trim(service_type)) as service_type,
        safe_cast(vendor_id as int64) as vendor_id,

        cast(null as int64) as rate_code_id,
        coalesce(safe_cast(payment_type as int64), 0) as payment_type_id,

        safe_cast(pickup_datetime as timestamp) as pickup_datetime,
        safe_cast(dropoff_datetime as timestamp) as dropoff_datetime,

        safe_cast(pickup_location_id as int64) as pickup_location_id,
        safe_cast(dropoff_location_id as int64) as dropoff_location_id,

        safe_cast(passenger_count as int64) as passenger_count,
        safe_cast(trip_distance as float64) as trip_distance,

        safe_cast(fare_amount as float64) as fare_amount,
        safe_cast(tip_amount as float64) as tip_amount,
        safe_cast(total_amount as float64) as total_amount,

        safe_cast(source_timestamp as timestamp) as source_timestamp

    from source_data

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

        source_trip_id,

        service_type,
        vendor_id,
        rate_code_id,
        payment_type_id,

        pickup_datetime,
        dropoff_datetime,
        date(pickup_datetime) as pickup_date,

        pickup_location_id,
        dropoff_location_id,

        passenger_count,
        trip_distance,

        fare_amount,
        tip_amount,
        cast(0 as float64) as tolls_amount,
        total_amount,

        safe_divide(
            timestamp_diff(dropoff_datetime, pickup_datetime, second),
            60.0
        ) as duration_minutes,

        safe_divide(
            total_amount,
            nullif(trip_distance, 0)
        ) as revenue_per_mile,

        pickup_location_id in (132, 138)
        or dropoff_location_id in (132, 138) as is_airport_trip,

        cast(null as string) as store_and_fwd_flag,

        source_timestamp

    from normalized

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
        order by source_timestamp desc, source_trip_id desc
    ) = 1

)

select *
from deduplicated
