{{ config(materialized='view') }}

with batch_trips as (

    select
        trip_id,
        cast(null as string) as source_trip_id,

        service_type,
        vendor_id,
        rate_code_id,
        payment_type_id,

        pickup_datetime,
        dropoff_datetime,
        pickup_date,

        pickup_location_id,
        dropoff_location_id,

        passenger_count,
        trip_distance,

        fare_amount,
        tip_amount,
        tolls_amount,
        total_amount,

        duration_minutes,
        revenue_per_mile,
        is_airport_trip,
        store_and_fwd_flag,

        'batch' as record_source,
        cast(null as timestamp) as source_timestamp,
        1 as source_priority

    from {{ ref('stg_taxi_trips') }}

),

realtime_trips as (

    select
        trip_id,
        source_trip_id,

        service_type,
        vendor_id,
        rate_code_id,
        payment_type_id,

        pickup_datetime,
        dropoff_datetime,
        pickup_date,

        pickup_location_id,
        dropoff_location_id,

        passenger_count,
        trip_distance,

        fare_amount,
        tip_amount,
        tolls_amount,
        total_amount,

        duration_minutes,
        revenue_per_mile,
        is_airport_trip,
        store_and_fwd_flag,

        'realtime' as record_source,
        source_timestamp,
        2 as source_priority

    from {{ ref('stg_realtime_taxi_trips') }}

),

combined as (

    select * from batch_trips

    union all

    select * from realtime_trips

),

deduplicated as (

    select *
    from combined

    qualify row_number() over (
        partition by trip_id
        order by
            source_priority asc,
            source_timestamp desc
    ) = 1

)

select * except(source_priority)
from deduplicated
