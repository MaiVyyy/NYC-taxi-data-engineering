{{ config(materialized='table') }}

with bounds as (

    select
        timestamp_trunc(min(pickup_datetime), hour) as min_hour,
        timestamp_trunc(max(dropoff_datetime), hour) as max_hour

    from {{ ref('int_taxi_trips_unified') }}

),

time_spine as (

    select datetime_hour

    from bounds,
    unnest(
        generate_timestamp_array(
            min_hour,
            max_hour,
            interval 1 hour
        )
    ) as datetime_hour

)

select
    {{ dbt_utils.generate_surrogate_key(['datetime_hour']) }} as time_id,
    datetime_hour,
    date(datetime_hour) as date,
    extract(hour from datetime_hour) as hour,
    extract(day from datetime_hour) as day,
    extract(month from datetime_hour) as month,
    extract(quarter from datetime_hour) as quarter,
    extract(year from datetime_hour) as year,
    extract(dayofweek from datetime_hour) as day_of_week,
    extract(isoweek from datetime_hour) as iso_week,

    case
        when extract(dayofweek from datetime_hour) in (1, 7)
        then true
        else false
    end as is_weekend,

    case
        when extract(hour from datetime_hour) between 7 and 9
          or extract(hour from datetime_hour) between 17 and 19
        then true
        else false
    end as is_peak_hour

from time_spine