{{ config(materialized='table') }}

with standardized as (

    select
        timestamp_trunc(
            safe.parse_timestamp('%Y-%m-%dT%H:%M', time),
            hour
        ) as datetime_hour,

        safe_cast(temperature_2m as float64) as temperature_c,
        safe_cast(precipitation as float64) as precipitation_mm,
        safe_cast(wind_speed_10m as float64) as wind_speed_kmh,
        safe_cast(relative_humidity_2m as float64) as humidity_pct

    from {{ source('staging', 'stg_weather') }}

),

deduplicated as (

    select *
    from standardized

    where datetime_hour is not null

    qualify row_number() over (
        partition by datetime_hour
        order by datetime_hour
    ) = 1

),

weather_rows as (

    select
        {{ dbt_utils.generate_surrogate_key(['datetime_hour']) }} as weather_id,

        datetime_hour,
        date(datetime_hour) as weather_date,
        extract(hour from datetime_hour) as weather_hour,

        temperature_c,
        precipitation_mm,
        wind_speed_kmh,
        humidity_pct,

        case
            when precipitation_mm > 5 then 'Heavy Rain'
            when precipitation_mm > 0 then 'Light Rain'
            when temperature_c < 0 then 'Freezing'
            else 'Clear'
        end as weather_condition

    from deduplicated

),

unknown_weather as (

    select
        'unknown_weather' as weather_id,
        timestamp('1900-01-01 00:00:00+00') as datetime_hour,
        date('1900-01-01') as weather_date,
        0 as weather_hour,

        cast(null as float64) as temperature_c,
        cast(null as float64) as precipitation_mm,
        cast(null as float64) as wind_speed_kmh,
        cast(null as float64) as humidity_pct,

        'Unknown' as weather_condition

)

select * from weather_rows

union all

select * from unknown_weather
