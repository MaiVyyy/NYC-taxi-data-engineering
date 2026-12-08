{{ config(materialized='table') }}

with standardized as (

    select
        safe_cast(holiday_date as date) as holiday_date,
        trim(holiday_name) as holiday_name,
        trim(holiday_local_name) as holiday_local_name,
        trim(country_code) as country_code,
        safe_cast(is_global as bool) as is_global

    from {{ source('staging', 'stg_holidays') }}

    where safe_cast(holiday_date as date) is not null

),

deduplicated as (

    select *
    from standardized

    qualify row_number() over (
        partition by holiday_date
        order by
            is_global desc,
            holiday_name,
            holiday_local_name
    ) = 1

)

select
    {{ dbt_utils.generate_surrogate_key(['holiday_date']) }} as holiday_id,
    holiday_date,
    holiday_name,
    holiday_local_name,
    country_code,
    is_global,
    true as is_holiday

from deduplicated