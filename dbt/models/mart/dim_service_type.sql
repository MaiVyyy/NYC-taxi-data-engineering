{{ config(materialized='table') }}

select
    {{ dbt_utils.generate_surrogate_key(['service_type']) }} as service_type_id,
    service_type,

    case service_type
        when 'yellow' then 'Yellow Taxi'
        when 'green' then 'Green Taxi'
        else 'Other'
    end as service_name

from (
    select distinct service_type
    from {{ ref('int_taxi_trips_unified') }}
    where service_type is not null
)