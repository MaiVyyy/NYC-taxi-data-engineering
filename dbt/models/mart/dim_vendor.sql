{{ config(materialized='table') }}

select
    {{ dbt_utils.generate_surrogate_key(['vendor_id']) }} as vendor_key,
    vendor_id,

    case vendor_id
        when 1 then 'Creative Mobile Technologies, LLC'
        when 2 then 'Curb Mobility, LLC'
        when 6 then 'Myle Technologies Inc.'
        else 'Unknown'
    end as vendor_name

from (
    select distinct vendor_id
    from {{ ref('int_taxi_trips_unified') }}
    where vendor_id is not null
)