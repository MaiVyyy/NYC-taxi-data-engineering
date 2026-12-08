{{ config(materialized='table') }}

select
    {{ dbt_utils.generate_surrogate_key(['rate_code_id']) }} as rate_code_key,
    rate_code_id,

    case rate_code_id
        when 1 then 'Standard rate'
        when 2 then 'JFK'
        when 3 then 'Newark'
        when 4 then 'Nassau or Westchester'
        when 5 then 'Negotiated fare'
        when 6 then 'Group ride'
        when 99 then 'Unknown / Unspecified'
        else 'Other'
    end as rate_code_description

from (
    select distinct rate_code_id
    from {{ ref('int_taxi_trips_unified') }}
    where rate_code_id is not null
)