{{ config(materialized='table') }}

select
    {{ dbt_utils.generate_surrogate_key(['payment_type_id']) }} as payment_type_key,
    payment_type_id,

    case payment_type_id
        when 0 then 'Not recorded / Unspecified'
        when 1 then 'Credit card'
        when 2 then 'Cash'
        when 3 then 'No charge'
        when 4 then 'Dispute'
        when 5 then 'Unknown'
        when 6 then 'Voided trip'
        else 'Other'
    end as payment_description

from (
    select distinct payment_type_id
    from {{ ref('int_taxi_trips_unified') }}
    where payment_type_id is not null
)