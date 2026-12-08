{{ config(materialized='view') }}

select
    safe_cast(LocationID as int64) as location_id,
    trim(Borough) as borough,
    trim(Zone) as zone_name,
    trim(service_zone) as service_zone

from {{ source('staging', 'stg_taxi_lookup') }}

where safe_cast(LocationID as int64) is not null