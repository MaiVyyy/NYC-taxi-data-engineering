SELECT
  event_id,
  trip_id,
  service_type,
  vendor_id,
  pickup_datetime,
  dropoff_datetime,
  trip_distance,
  total_amount,
  change_type,
  gcs_object,
  processing_time
FROM
  `project-10ac8fd3-a322-4114-ab1.nyc_taxi_realtime.realtime_taxi_trips`
ORDER BY
  processing_time DESC
LIMIT 20;
