SELECT
  error_id,
  pubsub_message_id,
  gcs_object,
  error_stage,
  error_message,
  processing_time
FROM
  `project-10ac8fd3-a322-4114-ab1.nyc_taxi_realtime.realtime_taxi_errors`
ORDER BY
  processing_time DESC
LIMIT 20;
