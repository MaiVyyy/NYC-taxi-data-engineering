CREATE SCHEMA IF NOT EXISTS
`project-10ac8fd3-a322-4114-ab1.nyc_taxi_realtime`
OPTIONS (
  location = "US",
  description = "NYC Taxi realtime CDC data"
);

CREATE TABLE IF NOT EXISTS
`project-10ac8fd3-a322-4114-ab1.nyc_taxi_realtime.realtime_taxi_trips`
(
  record_uuid STRING,
  read_timestamp TIMESTAMP,
  source_timestamp TIMESTAMP,
  source_object STRING,
  read_method STRING,
  stream_name STRING,
  schema_key STRING,

  source_table STRING,
  source_schema STRING,
  primary_keys ARRAY<STRING>,
  is_deleted BOOL,
  change_type STRING,
  tx_id INT64,
  lsn STRING,

  event_id INT64,
  trip_id STRING,
  service_type STRING,
  vendor_id INT64,
  pickup_datetime TIMESTAMP,
  dropoff_datetime TIMESTAMP,
  passenger_count INT64,
  trip_distance NUMERIC,
  pickup_location_id INT64,
  dropoff_location_id INT64,
  payment_type INT64,
  fare_amount NUMERIC,
  tip_amount NUMERIC,
  total_amount NUMERIC,
  event_type STRING,
  source_system STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP,

  gcs_bucket STRING,
  gcs_object STRING,
  gcs_generation STRING,
  pubsub_message_id STRING,
  processing_time TIMESTAMP
)
PARTITION BY DATE(source_timestamp)
CLUSTER BY service_type, pickup_location_id, change_type
OPTIONS (
  description = "Taxi CDC records processed by Apache Beam Dataflow"
);

CREATE TABLE IF NOT EXISTS
`project-10ac8fd3-a322-4114-ab1.nyc_taxi_realtime.realtime_taxi_errors`
(
  error_id STRING,
  pubsub_message_id STRING,
  gcs_bucket STRING,
  gcs_object STRING,
  gcs_generation STRING,
  error_stage STRING,
  error_message STRING,
  raw_message STRING,
  raw_record STRING,
  processing_time TIMESTAMP
)
PARTITION BY DATE(processing_time)
CLUSTER BY error_stage
OPTIONS (
  description = "Dead-letter records from the realtime pipeline"
);
