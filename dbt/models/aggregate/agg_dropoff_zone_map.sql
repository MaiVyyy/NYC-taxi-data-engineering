CREATE OR REPLACE TABLE
  `project-10ac8fd3-a322-4114-ab1.nyc_taxi_gold_mart.agg_dropoff_zone_map`
AS
WITH trips_by_zone AS (
  SELECT
    SAFE_CAST(dropoff_location_id AS INT64) AS location_id,
    COUNT(*) AS total_trips
  FROM
    `project-10ac8fd3-a322-4114-ab1.nyc_taxi_gold_mart.fact_taxi_trips`
  WHERE
    dropoff_location_id IS NOT NULL
    AND record_source = 'batch'
  GROUP BY
    location_id
)

SELECT
  t.location_id,
  z.zone_name,
  z.borough,
  z.zone_geom,
  ST_Y(ST_CENTROID(z.zone_geom)) AS latitude,
  ST_X(ST_CENTROID(z.zone_geom)) AS longitude,
  t.total_trips
FROM
  trips_by_zone AS t
JOIN
  `bigquery-public-data.new_york_taxi_trips.taxi_zone_geom` AS z
ON
  t.location_id = SAFE_CAST(z.zone_id AS INT64);
