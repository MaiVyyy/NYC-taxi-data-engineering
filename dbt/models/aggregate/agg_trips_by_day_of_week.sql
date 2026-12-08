CREATE OR REPLACE TABLE
  `project-10ac8fd3-a322-4114-ab1.nyc_taxi_gold_mart.agg_trips_by_day_of_week`
AS
SELECT
  MOD(EXTRACT(DAYOFWEEK FROM pickup_date) + 5, 7) + 1 AS day_order,
  FORMAT_DATE('%A', pickup_date) AS day_of_week,
  SUM(total_trips) AS total_trips
FROM
  `project-10ac8fd3-a322-4114-ab1.nyc_taxi_gold_mart.agg_trips_by_zone_hour`
GROUP BY
  day_order,
  day_of_week;
