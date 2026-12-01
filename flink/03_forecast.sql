INSERT INTO demand_forecast
SELECT
  CONCAT(part_id, '-', warehouse_id, '-', CAST(forecast_result[1][1] AS STRING)) AS `key`,
  part_id,
  warehouse_id,
  window_start,
  forecast_result[1][1] AS forecast_ts,
  GREATEST(forecast_result[1][2], 0.0) AS forecast_mean,
  GREATEST(forecast_result[1][3], 0.0) AS forecast_q10,
  GREATEST(forecast_result[1][4], 0.0) AS forecast_q90
FROM (
  SELECT
    part_id,
    warehouse_id,
    window_start,
    ML_FORECAST(
      CAST(demand_quantity AS DOUBLE),
      window_start,
      JSON_OBJECT(
        'horizon' VALUE 1,
        'minTrainingSize' VALUE 10,
        'maxTrainingSize' VALUE 40
      )
    ) OVER (
      PARTITION BY part_id, warehouse_id
      ORDER BY window_start
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS forecast_result
  FROM demand_per_minute
)
WHERE forecast_result IS NOT NULL
  AND forecast_result[1][1] IS NOT NULL;
