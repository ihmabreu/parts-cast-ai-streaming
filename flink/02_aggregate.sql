CREATE VIEW demand_per_minute AS
SELECT
  window_start,
  window_end,
  part_id,
  warehouse_id,
  SUM(quantity) AS demand_quantity
FROM TABLE(
  TUMBLE(TABLE parts_usage, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
)
GROUP BY window_start, window_end, part_id, warehouse_id;
