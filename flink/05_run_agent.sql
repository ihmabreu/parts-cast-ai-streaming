INSERT INTO reorder_decisions
SELECT
  CONCAT(p.part_id, '-', p.warehouse_id, '-', CAST(p.event_time AS STRING)) AS `key`,
  p.part_id,
  p.warehouse_id,
  p.event_time AS forecast_ts,
  agent.status,
  agent.response
FROM parts_usage /*+ OPTIONS('scan.startup.mode' = 'latest-offset') */ AS p,
LATERAL TABLE(
  AI_RUN_AGENT(
    'reorder_agent',
    CONCAT(
      'Evaluate a reorder recommendation for part_id=', p.part_id,
      ', warehouse_id=', p.warehouse_id,
      ', event_time=', CAST(p.event_time AS STRING),
      ', latest usage quantity=', CAST(p.quantity AS STRING),
      '. Query demand_forecast for the newest forecast for this part and warehouse, inventory for current stock, and suppliers for lead time, minimum order quantity, and price. Return a JSON recommendation only; do not place orders.'
    ),
    CONCAT(p.part_id, '-', p.warehouse_id, '-', CAST(p.event_time AS STRING))
  )
) AS agent(status, response)
WHERE p.quantity >= 8;
