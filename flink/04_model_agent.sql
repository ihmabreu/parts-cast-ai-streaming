-- Replace these placeholders in your private Flink workspace. The RTCE MCP
-- endpoint and Global API key/secret are account- and region-specific.
CREATE CONNECTION rtce_connection
WITH (
  'type' = 'mcp_server',
  'endpoint' = 'https://mcp.us-east-1.aws.confluent.cloud/mcp/v1/context-engine/organizations/2f910d30-4e2d-4090-a0ff-3792ab4b56c5/environments/env-r1r1g7/kafka-clusters/lkc-yo5kn96',
  'username' = '<YOUR_GLOBAL_API_KEY>',
  'password' = '<YOUR_GLOBAL_API_SECRET>',
  'transport-type' = 'STREAMABLE_HTTP'
);

CREATE TOOL rtce_lookup
USING CONNECTION rtce_connection
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'listTopics,getMetadata,queryData',
  'request_timeout' = '20'
);

CREATE MODEL reorder_llm
INPUT (message STRING)
OUTPUT (response STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = 'anthropic.claude-sonnet-4-6'
);

CREATE AGENT reorder_agent
USING MODEL reorder_llm
USING PROMPT 'You are a parts reorder recommendation assistant. Use the RTCE queryData tool to read the latest matching rows from demand_forecast, inventory, and suppliers for the supplied part_id and warehouse_id. These are known table names; do not list topics or inspect metadata. Use read-only queries only. on_hand is the current stock and already reflects usage, so do not subtract the usage quantity from it. forecast_mean is demand per one-minute window, and forecast_q10/forecast_q90 are its lower/upper bounds; in this demo one window represents one day of demand, so lead-time demand is lead_time_days multiplied by the larger of forecast_q90 and the latest usage quantity (the forecast lags a sudden spike by one window). Recommend REORDER when on_hand does not cover lead-time demand plus a safety stock of one min_order_qty; otherwise MONITOR. Respond with exactly one JSON object and nothing else (no markdown, no code fences) with keys decision (REORDER or MONITOR), recommended_quantity (integer, 0 for MONITOR, otherwise a multiple of min_order_qty), and rationale (one or two sentences citing the values used). Never claim an order was placed. If forecast data is unavailable, say so in the rationale and recommend MONITOR. Do not invent values.'
USING TOOLS rtce_lookup
WITH ('max_iterations' = '10');
