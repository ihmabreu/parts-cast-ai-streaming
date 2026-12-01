# PartsCast

PartsCast is a demo pipeline that forecasts the demand for spare parts in real time. It uses Confluent Cloud for Apache
Kafka, Flink, Streaming Agents, and Lightning Tables. All data is synthetic. PartsCast gives reorder recommendations. It
does not place orders, and it does not measure savings. [DEMO.md](DEMO.md) gives the steps of the demo and the expected
results.

## Architecture

```text
Python producer ──Avro──► parts_usage ──Flink one-minute windows──► ML_FORECAST (ARIMA)
                    ├──► inventory (compacted)                         │
                    └──► suppliers (compacted)                         ▼
                                                   Streaming Agent + RTCE MCP tools
                                                                  │
                                                                  ▼
                                                      reorder_decisions topic

Streamlit dashboard ──Lightning Tables SQL API──► inventory, demand_forecast,
                                                  reorder_decisions
```

The `inventory` and `suppliers` topics are compacted. A compacted topic keeps only the latest record for each key, so it
holds the current state. The `parts_usage` topic is append-only, which means that each usage event is a new record. The
`demand_forecast` and `reorder_decisions` topics are upsert tables. An upsert table replaces a record when a new record
has the same key.

Lightning Tables make these topics available to SQL queries. The Streaming Agent reads them through the Real-Time
Context Engine (RTCE). The agent connects to RTCE through MCP (Model Context Protocol, a standard way for an AI agent to
call tools). The agent can use the RTCE tools `listTopics`, `getMetadata`, and `queryData`. The dashboard reads the same
tables through the Lightning Tables SQL API.

## Requirements

- Python 3.10 or later
- A Confluent Cloud Kafka cluster and Schema Registry
- A Confluent Cloud Flink compute pool that can run `ML_FORECAST` and Confluent managed model inference
- Permission to enable Lightning Tables on the Kafka cluster
- The Confluent CLI, signed in to the target environment and cluster

## Setup

Run all commands from the repository root.

1. Install the dependencies in a virtual environment:

   ```bash
   python -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```

   The later steps use `python` and `streamlit` from this environment. If you open a new terminal, run
   `source .venv/bin/activate` again.

2. Copy `.env.example` to `.env`. Then set all values in `.env` for your Kafka cluster, Schema Registry, and Lightning
   Tables SQL API. Do not commit `.env`. The file contains secrets, and `.gitignore` excludes it.
3. Make sure that the model `anthropic.claude-sonnet-4-6` is in the list of supported models for your environment (
   `SHOW MODELS`). If it is not in the list, change `confluent.model` in `flink/04_model_agent.sql`.
4. Prepare the RTCE connection in `flink/04_model_agent.sql`. The file contains the RTCE endpoint for the PartsCast demo
   account. If you use a different account, replace the endpoint. Replace `<YOUR_GLOBAL_API_KEY>` and
   `<YOUR_GLOBAL_API_SECRET>` only in your private Flink workspace.
5. In Confluent Cloud Flink SQL, run the files `flink/01_tables.sql` to `flink/05_run_agent.sql` in numerical order.
6. Enable Lightning Tables for the five demo topics:

   ```bash
   bash lightning/enable.sh
   ```

   The script reads `CC_REGION`, `CONFLUENT_ENVIRONMENT_ID`, and `KAFKA_CLUSTER_ID` from `.env`. If your region is not
   `us-east-1`, set `ALLOW_NONDEMO_REGION=1` before you run the script. The script shows the target and waits for you to
   press Enter. Lightning Tables have usage-based charges, so make sure that the target is correct before you continue.

7. Start the synthetic producer:

   ```bash
   python -m producer.producer --history-buckets 30
   ```

   The producer first writes 30 minutes of demand history. Then it sends one live event every 20 seconds. It rotates
   through three parts, so each part gets one event per minute. This is the same rate as the history. Each live event
   also lowers the `on_hand` stock of its part in the `inventory` topic. The stock does not go below 0, and the producer
   does not restock.

   To add a demand spike, start the producer with the spike flags:

   ```bash
   python -m producer.producer --history-buckets 30 --spike-after 3 --spike-count 3
   ```

   With `--spike-after 3`, the spikes start after three live events. With `--spike-count 3`, the producer sends three
   spikes. Each spike goes to a random part. The producer uses each part one time, in random order, before it uses a
   part again. Thus, three spikes cover all three parts. To get the same order on each run, add `--seed <number>`. A usage
   event with `quantity >= 8` for any part starts one Streaming Agent run. Each run makes several model
   and RTCE calls, and these calls have usage-based charges. The agent statement reads `parts_usage` from the latest
   offset, so it skips the records that were already in the topic. It reacts only to spikes that the producer sends
   after the agent statement starts.

8. Start the dashboard:

   ```bash
   streamlit run dashboard/app.py
   ```

   The dashboard shows the current inventory, the ARIMA forecasts, and the agent recommendations. It reads `decision`,
   `recommended_quantity`, and `rationale` from the JSON in each agent response. The full responses are in the "Raw
   agent responses" section.

## How the forecast and the agent work

Flink adds up the usage for each part in one-minute windows. `ML_FORECAST` uses ARIMA, a statistical model that
forecasts a time series from its past values. It needs at least 10 completed windows for each part before it gives a
forecast. After you start the producer, wait for the first forecasts.

`AI_FORECAST` failed in the demo account with a permission or availability error. For this reason, PartsCast uses
`ML_FORECAST`. The Streaming Agent and Lightning Tables supply the Confluent Intelligence features that the challenge
requires.

The `demand_forecast` topic schema existed before the change to `ML_FORECAST`. Thus, the columns `forecast_q10` and
`forecast_q90` contain the lower and upper ARIMA confidence bounds. They are not statistical quantiles. The dashboard
shows them as `forecast_lower_bound` and `forecast_upper_bound`.

In this demo, one one-minute window represents one day of demand. The agent calculates the lead-time demand as
`lead_time_days × max(forecast_q90, latest spike quantity)`. It recommends a reorder when `on_hand` is less than the
lead-time demand plus a safety stock of one minimum order quantity. The forecast includes a spike only after the window
of the spike closes. Because the agent also uses the spike quantity, it reacts to the spike immediately. `ML_FORECAST`
can return values below 0, so the forecast statement sets negative values to 0.

## Stop the demo

Stop the continuous Flink statements when you do not use the demo. These statements are the forecast and agent `INSERT`
jobs. They have compute and inference charges while they run. Stop them in the Confluent Cloud console, or run this
command for each statement:

```bash
confluent flink statement stop <statement-name>
```

## Configuration

`.env.example` lists the names of all configuration values. Put the secrets in `.env` on your computer, or in the
Confluent Cloud UI. Do not commit secrets or send them in chat. The `CREATE CONNECTION` statement in
`flink/04_model_agent.sql` contains placeholders for the key and the secret. Replace them only in your private Flink
workspace.

## Submission answers

### What business problem does your app solve, who is affected, and what is the measurable benefit?

Getting to know what would be the spare-parts demand in the automotive sector would improve the dealer shops and parts
manufacturers daily operations (including the logistic industries associated) - that is why a real-time spare-parts
demand forecaster is a strategic application innovation for the automotive sector.

### Which does your app use?

- [x] Streaming Agents: `reorder_agent` runs on each high usage event (`quantity >= 8`) for any part. It then queries
  the latest forecast, inventory, and supplier data.
- [x] Lightning Tables: the agent reads the forecast, inventory, and supplier tables through RTCE. The dashboard reads
  the inventory, forecast, and decision tables through the Lightning Tables SQL API.

### Which Confluent connector(s) are you using?

PartsCast does not use a managed source or sink connector. The Python producer uses the Confluent Kafka Python client
and the Avro serializers for Schema Registry. Flink reads and writes the Kafka topics through the built-in Flink
connector of Confluent Cloud.

### Paste here your Flink stream processing query (if applicable)

All Flink SQL for this demo is in [`flink/`](flink/). Run the files in numerical order. The demand forecast uses the
built-in ARIMA function `ML_FORECAST` of Flink. The Streaming Agent uses Confluent managed model inference.

#### `flink/01_tables.sql`

```sql
CREATE TABLE parts_usage
(
    part_id      STRING NOT NULL,
    warehouse_id STRING NOT NULL,
    quantity     INT    NOT NULL,
    event_time   TIMESTAMP_LTZ(3) NOT NULL,
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
      'changelog.mode' = 'append',
      'connector' = 'confluent',
      'value.format' = 'avro-registry'
      );

CREATE TABLE inventory
(
    `key`        STRING NOT NULL,
    part_id      STRING NOT NULL,
    warehouse_id STRING NOT NULL,
    on_hand      INT    NOT NULL,
    updated_at   TIMESTAMP_LTZ(3) NOT NULL,
    PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'connector' = 'confluent',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);

CREATE TABLE suppliers
(
    `key`          STRING NOT NULL,
    part_id        STRING NOT NULL,
    supplier_id    STRING NOT NULL,
    lead_time_days INT    NOT NULL,
    min_order_qty  INT    NOT NULL,
    unit_price DOUBLE NOT NULL,
    PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'connector' = 'confluent',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);

CREATE TABLE demand_forecast
(
    `key`        STRING NOT NULL,
    part_id      STRING NOT NULL,
    warehouse_id STRING NOT NULL,
    window_start TIMESTAMP_LTZ(3) NOT NULL,
    forecast_ts  TIMESTAMP_LTZ(3) NOT NULL,
    forecast_mean DOUBLE,
    forecast_q10 DOUBLE,
    forecast_q90 DOUBLE,
    PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'connector' = 'confluent',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);

CREATE TABLE reorder_decisions
(
    `key`        STRING NOT NULL,
    part_id      STRING NOT NULL,
    warehouse_id STRING NOT NULL,
    forecast_ts  TIMESTAMP_LTZ(3) NOT NULL,
    status       STRING,
    response     STRING,
    PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'connector' = 'confluent',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);
```

#### `flink/02_aggregate.sql`

```sql
CREATE VIEW demand_per_minute AS
SELECT window_start,
       window_end,
       part_id,
       warehouse_id,
       SUM(quantity) AS demand_quantity
FROM TABLE(
        TUMBLE(TABLE parts_usage, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
     )
GROUP BY window_start, window_end, part_id, warehouse_id;
```

#### `flink/03_forecast.sql`

```sql
INSERT INTO demand_forecast
SELECT CONCAT(part_id, '-', warehouse_id, '-', CAST(forecast_result[1][1] AS STRING)) AS `key`,
       part_id,
       warehouse_id,
       window_start,
       forecast_result[1][1]                                                          AS forecast_ts,
       GREATEST(forecast_result[1][2], 0.0)                                           AS forecast_mean,
       GREATEST(forecast_result[1][3], 0.0)                                           AS forecast_q10,
       GREATEST(forecast_result[1][4], 0.0)                                           AS forecast_q90
FROM (SELECT part_id,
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
      FROM demand_per_minute)
WHERE forecast_result IS NOT NULL
  AND forecast_result[1][1] IS NOT NULL;
```

#### `flink/04_model_agent.sql`

```sql
-- Replace these placeholders in your private Flink workspace. The RTCE MCP
-- endpoint and Global API key/secret are account- and region-specific.
CREATE
CONNECTION rtce_connection
WITH (
  'type' = 'mcp_server',
  'endpoint' = 'https://mcp.us-east-1.aws.confluent.cloud/mcp/v1/context-engine/organizations/2f910d30-4e2d-4090-a0ff-3792ab4b56c5/environments/env-r1r1g7/kafka-clusters/lkc-yo5kn96',
  'username' = '<YOUR_GLOBAL_API_KEY>',
  'password' = '<YOUR_GLOBAL_API_SECRET>',
  'transport-type' = 'STREAMABLE_HTTP'
);

CREATE
TOOL rtce_lookup
USING CONNECTION rtce_connection
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'listTopics,getMetadata,queryData',
  'request_timeout' = '20'
);

CREATE
MODEL reorder_llm
INPUT (message STRING)
OUTPUT (response STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = 'anthropic.claude-sonnet-4-6'
);

CREATE
AGENT reorder_agent
USING MODEL reorder_llm
USING PROMPT 'You are a parts reorder recommendation assistant. Use the RTCE queryData tool to read the latest matching rows from demand_forecast, inventory, and suppliers for the supplied part_id and warehouse_id. These are known table names; do not list topics or inspect metadata. Use read-only queries only. on_hand is the current stock and already reflects usage, so do not subtract the usage quantity from it. forecast_mean is demand per one-minute window, and forecast_q10/forecast_q90 are its lower/upper bounds; in this demo one window represents one day of demand, so lead-time demand is lead_time_days multiplied by the larger of forecast_q90 and the latest usage quantity (the forecast lags a sudden spike by one window). Recommend REORDER when on_hand does not cover lead-time demand plus a safety stock of one min_order_qty; otherwise MONITOR. Respond with exactly one JSON object and nothing else (no markdown, no code fences) with keys decision (REORDER or MONITOR), recommended_quantity (integer, 0 for MONITOR, otherwise a multiple of min_order_qty), and rationale (one or two sentences citing the values used). Never claim an order was placed. If forecast data is unavailable, say so in the rationale and recommend MONITOR. Do not invent values.'
USING TOOLS rtce_lookup
WITH ('max_iterations' = '10');
```

#### `flink/05_run_agent.sql`

```sql
INSERT INTO reorder_decisions
SELECT CONCAT(p.part_id, '-', p.warehouse_id, '-', CAST(p.event_time AS STRING)) AS `key`,
       p.part_id,
       p.warehouse_id,
       p.event_time                                                              AS forecast_ts,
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
```

### Paste here your schema

The Avro value schemas for the producer and the sink tables are below. They are copies of the files in `schemas/`. The
`inventory`, `suppliers`, `demand_forecast`, and `reorder_decisions` topics use raw Kafka string keys. These keys are
not part of the Avro value schemas.

#### `schemas/parts_usage.avsc`

```json
{
  "type": "record",
  "name": "parts_usage_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {
      "name": "part_id",
      "type": "string"
    },
    {
      "name": "warehouse_id",
      "type": "string"
    },
    {
      "name": "quantity",
      "type": "int"
    },
    {
      "name": "event_time",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      }
    }
  ]
}
```

#### `schemas/inventory.avsc`

```json
{
  "type": "record",
  "name": "inventory_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {
      "name": "part_id",
      "type": "string"
    },
    {
      "name": "warehouse_id",
      "type": "string"
    },
    {
      "name": "on_hand",
      "type": "int"
    },
    {
      "name": "updated_at",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      }
    }
  ]
}
```

#### `schemas/suppliers.avsc`

```json
{
  "type": "record",
  "name": "suppliers_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {
      "name": "part_id",
      "type": "string"
    },
    {
      "name": "supplier_id",
      "type": "string"
    },
    {
      "name": "lead_time_days",
      "type": "int"
    },
    {
      "name": "min_order_qty",
      "type": "int"
    },
    {
      "name": "unit_price",
      "type": "double"
    }
  ]
}
```

#### `schemas/demand_forecast.avsc`

```json
{
  "type": "record",
  "name": "demand_forecast_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {
      "name": "part_id",
      "type": "string"
    },
    {
      "name": "warehouse_id",
      "type": "string"
    },
    {
      "name": "window_start",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      }
    },
    {
      "name": "forecast_ts",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      }
    },
    {
      "name": "forecast_mean",
      "type": [
        "null",
        "double"
      ],
      "default": null
    },
    {
      "name": "forecast_q10",
      "type": [
        "null",
        "double"
      ],
      "default": null
    },
    {
      "name": "forecast_q90",
      "type": [
        "null",
        "double"
      ],
      "default": null
    }
  ]
}
```

#### `schemas/reorder_decisions.avsc`

```json
{
  "type": "record",
  "name": "reorder_decisions_value",
  "namespace": "org.apache.flink.avro.generated.record",
  "fields": [
    {
      "name": "part_id",
      "type": "string"
    },
    {
      "name": "warehouse_id",
      "type": "string"
    },
    {
      "name": "forecast_ts",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      }
    },
    {
      "name": "status",
      "type": [
        "null",
        "string"
      ],
      "default": null
    },
    {
      "name": "response",
      "type": [
        "null",
        "string"
      ],
      "default": null
    }
  ]
}
```

### (Optional feedback) What feature in Confluent could make this project really easy?

Agents that run directly on table changes make this project much easier. Each item below is a problem that I found when
I built PartsCast, and a feature that removes it:

1. Agents that run on table changes. `AI_RUN_AGENT` does not accept an upsert table such as `demand_forecast` as input,
   because Flink requires deterministic input. I had to start the agent from raw usage events and let it look up the
   forecast through RTCE. An option to run an agent on each insert or update of a table can remove this workaround.
2. Error handling for each agent call. When one agent call failed with "Maximum iterations 4 exceeded", the full Flink
   statement stopped. An `on_error` option, as `AI_TOOL_INVOKE` already has, can keep the stream running. A dead-letter
   table (a table that stores the failed calls) can also help.
3. Structured output for agents. The prompt asks for one JSON object only, but the model still adds text around the
   JSON. A JSON schema for the agent response can remove the parsing code in `dashboard/recommendations.py`.
4. A built-in RTCE tool. To give the agent access to Lightning Tables, I created an MCP connection. I also put a Global
   API key and secret in a SQL statement. A built-in RTCE tool that uses the identity of the Flink statement can remove
   this key handling.
5. Producer schemas that match Flink tables. Flink registers Avro schemas with generated record names, for example
   `parts_usage_value` in the namespace `org.apache.flink.avro.generated.record`. My first producer schemas used other
   names, so Schema Registry rejected them. A command that exports the schema of a Flink table for a producer can
   prevent this mismatch.
6. Clear errors for feature availability. `AI_FORECAST` failed in my account with a permission or availability error, so
   I used `ML_FORECAST`. An error message that tells whether the account, the region, or a role blocks the function can
   save time.
7. Empty results from Lightning Tables. A query on a Lightning Table that has no data yet returns HTTP 400 with "Table
   data is not yet available". An empty result with zero rows can make client code simpler.
