CREATE TABLE parts_usage (
  part_id STRING NOT NULL,
  warehouse_id STRING NOT NULL,
  quantity INT NOT NULL,
  event_time TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'value.format' = 'avro-registry'
);

CREATE TABLE inventory (
  `key` STRING NOT NULL,
  part_id STRING NOT NULL,
  warehouse_id STRING NOT NULL,
  on_hand INT NOT NULL,
  updated_at TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'connector' = 'confluent',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);

CREATE TABLE suppliers (
  `key` STRING NOT NULL,
  part_id STRING NOT NULL,
  supplier_id STRING NOT NULL,
  lead_time_days INT NOT NULL,
  min_order_qty INT NOT NULL,
  unit_price DOUBLE NOT NULL,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'connector' = 'confluent',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);

CREATE TABLE demand_forecast (
  `key` STRING NOT NULL,
  part_id STRING NOT NULL,
  warehouse_id STRING NOT NULL,
  window_start TIMESTAMP_LTZ(3) NOT NULL,
  forecast_ts TIMESTAMP_LTZ(3) NOT NULL,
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

CREATE TABLE reorder_decisions (
  `key` STRING NOT NULL,
  part_id STRING NOT NULL,
  warehouse_id STRING NOT NULL,
  forecast_ts TIMESTAMP_LTZ(3) NOT NULL,
  status STRING,
  response STRING,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH (`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'connector' = 'confluent',
  'key.format' = 'raw',
  'value.format' = 'avro-registry'
);
