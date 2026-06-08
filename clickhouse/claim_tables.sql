-- ClickHouse: claim anomaly tables / sinks
-- (Defined fully in clickhouse/init.sql; this file is modular for portfolio clarity)

CREATE TABLE IF NOT EXISTS claim_anomaly_events (
  event_time DateTime64(3),
  patient_id String,
  claim_id String,
  claim_amount Float64,
  reason String
) ENGINE = MergeTree()
ORDER BY (event_time);
