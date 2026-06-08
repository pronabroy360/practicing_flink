-- ClickHouse initialization
-- NOTE: Runs on first container startup (docker-entrypoint-initdb.d)

CREATE DATABASE IF NOT EXISTS synthea;

-- Basic tables for aggregates (kept minimal for portfolio usage)
CREATE TABLE IF NOT EXISTS encounter_5min_agg (
  window_start DateTime64(3),
  window_end DateTime64(3),
  encounter_class String,
  encounter_count UInt64,
  avg_duration_minutes Float64
) ENGINE = MergeTree()
ORDER BY (window_start, encounter_class);

CREATE TABLE IF NOT EXISTS condition_15min_agg (
  window_start DateTime64(3),
  window_end DateTime64(3),
  condition_code String,
  condition_description String,
  new_condition_records UInt64
) ENGINE = MergeTree()
ORDER BY (window_start, condition_code);

CREATE TABLE IF NOT EXISTS medication_10min_agg (
  window_start DateTime64(3),
  window_end DateTime64(3),
  medication_code String,
  medication_description String,
  prescription_count UInt64
) ENGINE = MergeTree()
ORDER BY (window_start, medication_code);

CREATE TABLE IF NOT EXISTS claim_anomaly_events (
  event_time DateTime64(3),
  patient_id String,
  claim_id String,
  claim_amount Float64,
  reason String
) ENGINE = MergeTree()
ORDER BY (event_time);

CREATE TABLE IF NOT EXISTS invalid_healthcare_events_dlq (
  event_time DateTime64(3),
  event_type String,
  raw_json String,
  reason String
) ENGINE = MergeTree()
ORDER BY (event_time);
