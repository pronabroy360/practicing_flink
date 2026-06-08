-- Flink SQL: Claim anomaly detection
-- Input: claim_events
-- Output: claim_anomaly_events (Kafka topic) + optional DLQ handling

-- NOTE: This SQL is portfolio-oriented. For true 99th percentile logic, a more advanced
-- aggregation/stateful approach may be used in DataStream API or external sketching.
-- Here we implement:
-- 1) negative claim_amount -> anomaly
-- 2) missing encounter_id/patient_id -> anomaly
-- 3) simple high-amount threshold (configurable via constant) for demonstration

CREATE TABLE claim_anomaly_events (
  event_time TIMESTAMP(3),
  patient_id STRING,
  claim_id STRING,
  claim_amount DOUBLE,
  reason STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'claim_anomaly_events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

-- Constant threshold (demo). You can tune this after observing data.
-- Example: 10000.0
-- In a production system you would compute a rolling percentile or use z-scores.
INSERT INTO claim_anomaly_events
SELECT
  CURRENT_TIMESTAMP AS event_time,
  patient_id,
  claim_id,
  claim_amount,
  CASE
    WHEN claim_amount IS NULL THEN 'missing_claim_amount'
    WHEN claim_amount < 0 THEN 'negative_claim'
    WHEN patient_id IS NULL OR patient_id = '' THEN 'missing_patient_id'
    WHEN encounter_id IS NULL OR encounter_id = '' THEN 'claim_without_encounter_id'
    WHEN claim_amount > 200.0 THEN 'unusually_high_claim'
    ELSE 'unknown_anomaly'
  END AS reason
FROM claim_events
WHERE
  claim_amount IS NULL
  OR claim_amount < 0
  OR patient_id IS NULL OR patient_id = ''
  OR encounter_id IS NULL OR encounter_id = ''
  OR claim_amount > 200.0;
