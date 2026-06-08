-- Flink SQL: Healthcare event cleaner (minimal, self-contained)
-- Executable with: ./bin/sql-client.sh -f /opt/flink/sql/02_cleaning.sql

-- Sources
CREATE TABLE patient_events (
  event_type STRING,
  patient_id STRING,
  event_time TIMESTAMP(3),
  gender STRING,
  birth_date STRING,
  marital_status STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'patient_events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-healthcare-patients',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE encounter_events (
  event_type STRING,
  encounter_id STRING,
  patient_id STRING,
  organization_id STRING,
  encounter_class STRING,
  start_time TIMESTAMP(3),
  stop_time TIMESTAMP(3),
  base_encounter_cost DOUBLE,
  total_claim_cost DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'encounter_events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-healthcare-encounters',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

-- Sinks
CREATE TABLE clean_patient_events (
  event_type STRING,
  patient_id STRING,
  event_time TIMESTAMP(3),
  gender STRING,
  birth_date STRING,
  marital_status STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'clean_patient_events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-healthcare-clean-patients',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE clean_encounter_events (
  event_type STRING,
  encounter_id STRING,
  patient_id STRING,
  organization_id STRING,
  encounter_class STRING,
  start_time TIMESTAMP(3),
  stop_time TIMESTAMP(3),
  base_encounter_cost DOUBLE,
  total_claim_cost DOUBLE,
  WATERMARK FOR start_time AS start_time - INTERVAL '10' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'clean_encounter_events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-healthcare-clean-encounters',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE invalid_healthcare_events_dlq (
  event_time TIMESTAMP(3),
  event_type STRING,
  reason STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'invalid_healthcare_events_dlq',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-healthcare-dlq',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

-- Clean patient events
INSERT INTO clean_patient_events
SELECT
  event_type,
  patient_id,
  event_time,
  gender,
  birth_date,
  marital_status
FROM patient_events
WHERE patient_id IS NOT NULL AND patient_id <> '';

-- Clean encounters (simple filter)
INSERT INTO clean_encounter_events
SELECT
  event_type,
  encounter_id,
  patient_id,
  organization_id,
  encounter_class,
  start_time,
  stop_time,
  base_encounter_cost,
  total_claim_cost
FROM encounter_events
WHERE patient_id IS NOT NULL AND patient_id <> ''
  AND encounter_id IS NOT NULL AND encounter_id <> ''
  AND start_time IS NOT NULL
  AND stop_time IS NOT NULL
  AND stop_time >= start_time;

-- DLQ (constant reason for now, to keep parsing simple)
INSERT INTO invalid_healthcare_events_dlq
SELECT
  CURRENT_TIMESTAMP AS event_time,
  'encounter' AS event_type,
  'invalid_encounter' AS reason
FROM encounter_events
WHERE patient_id IS NULL OR patient_id = ''
   OR encounter_id IS NULL OR encounter_id = ''
   OR start_time IS NULL OR stop_time IS NULL
   OR stop_time < start_time;
