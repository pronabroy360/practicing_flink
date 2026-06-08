-- Flink SQL sources for Kafka topics (JSON events)
-- Assumes you start Flink with the appropriate catalog settings.

-- Common note:
-- - event_time / start_time fields drive event-time + watermarks
-- - Adjust field names if your producer JSON differs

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

CREATE TABLE condition_events (
    event_type STRING,
    condition_id STRING,
    patient_id STRING,
    condition_code STRING,
    condition_description STRING,
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'condition_events',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-healthcare-conditions',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

CREATE TABLE medication_events (
    event_type STRING,
    medication_id STRING,
    patient_id STRING,
    medication_code STRING,
    medication_description STRING,
    event_time TIMESTAMP(3),
    quantity DOUBLE,
    WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'medication_events',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-healthcare-medications',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

CREATE TABLE claim_events (
    event_type STRING,
    claim_id STRING,
    patient_id STRING,
    encounter_id STRING,
    claim_amount DOUBLE,
    event_time TIMESTAMP(3)
) WITH (
    'connector' = 'kafka',
    'topic' = 'claim_events',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'flink-healthcare-claims',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);
