-- Chunk 2: ClickHouse Kafka Engine Bridge
-- Kafka Engine tables + MATERIALIZED VIEWs for all aggregate output topics

-- encounter_5min_agg_kafka -> encounter_5min_agg
CREATE TABLE IF NOT EXISTS encounter_5min_agg_kafka (
  window_start DateTime64(3),
  window_end DateTime64(3),
  encounter_class String,
  encounter_count UInt64,
  avg_duration_minutes Float64
) ENGINE = Kafka()
SETTINGS
  kafka_broker_list = 'kafka:9092',
  kafka_topic_list = 'encounter_5min_agg',
  kafka_group_name = 'clickhouse_bridge',
  kafka_format = 'JSONEachRow',
  kafka_skip_broken_messages = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS encounter_5min_agg_mv TO encounter_5min_agg AS
SELECT window_start, window_end, encounter_class, encounter_count, avg_duration_minutes
FROM encounter_5min_agg_kafka;

-- condition_15min_agg_kafka -> condition_15min_agg
CREATE TABLE IF NOT EXISTS condition_15min_agg_kafka (
  window_start DateTime64(3),
  window_end DateTime64(3),
  condition_code String,
  condition_description String,
  new_condition_records UInt64
) ENGINE = Kafka()
SETTINGS
  kafka_broker_list = 'kafka:9092',
  kafka_topic_list = 'condition_15min_agg',
  kafka_group_name = 'clickhouse_bridge',
  kafka_format = 'JSONEachRow',
  kafka_skip_broken_messages = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS condition_15min_agg_mv TO condition_15min_agg AS
SELECT window_start, window_end, condition_code, condition_description, new_condition_records
FROM condition_15min_agg_kafka;

-- medication_10min_agg_kafka -> medication_10min_agg
CREATE TABLE IF NOT EXISTS medication_10min_agg_kafka (
  window_start DateTime64(3),
  window_end DateTime64(3),
  medication_code String,
  medication_description String,
  prescription_count UInt64
) ENGINE = Kafka()
SETTINGS
  kafka_broker_list = 'kafka:9092',
  kafka_topic_list = 'medication_10min_agg',
  kafka_group_name = 'clickhouse_bridge',
  kafka_format = 'JSONEachRow',
  kafka_skip_broken_messages = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS medication_10min_agg_mv TO medication_10min_agg AS
SELECT window_start, window_end, medication_code, medication_description, prescription_count
FROM medication_10min_agg_kafka;

-- claim_anomaly_events_kafka -> claim_anomaly_events
CREATE TABLE IF NOT EXISTS claim_anomaly_events_kafka (
  event_time DateTime64(3),
  patient_id String,
  claim_id String,
  claim_amount Float64,
  reason String
) ENGINE = Kafka()
SETTINGS
  kafka_broker_list = 'kafka:9092',
  kafka_topic_list = 'claim_anomaly_events',
  kafka_group_name = 'clickhouse_bridge',
  kafka_format = 'JSONEachRow',
  kafka_skip_broken_messages = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS claim_anomaly_events_mv TO claim_anomaly_events AS
SELECT event_time, patient_id, claim_id, claim_amount, reason
FROM claim_anomaly_events_kafka;

-- invalid_healthcare_events_dlq_kafka -> invalid_healthcare_events_dlq
CREATE TABLE IF NOT EXISTS invalid_healthcare_events_dlq_kafka (
  event_time DateTime64(3),
  event_type String,
  raw_json String,
  reason String
) ENGINE = Kafka()
SETTINGS
  kafka_broker_list = 'kafka:9092',
  kafka_topic_list = 'invalid_healthcare_events_dlq',
  kafka_group_name = 'clickhouse_bridge',
  kafka_format = 'JSONEachRow',
  kafka_skip_broken_messages = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS invalid_healthcare_events_dlq_mv TO invalid_healthcare_events_dlq AS
SELECT event_time, event_type, raw_json, reason
FROM invalid_healthcare_events_dlq_kafka;