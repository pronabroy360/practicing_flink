-- Flink SQL: Medication trend 10-minute tumbling window
-- Input: medication_events
-- Output topic: medication_10min_agg

CREATE TABLE medication_10min_agg (
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  medication_code STRING,
  medication_description STRING,
  prescription_count BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'medication_10min_agg',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

INSERT INTO medication_10min_agg
SELECT
  window_start,
  window_end,
  medication_code,
  medication_description,
  COUNT(*) AS prescription_count
FROM TABLE(
  TUMBLE(
    TABLE medication_events,
    DESCRIPTOR(event_time),
    INTERVAL '10' MINUTES
  )
)
GROUP BY window_start, window_end, medication_code, medication_description;
