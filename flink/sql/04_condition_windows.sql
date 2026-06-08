-- Flink SQL: Condition burden 15-minute window (top 10)
-- Input: clean_encounter_events (not used here) -> condition events are directly used
-- For a stricter pipeline, you could add condition cleaning; for portfolio simplicity we compute from condition_events.

CREATE TABLE condition_15min_agg (
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  condition_code STRING,
  condition_description STRING,
  new_condition_records BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'condition_15min_agg',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

INSERT INTO condition_15min_agg
SELECT
  window_start,
  window_end,
  condition_code,
  condition_description,
  COUNT(*) AS new_condition_records
FROM TABLE(
  TUMBLE(
    TABLE condition_events,
    DESCRIPTOR(event_time),
    INTERVAL '15' MINUTES
  )
)
GROUP BY window_start, window_end, condition_code, condition_description;
