-- Flink SQL: Encounter 5-minute tumbling window aggregation
-- Input: clean_encounter_events
-- Output topic/table: encounter_5min_agg (Kafka)

CREATE TABLE encounter_5min_agg (
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  encounter_class STRING,
  encounter_count BIGINT,
  avg_duration_minutes DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'encounter_5min_agg',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json'
);

INSERT INTO encounter_5min_agg
SELECT
  window_start,
  window_end,
  encounter_class,
  COUNT(*) AS encounter_count,
  AVG(
    (TIMESTAMPDIFF(MINUTE, start_time, stop_time) * 1.0)
  ) AS avg_duration_minutes
FROM TABLE(
  TUMBLE(
    TABLE clean_encounter_events,
    DESCRIPTOR(start_time),
    INTERVAL '5' MINUTES
  )
)
GROUP BY window_start, window_end, encounter_class;
