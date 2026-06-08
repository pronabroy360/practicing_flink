-- ClickHouse: encounter-related tables / sinks
-- (Portions are defined in clickhouse/init.sql; this file is for modularity.)

CREATE TABLE IF NOT EXISTS encounter_5min_agg (
  window_start DateTime64(3),
  window_end DateTime64(3),
  encounter_class String,
  encounter_count UInt64,
  avg_duration_minutes Float64
) ENGINE = MergeTree()
ORDER BY (window_start, encounter_class);
