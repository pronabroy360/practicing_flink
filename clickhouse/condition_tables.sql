-- ClickHouse: condition-related tables / sinks
-- (Defined fully in clickhouse/init.sql; this file is modular for portfolio clarity)

CREATE TABLE IF NOT EXISTS condition_15min_agg (
  window_start DateTime64(3),
  window_end DateTime64(3),
  condition_code String,
  condition_description String,
  new_condition_records UInt64
) ENGINE = MergeTree()
ORDER BY (window_start, condition_code);
