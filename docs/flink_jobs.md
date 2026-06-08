# Flink Jobs (SQL)

## Where to find jobs
- `flink/sql/01_sources.sql`
- `flink/sql/02_cleaning.sql`
- `flink/sql/03_encounter_windows.sql`
- `flink/sql/04_condition_windows.sql`
- `flink/sql/05_medication_windows.sql`
- `flink/sql/06_claim_anomalies.sql`

## Execution assumptions
- Start Flink stack via `docker compose up -d`
- Create Kafka topics (or rely on auto-create)
- Submit SQL jobs using Flink SQL client / or any Flink SQL execution mechanism you use locally.

> Note: These `.sql` files are written for **Apache Flink SQL**.
> Some IDE SQL validators may show false syntax errors.

## Job intent mapping
- **01_sources.sql**: Kafka source table definitions for JSON events
- **02_cleaning.sql**: producer/DQ cleanup + DLQ routing
- **03_encounter_windows.sql**: 5-minute tumbling windows aggregations for encounters
- **04_condition_windows.sql**: 15-minute window aggregations for condition burden + top-N
- **05_medication_windows.sql**: 10-minute tumbling window aggregation for medication trends
- **06_claim_anomalies.sql**: claim anomaly detection output to `claim_anomaly_events`

## Event time & watermarks
- Event-time fields come from Synthea data:
  - encounters: `start_time`
  - conditions: `event_time`
  - medications: `event_time`
  - claims: `event_time`
- Watermarks are configured in the SQL job execution layer (via Flink SQL constructs or window DESCRIPTOR patterns).

## Checkpointing / exactly-once
- The stack uses Flink with checkpointing enabled in `docker-compose.yml`.
- Exactly-once end-to-end depends on Kafka + sink connector capabilities.
