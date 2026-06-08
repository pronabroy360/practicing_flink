# Kafka Topics

This repo streams Synthea-generated CSV rows into Kafka as JSON events, then consumes them using Flink.

## Topics (portfolio + pipeline)
Base event topics:
- `patient_events`
- `encounter_events`
- `condition_events`
- `observation_events` (optional for later)
- `medication_events`
- `procedure_events` (optional)
- `claim_events`

Operational / QA topics:
- `invalid_healthcare_events_dlq`  
  DLQ for invalid records rejected by producer validation and/or Flink cleaning job.

Aggregate/output topics:
- `encounter_5min_agg`
- `condition_15min_agg`
- `medication_10min_agg`
- `claim_anomaly_events`

## Suggested partition keys
- `patient_events`: `patient_id`
- `encounter_events`: `patient_id` or `organization_id` (pick one for consistent routing)
- `condition_events`: `condition_code`
- `observation_events`: `observation_code` (if used)
- `medication_events`: `medication_code`
- `claim_events`: `patient_id`
- `invalid_healthcare_events_dlq`: `event_type`
- Aggregates: window start + grouping key (or use a single partition for deterministic demos)

## Deterministic topic creation (recommended)
`docker-compose.yml` enables Kafka auto topic creation, but relying on auto-create makes the demo nondeterministic.
For a portfolio-friendly run, explicitly create the topics (including DLQ) before starting the producer/Flink jobs.

```bash
make create-kafka-topics
```

Notes:
- DLQ topic is **exactly**: `invalid_healthcare_events_dlq`
- Default partition counts are set in `Makefile` (override via env vars if needed):
  - base event topics: 6 partitions
  - output/aggregate/anomaly topics: 3 partitions
  - DLQ topic: 3 partitions
  - replication factor: 1
make create-kafka-topics
