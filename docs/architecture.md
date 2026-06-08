# Architecture (Real-Time Synthetic Healthcare Streaming)

## Portfolio Objective
Simulate a healthcare system where **synthetic patient/clinical events** are streamed in real time:
Synthea synthetic EHR data → Python producer → Kafka → Apache Flink → ClickHouse/PostgreSQL → Grafana + Flink UI.

This repo is designed for a **public portfolio** (Synthea generates realistic but not real patient records).

## Data Source (SyntheticMass / Synthea v2 approach)
- Do **not** download the full SyntheticMass bulk archive (≈21GB; exceeds limits).
- Generate a **local Synthea subset** under **5GB** using the open-source Synthea generator.

### Dataset generation (see also: docs/data_generation.md)
- Generate **30,000 patients** (start) and copy only required CSVs.
- If size is still small enough, increase to **50,000 patients**.

## End-to-End Flow
```text
┌────────────────────────────┐
│ Synthea CSV Dataset <5GB   │
│ patients, encounters, etc. │
└─────────────┬──────────────┘
              │
              v
┌────────────────────────────┐
│ Python Kafka Producer      │
│ Replays CSV as live events │
└─────────────┬──────────────┘
              │
              v
┌────────────────────────────┐
│ Kafka Topics               │
│ patient_events             │
│ encounter_events           │
│ condition_events           │
│ observation_events         │
│ medication_events          │
│ procedure_events           │
│ claim_events              │
│ invalid_healthcare_events_dlq │
│ encounter_5min_agg        │
│ condition_15min_agg       │
│ medication_10min_agg      │
│ claim_anomaly_events      │
│ patient_journey_events     │
└─────────────┬──────────────┘
              │
              v
┌────────────────────────────┐
│ Apache Flink               │
│ Cleaning                   │
│ Enrichment                 │
│ Event-time windows         │
│ Watermarks                 │
│ Tumbling/sliding windows   │
│ Stateful anomaly detection  │
└─────────────┬──────────────┘
              │
              v
┌────────────────────────────┐
│ ClickHouse                 │
│ Realtime OLAP tables       │
└─────────────┬──────────────┘
              │
              v
┌────────────────────────────┐
│ Grafana                    │
│ Live analytics dashboards   │
└────────────────────────────┘
```

## Kafka Topic Design
Create these topics (minimum set for portfolio analytics):
- `patient_events` (partition key: `patient_id`)
- `encounter_events` (partition key: `organization_id` or `patient_id`)
- `condition_events` (partition key: `condition_code`)
- `observation_events` (partition key: `observation_code`)
- `medication_events` (partition key: `medication_code`)
- `procedure_events` (if used)
- `claim_events` (partition key: `patient_id`)
- `invalid_healthcare_events_dlq` (DLQ for invalid records)

Aggregates / outputs:
- `encounter_5min_agg`
- `condition_15min_agg`
- `medication_10min_agg`
- `claim_anomaly_events`
- (optional) `patient_journey_events`

## Flink Jobs (Portfolio-Visible)
> Flink UI is for operational proof (jobs, watermarks, checkpoints, throughput, backpressure).  
> Business analytics are visualized in Grafana.

### Job 1: Healthcare event cleaner (data quality)
**Input:** `patient_events`, `encounter_events`, `condition_events`, `claim_events`  
**Output:** `clean_patient_events`, `clean_encounter_events`, `invalid_healthcare_events_dlq`

Validation rules (reject to DLQ):
- missing `patient_id`
- encounter end_time before start_time
- negative claim cost
- impossible age
- empty condition code
- malformed timestamp

### Job 2: Real-time encounter analytics (event-time tumbling window)
**Input:** `clean_encounter_events`  
**Logic:** 5-minute tumbling window grouped by `encounter_class`  
**Output:** `encounter_5min_agg`
- count
- avg duration

### Job 3: Disease burden analytics
**Input:** `condition_events`  
**Logic:** 15-minute window grouped by (`condition_code`, `condition_description`)  
**Output:** `condition_15min_agg`
- new condition record count
- rank top 10 (portfolio dashboard)

### Job 4: Medication trend analytics
**Input:** `medication_events`  
**Logic:** 10-minute window grouped by (`medication_code`, `medication_description`)  
**Output:** `medication_10min_agg`
- prescriptions count

### Job 5: Claim anomaly detector (fraud/high-cost feed)
**Input:** `claim_events`  
**Rules:**
- claim amount > 99th percentile (window-based)
- claim amount < 0
- too many claims per patient in short window
- claim without encounter_id
- claim without patient_id

**Output:** `claim_anomaly_events`

## Flink Concepts to Demonstrate (README-required)
- Kafka source/sink
- Event time (encounter start/stop timestamps)
- Watermarks (handle late/out-of-order data)
- Tumbling windows (5-min encounter count)
- Sliding windows (15-min disease trend)
- Stateful processing (track patient claim frequency)
- DLQ for invalid records
- Checkpointing (fault tolerance)
- Backpressure (Flink UI screenshots)
- Exactly-once discussion (Kafka/Flink/ClickHouse limitations)

## Docker Services (docker-compose)
Services used in this repo:
- Kafka + Zookeeper
- Kafka UI
- Flink JobManager + TaskManager
- ClickHouse
- Grafana
- Python producer

Local ports:
- Kafka UI: http://localhost:8080
- Flink UI: http://localhost:8081
- Grafana: http://localhost:3000
- ClickHouse HTTP: http://localhost:8123

## Repository Layout (target)
```text
synthea-flink-healthcare-streaming/
├── README.md
├── docker-compose.yml
├── Makefile
├── .env.example
├── data/
│   ├── raw/
│   ├── synthea_csv/
│   └── sample_events/
├── producer/
│   ├── csv_to_kafka.py
│   ├── event_mapper.py
│   ├── config.py
│   └── requirements.txt
├── flink/
│   ├── sql/
│   └── datastream/
├── clickhouse/
│   ├── init.sql
│   └── *.sql (optional table modules)
├── grafana/
│   ├── dashboards/
│   └── provisioning/
├── docs/
│   ├── architecture.md
│   ├── data_generation.md
│   ├── kafka_topics.md
│   └── flink_jobs.md
└── tests/
```

## Portfolio Screenshot Checklist (must capture)
Flink UI:
- Running jobs
- Operator graph (Kafka source → window aggregations → sinks)
- Watermarks page (or metrics showing watermark progression)
- Checkpoint page (successful checkpoints, durations)
- Backpressure page (hot operators)
- Throughput / records in-out

Kafka UI:
- Topics created (including DLQ)
- Message flow sanity checks

Grafana:
- Live encounters per minute
- Top conditions
- Medication usage trend
- High-cost claim anomaly feed
- Invalid event count / DLQ count

## Demo Video (outline)
Record a short ~2 minute demo:
1. Generate dataset (brief)
2. Start docker compose stack
3. Create topics (or show auto-create)
4. Run producer to stream events
5. Start Flink SQL/DataStream jobs
6. Show Flink UI: checkpoints + watermarks + throughput/backpressure
7. Show Grafana dashboard updating in real time
