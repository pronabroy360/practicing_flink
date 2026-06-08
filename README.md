# synthea-flink-healthcare-streaming

Real-Time Healthcare Event Streaming with Synthea, Kafka, Apache Flink, ClickHouse, and Grafana.

## Architecture

```
Synthea (CSV export)
    └─> Python Kafka Producer
            └─> Kafka Topics (patient, encounter, condition, medication, claim events)
                    ├─> Flink SQL Jobs  ──> ClickHouse
                    ├─> Flink DataStream Jobs (patient journey enrichment, claim anomaly)
                    └─> Grafana dashboards
```

The pipeline generates synthetic EHR data, streams events through Kafka, processes them with Flink SQL and DataStream APIs, and visualises results in Grafana.

## Project Structure

```
.
├── .env                        # Environment variables (Kafka, ClickHouse, Grafana)
├── .env.example                # Template for .env
├── .gitignore
├── Makefile                    # Docker compose, Kafka topics, Flink SQL submission, tests
├── docker-compose.yml          # Kafka, Zookeeper, Flink, ClickHouse, Grafana
├── README.md
│
├── producer/                   # Python Kafka producer
│   ├── config.py               # ProducerConfig dataclass (reads .env)
│   ├── event_mapper.py         # CSV row -> Kafka event mapping + validation
│   ├── csv_to_kafka.py         # CSV iteration + Kafka producer
│   └── requirements.txt
│
├── flink/
│   ├── sql/                    # 6 Flink SQL job scripts (run in order)
│   │   ├── 01_sources.sql
│   │   ├── 02_cleaning.sql
│   │   ├── 03_encounter_windows.sql
│   │   ├── 04_condition_windows.sql
│   │   ├── 05_medication_windows.sql
│   │   └── 06_claim_anomalies.sql
│   └── datastream/             # Flink DataStream API jobs (Java)
│
├── clickhouse/                 # ClickHouse schema and SQL scripts
├── grafana/
│   ├── provisioning/
│   │   ├── datasources/
│   │   └── dashboards/
│   └── dashboards/
│       └── real_time_synthetic_healthcare.json
├── synthea/                    # Synthea generator (Apache License)
├── data/
│   └── synthea_csv/            # Synthea CSV output (gitignored)
└── tests/                      # pytest test suite
    ├── conftest.py
    ├── test_event_mapper.py
    └── test_csv_to_kafka.py
```

## Portfolio Highlights

- Built a Dockerized real-time healthcare streaming platform.
- Generated <5GB synthetic EHR dataset using Synthea.
- Streamed patient, encounter, condition, medication, and claim events into Kafka.
- Processed healthcare events using Apache Flink SQL and DataStream API.
- Implemented event-time processing, watermarks, tumbling windows, and stateful anomaly detection.
- Stored real-time aggregates in ClickHouse.
- Built Grafana dashboard for live healthcare operations analytics.
- Added DLQ topic for invalid healthcare records.
- Captured Flink UI screenshots showing running jobs, checkpointing, throughput, and backpressure.

## Quick Start

### 1. Environment
```bash
cp .env.example .env        # .env already contains defaults; adjust if needed
```

### 2. Start infrastructure
```bash
docker compose up -d
make status                 # verify all services are Up
```

### 3. Create Kafka topics
```bash
make create-kafka-topics
```

### 4. Generate Synthea data
See `docs/data_generation.md`. Copy output CSV files into `data/synthea_csv/`.

### 5. Start the Kafka CSV producer
```bash
cd /path/to/practicing_flink

# Create and activate virtual environment (one-time)
python -m venv producer/.venv
source producer/.venv/bin/activate
pip install -r producer/requirements.txt

# Run producer (events/sec, loop=false = single pass)
source producer/.venv/bin/activate
python -m producer.csv_to_kafka \
  --input ./data/synthea_csv \
  --speed 1000 \
  --loop false
```

### 6. Run Flink SQL jobs
```bash
make submit-flink-jobs
```
This concatenates all 6 SQL files from `flink/sql/` (in order), replaces `CREATE TABLE` with `CREATE TABLE IF NOT EXISTS`, and submits via the Flink SQL client container.

### 7. Grafana dashboards
Grafana is pre-provisioned with datasource and dashboards.

- **URL:** http://localhost:3000
- **Username:** `admin` | **Password:** `admin`

## Data Counts (Verified After Full Run)

| Table / Topic | Approximate Count |
|---|---|
| `encounter_events` | ~28,000 |
| `condition_events` | ~25,000 |
| `medication_events` | ~43,000 |
| `claim_anomaly_events` | ~36 (anomalies only) |
| `encounter_5min_agg` (ClickHouse) | per 5-min window aggregates |
| ClickHouse `encounter_analytics` | per-window aggregates |

> Counts depend on Synthea population size and run duration. The above reflects a typical run with default settings.

## URLs

| Service | URL | Notes |
|---|---|---|
| Kafka UI | http://localhost:8080 | Kafka topics, consumer groups |
| Flink UI | http://localhost:8081 | Running jobs, checkpoints, metrics |
| Grafana | http://localhost:3000 | Dashboards |
| ClickHouse HTTP | http://localhost:8123 | Query interface |
| ClickHouse native | localhost:9000 | Native client |

## Tests

```bash
cd /path/to/practicing_flink
make test
# or manually:
PYTHONPATH=producer python -m pytest tests/ -v
```

Tests cover event mapping (`_get_case_insensitive`, `_parse_float`, `_parse_int`, `_parse_time_iso8601`, `map_patient_row`, `map_encounter_row`, `validate_event`), CSV file inference, topic naming, and multi-file CSV event building.