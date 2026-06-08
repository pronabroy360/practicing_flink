# Kafka Producer (CSV → Healthcare Events)

Reads Synthea-generated CSV files from `data/synthea_csv/` and publishes JSON events to Kafka topics.

## Run
From repo root:
```bash
python -m venv producer/.venv
source producer/.venv/bin/activate
pip install -r producer/requirements.txt

# Start Kafka stack first
docker compose up -d

# Produce events
python producer/csv_to_kafka.py --input data/synthea_csv --speed 1000 --loop false
```

## Environment variables (optional)
- `KAFKA_BOOTSTRAP_SERVERS` (default: `localhost:9092`)
- `TOPIC_PREFIX` (default: empty)
- `DLQ_TOPIC` (default: `invalid_healthcare_events_dlq`)

## Expected CSV inputs (minimal set)
Place these files under:
`data/synthea_csv/`
- patients.csv
- encounters.csv
- conditions.csv
- medications.csv
- claims.csv

The mapper is intentionally portfolio-focused (may need small column-name tweaks depending on your Synthea export).
Invalid events are routed to:
`invalid_healthcare_events_dlq`
