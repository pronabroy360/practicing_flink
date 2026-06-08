# Portfolio Write-up: Real-Time Synthetic Healthcare Streaming

## One-line CV
Built a real-time healthcare data engineering platform using Synthea synthetic EHR data, Kafka event streaming, Apache Flink event-time processing, ClickHouse OLAP storage, and Grafana dashboards for live patient encounter, disease, medication, and claim analytics.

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

## Screenshot Checklist
### Flink UI (http://localhost:8081)
- Running jobs / job graph
- Operator backpressure view (hot operators)
- Checkpointing page (successful checkpoints, durations)
- Watermarks page/metrics (event-time progress)

### Kafka UI (http://localhost:8080)
- Topic creation / message flow sanity checks
- Presence of DLQ topic

### Grafana (http://localhost:3000)
- Encounters per minute
- Top conditions
- Medication usage trend (if enabled in your SQL)
- High-cost claim anomaly feed
- Invalid events count (DLQ volume)

## Demo Video (2 minutes - outline)
1. Generate dataset (briefly show `du -sh output/`)
2. Start infrastructure: `docker compose up -d`
3. Start Python producer: `python producer/csv_to_kafka.py ...`
4. Submit Flink SQL jobs (show job running in Flink UI)
5. Show:
   - checkpointing + watermark progression
   - Grafana panels updating in near-real time
6. Show DLQ growing when invalid records are encountered

## Notes (portfolio safety + reproducibility)
- Synthea generates realistic synthetic records, not real patient data.
- The dataset generation avoids downloading the full SyntheticMass bulk archive (≈21GB).
