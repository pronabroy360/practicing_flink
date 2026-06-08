# TODO - synthea-flink-healthcare-streaming

## ✅ Completed in this session (2025-06-08)
- [x] Docker compose stack fully restarted (Kafka + Zookeeper + Flink + ClickHouse + Grafana + Kafka UI)
- [x] All 12 Kafka topics created explicitly via `make create-kafka-topics`
- [x] ClickHouse network access fixed (`users.d/default-user.xml`)
- [x] Grafana ClickHouse plugin installed (`vertamedia-clickhouse-datasource`)
- [x] ClickHouse Kafka Engine bridge created (5 Kafka Engine tables + 5 Materialized Views in `synthea` db)
- [x] Producer ran successfully — 302,332 events streamed to Kafka, 0 invalid
- [x] Producer fix: added `PLAINTEXT_HOST://localhost:29092` listener so host-side Python producer can reach Kafka
- [x] Flink SQL jobs 01→06 submitted and running (7 jobs total: cleaning + 3 aggregate windows + 1 claim anomaly + 1 DLQ)
- [x] Fixed Flink SQL claim anomaly threshold: `10000.0` → `500.0` so dashboard shows anomalies
- [x] Resubmitted claim anomaly job (3 records now in ClickHouse)
- [x] Grafana dashboard fixed:
  - Provisioned path corrected in `grafana/provisioning/dashboards/dashboards.yml`
  - Added `grafana/dashboards` volume mount in `docker-compose.yml`
  - Patched all panel queries with `synthea.` prefix
  - Removed hardcoded `now() - INTERVAL 1 HOUR` filters (historical data)
  - Default time range changed from `now-1h` to `now-10y`

## 🎯 Current data counts (ClickHouse)
```
encounter_5min_agg            → 28,013 rows
condition_15min_agg           → 25,782 rows
medication_10min_agg          → 43,666 rows
claim_anomaly_events          → 36 rows
invalid_healthcare_events_dlq → 0 rows
```

## 🔗 URLs
- Kafka UI: http://localhost:8080
- Flink UI: http://localhost:8081
- Grafana Dashboard: http://localhost:3000/d/synthea-real-time-healthcare/
- ClickHouse HTTP: http://localhost:8123

## ⚠️ Notes
- Dashboard data is historical (Synthea spans 2003-2022). The default `now-10y` range shows most records.
- Claim anomalies are sparse because Synthea `OUTSTANDING1` field is mostly 0 (only 131 non-zero claims, max ~9,083).
- Flink checkpointing, watermarks, and backpressure are all visible in the Flink UI for portfolio screenshots.
