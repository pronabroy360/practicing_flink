.PHONY: up down logs status topics generate-topics producer-proto test submit-flink-jobs

up:
	docker compose up -d

down:
	docker compose down -v

logs:
	docker compose logs -f

status:
	docker compose ps

topics:
	docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --list

# Explicit topic creation for deterministic demos (and so DLQ topic exists)
# Partition counts are chosen to look reasonable for a portfolio demo.
TOPIC_PARTITIONS_BASE ?= 6
TOPIC_PARTITIONS_OPTIONAL ?= 3
TOPIC_PARTITIONS_OUTPUT ?= 3
TOPIC_REPLICATION_FACTOR ?= 1

create-kafka-topics:
	@echo "Creating Kafka topics explicitly (replication_factor=$(TOPIC_REPLICATION_FACTOR))..."
	# Base event topics
	docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic patient_events --partitions $(TOPIC_PARTITIONS_BASE) --replication-factor $(TOPIC_REPLICATION_FACTOR)
	docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic encounter_events --partitions $(TOPIC_PARTITIONS_BASE) --replication-factor $(TOPIC_REPLICATION_FACTOR)
	docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic condition_events --partitions $(TOPIC_PARTITIONS_BASE) --replication-factor $(TOPIC_REPLICATION_FACTOR)
	docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic medication_events --partitions $(TOPIC_PARTITIONS_BASE) --replication-factor $(TOPIC_REPLICATION_FACTOR)
	# Optional topics (producer may not use them yet, but keeping them ready)
	docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic procedure_events --partitions $(TOPIC_PARTITIONS_OPTIONAL) --replication-factor $(TOPIC_REPLICATION_FACTOR)
	docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic claim_events --partitions $(TOPIC_PARTITIONS_BASE) --replication-factor $(TOPIC_REPLICATION_FACTOR)

	# DLQ (must be exactly: invalid_healthcare_events_dlq)
	docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic invalid_healthcare_events_dlq --partitions $(TOPIC_PARTITIONS_OUTPUT) --replication-factor $(TOPIC_REPLICATION_FACTOR)

	# Aggregates / output topics
	docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic encounter_5min_agg --partitions $(TOPIC_PARTITIONS_OUTPUT) --replication-factor $(TOPIC_REPLICATION_FACTOR)
	docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic condition_15min_agg --partitions $(TOPIC_PARTITIONS_OUTPUT) --replication-factor $(TOPIC_REPLICATION_FACTOR)
	docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic medication_10min_agg --partitions $(TOPIC_PARTITIONS_OUTPUT) --replication-factor $(TOPIC_REPLICATION_FACTOR)
	docker compose exec kafka kafka-topics --bootstrap-server kafka:9092 --create --if-not-exists --topic claim_anomaly_events --partitions $(TOPIC_PARTITIONS_OUTPUT) --replication-factor $(TOPIC_REPLICATION_FACTOR)

# ---------------------------------------------------------------------------
# Flink SQL submission
# ---------------------------------------------------------------------------

SQL_FILES = flink/sql/01_sources.sql \
            flink/sql/02_cleaning.sql \
            flink/sql/03_encounter_windows.sql \
            flink/sql/04_condition_windows.sql \
            flink/sql/05_medication_windows.sql \
            flink/sql/06_claim_anomalies.sql

_submit_flink_jobs_tmp := /tmp/portfolio_flink_submission.sql

submit-flink-jobs: $(SQL_FILES)
	@echo "=== Building combined Flink SQL submission file ==="
	@# Concatenate all SQL files in order
	@cat $(SQL_FILES) > $(_submit_flink_jobs_tmp)
	@# Replace CREATE TABLE with CREATE TABLE IF NOT EXISTS globally
	@sed -i '' 's/CREATE TABLE \(.*\)/CREATE TABLE IF NOT EXISTS \1/g' $(_submit_flink_jobs_tmp)
	@echo "=== Submitting to Flink SQL client ==="
	@# Print the generated script for review
	@echo "--- Combined SQL (first 50 lines) ---"
	@head -50 $(_submit_flink_jobs_tmp)
	@echo "---"
	@docker compose exec flink-jobmanager /opt/flink/bin/sql-client.sh -f $(_submit_flink_jobs_tmp)
	@rm -f $(_submit_flink_jobs_tmp)
	@echo "=== Done ==="

# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

test:
	cd /Users/pronabchandraroy/Desktop/Portfolio/practicing_flink && \
		PYTHONPATH=producer python3 -m pytest tests/ -v