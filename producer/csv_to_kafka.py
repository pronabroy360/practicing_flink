import argparse
import csv
import json
import os
import random
import time
from datetime import datetime
from typing import Dict, Iterable, List, Optional

from kafka import KafkaProducer

# Support running both as:
#   python producer/csv_to_kafka.py ...
#   python -m producer.csv_to_kafka ...
try:
    from .config import get_config
    from .event_mapper import (
        _get_case_insensitive,
        map_patient_row,
        map_encounter_row,
        map_condition_row,
        map_medication_row,
        map_claim_row,
        validate_event,
    )
except ImportError:  # pragma: no cover
    from config import get_config
    from event_mapper import (
        _get_case_insensitive,
        map_patient_row,
        map_encounter_row,
        map_condition_row,
        map_medication_row,
        map_claim_row,
        validate_event,
    )


def _iter_csv_dicts(path: str) -> Iterable[Dict[str, str]]:
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            yield row


def _read_csv_rows(path: str) -> List[Dict[str, str]]:
    import csv
    rows: List[Dict[str, str]] = []
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows.append(row)
    return rows


def _infer_file(patterns: List[str], base_dir: str) -> Optional[str]:
    for name in patterns:
        candidate = os.path.join(base_dir, name)
        if os.path.exists(candidate):
            return candidate
    return None


def _topic_name(cfg, base: str) -> str:
    return f"{cfg.topic_prefix}{base}"


def build_events_from_csv(input_dir: str) -> List[Dict]:
    """
    Build a list of events from available Synthea CSV files.
    This is intentionally simple for portfolio reproducibility.
    """
    patients_path = _infer_file(["patients.csv", "patient.csv"], input_dir)
    encounters_path = _infer_file(["encounters.csv", "encounter.csv"], input_dir)
    conditions_path = _infer_file(["conditions.csv", "condition.csv"], input_dir)
    medications_path = _infer_file(["medications.csv", "medication.csv"], input_dir)
    claims_path = _infer_file(["claims.csv", "claim.csv"], input_dir)

    events: List[Dict] = []

    if patients_path:
        import csv
        with open(patients_path, "r", encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                pid = _get_case_insensitive(row, "id", "patient_id", "patient")
                if not pid:
                    continue
                events.append(map_patient_row(row, pid))

    if encounters_path:
        import csv
        with open(encounters_path, "r", encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                events.append(map_encounter_row(row))

    if conditions_path:
        import csv
        with open(conditions_path, "r", encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                events.append(map_condition_row(row))

    if medications_path:
        import csv
        with open(medications_path, "r", encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                events.append(map_medication_row(row))

    if claims_path:
        import csv
        with open(claims_path, "r", encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                events.append(map_claim_row(row))

    return events


def produce_events(
    cfg,
    events: List[Dict],
) -> None:
    producer = KafkaProducer(
        bootstrap_servers=cfg.bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=10,
        retries=5,
        acks="all",
    )

    total = len(events)
    invalid = 0
    sent = 0

    # Shuffle for more “real-time looking” streams
    random.shuffle(events)

    for idx, event in enumerate(events, start=1):
        reason = validate_event(event)
        if reason is not None:
            invalid += 1
            dlq = {
                "event_time": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
                "event_type": event.get("event_type"),
                "raw_json": event,
                "reason": reason,
            }
            producer.send(_topic_name(cfg, cfg.dlq_topic), dlq)
        else:
            sent += 1
            et = event["event_type"]
            mapping = {
                "patient": "patient_events",
                "encounter": "encounter_events",
                "condition": "condition_events",
                "medication": "medication_events",
                "claim": "claim_events",
            }
            topic = _topic_name(cfg, mapping[et])
            producer.send(topic, event)

        # Rate limiting to simulate streaming
        if idx % 1000 == 0 or idx == total:
            print(f"[producer] progress {idx}/{total} sent={sent} invalid={invalid}")
        if cfg.speed_events_per_second > 0:
            time.sleep(1.0 / cfg.speed_events_per_second)

    producer.flush()
    print(f"[producer] done. total={total} sent={sent} invalid={invalid}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        required=False,
        default=get_config().input_dir,
        help="Input directory containing synthea_csv/*.csv",
    )
    parser.add_argument(
        "--speed",
        required=False,
        type=int,
        default=get_config().speed_events_per_second,
        help="Events per second (producer rate)",
    )
    parser.add_argument(
        "--loop",
        required=False,
        type=str,
        default=str(get_config().loop).lower(),
        help="true/false (replay dataset continuously)",
    )
    args = parser.parse_args()

    cfg = get_config()
    # ProducerConfig is a frozen dataclass; create a new one with overrides via dataclass type.
    try:
        from .config import ProducerConfig  # type: ignore
    except ImportError:  # pragma: no cover
        from config import ProducerConfig  # type: ignore

    cfg = ProducerConfig(
        bootstrap_servers=cfg.bootstrap_servers,
        topic_prefix=cfg.topic_prefix,
        speed_events_per_second=args.speed,
        loop=args.loop.lower() == "true",
        input_dir=args.input,
        dlq_topic=cfg.dlq_topic,
    )

    while True:
        events = build_events_from_csv(cfg.input_dir)
        if not events:
            raise SystemExit(
                f"No events found. Expected CSVs in {cfg.input_dir} "
                f"(patients.csv, encounters.csv, conditions.csv, medications.csv, claims.csv)."
            )

        produce_events(cfg, events)

        if not cfg.loop:
            break


if __name__ == "__main__":
    main()
