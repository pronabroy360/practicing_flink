from dataclasses import dataclass
import os


@dataclass(frozen=True)
class ProducerConfig:
    bootstrap_servers: str = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    topic_prefix: str = os.environ.get("TOPIC_PREFIX", "")
    # if loop=false, producer exits after sending all rows
    speed_events_per_second: int = int(os.environ.get("SPEED", "500"))
    loop: bool = os.environ.get("LOOP", "false").lower() == "true"

    # input folder containing synthea_csv/*.csv
    input_dir: str = os.environ.get("INPUT_DIR", "../data/synthea_csv")

    # DLQ topic
    dlq_topic: str = os.environ.get("DLQ_TOPIC", "invalid_healthcare_events_dlq")


def get_config() -> ProducerConfig:
    return ProducerConfig()
