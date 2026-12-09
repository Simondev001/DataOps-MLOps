"""Configuration partagée des clients Kafka du projet.

Les valeurs peuvent être surchargées via le fichier ``.env`` à la racine
du dépôt ou via des variables d'environnement.
"""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv


def _read_integer_setting(name: str, default: int, *, minimum: int) -> int:
    raw_value = os.getenv(name, str(default))
    try:
        value = int(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer >= {minimum}") from exc
    if value < minimum:
        raise ValueError(f"{name} must be an integer >= {minimum}")
    return value


# Charge le fichier .env situé à la racine du dépôt.
# (parents[2] remonte de src/streaming/config.py vers la racine.)
load_dotenv(Path(__file__).resolve().parents[2] / ".env")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_CONSUMER_GROUP_ID = os.getenv(
    "KAFKA_CONSUMER_GROUP_ID", "air-quality-data05-worker"
).strip()
if not KAFKA_CONSUMER_GROUP_ID:
    raise ValueError("KAFKA_CONSUMER_GROUP_ID must not be empty")
KAFKA_BATCH_SIZE = _read_integer_setting("KAFKA_BATCH_SIZE", 500, minimum=1)
KAFKA_BATCH_POLL_TIMEOUT_MS = _read_integer_setting(
    "KAFKA_BATCH_POLL_TIMEOUT_MS", 1000, minimum=0
)
KAFKA_STARTING_OFFSETS = os.getenv("DATAOPS_KAFKA_STARTING_OFFSETS", "latest")
if KAFKA_STARTING_OFFSETS not in {"earliest", "latest"}:
    raise ValueError("DATAOPS_KAFKA_STARTING_OFFSETS must be 'earliest' or 'latest'")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_CONNECT_PORT = int(
    os.getenv("POSTGRES_CONNECT_PORT", os.getenv("POSTGRES_PORT", "5432"))
)
POSTGRES_DB = os.getenv("POSTGRES_DB", "air_quality")
POSTGRES_USER = os.getenv("POSTGRES_USER", "air_quality")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "air_quality_dev")

TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "raw_data")
TOPIC_PROCESSED = os.getenv("KAFKA_TOPIC_PROCESSED", "processed_data")
TOPIC_ANOMALIES = os.getenv("KAFKA_TOPIC_ANOMALIES", "anomalies")
TOPIC_INVALID = os.getenv("KAFKA_TOPIC_INVALID", "invalid_events")

TOPICS = (TOPIC_RAW, TOPIC_PROCESSED, TOPIC_ANOMALIES, TOPIC_INVALID)


def validate_topic_configuration() -> None:
    """Fail early when Kafka topics are empty or collide with one another."""
    topics = {
        "KAFKA_TOPIC_RAW": TOPIC_RAW,
        "KAFKA_TOPIC_PROCESSED": TOPIC_PROCESSED,
        "KAFKA_TOPIC_ANOMALIES": TOPIC_ANOMALIES,
        "KAFKA_TOPIC_INVALID": TOPIC_INVALID,
    }
    invalid_names = [name for name, topic in topics.items() if not topic.strip()]
    if invalid_names:
        raise ValueError(
            f"Kafka topic names must not be empty: {', '.join(invalid_names)}"
        )

    collisions = sorted(
        topic
        for topic in set(topics.values())
        if list(topics.values()).count(topic) > 1
    )
    if collisions:
        raise ValueError(
            f"Kafka topic names must be distinct; duplicate: {', '.join(collisions)}"
        )
