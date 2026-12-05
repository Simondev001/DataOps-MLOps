"""Configuration partagée des clients Kafka du projet.

Les valeurs peuvent être surchargées via le fichier ``.env`` à la racine
du dépôt ou via des variables d'environnement.
"""

from __future__ import annotations

import os
from pathlib import Path
import tempfile

from dotenv import load_dotenv

# Charge le fichier .env situé à la racine du dépôt.
# (parents[2] remonte de src/streaming/config.py vers la racine.)
load_dotenv(Path(__file__).resolve().parents[2] / ".env")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_STARTING_OFFSETS = os.getenv("DATAOPS_KAFKA_STARTING_OFFSETS", "latest")
if KAFKA_STARTING_OFFSETS not in {"earliest", "latest"}:
    raise ValueError("DATAOPS_KAFKA_STARTING_OFFSETS must be 'earliest' or 'latest'")
SPARK_IVY_CACHE_DIR = os.getenv(
    "SPARK_IVY_CACHE_DIR",
    str(
        Path(tempfile.gettempdir()) / "air-quality-dataops" / "ivy"
    ),
)

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_CONNECT_PORT = int(
    os.getenv("POSTGRES_CONNECT_PORT", os.getenv("POSTGRES_PORT", "5432"))
)
POSTGRES_DB = os.getenv("POSTGRES_DB", "air_quality")
POSTGRES_USER = os.getenv("POSTGRES_USER", "air_quality")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "air_quality_dev")
POSTGRES_MAX_CONNECTIONS = int(os.getenv("POSTGRES_MAX_CONNECTIONS", "4"))

TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "raw_data")
TOPIC_PROCESSED = os.getenv("KAFKA_TOPIC_PROCESSED", "processed_data")
TOPIC_ANOMALIES = os.getenv("KAFKA_TOPIC_ANOMALIES", "anomalies")

TOPICS = (TOPIC_RAW, TOPIC_PROCESSED, TOPIC_ANOMALIES)
