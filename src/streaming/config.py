"""Configuration partagée des clients Kafka du projet.

Les valeurs peuvent être surchargées via le fichier ``.env`` à la racine
du dépôt ou via des variables d'environnement.
"""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

# Charge le fichier .env situé à la racine du dépôt.
# (parents[2] remonte de src/streaming/config.py vers la racine.)
load_dotenv(Path(__file__).resolve().parents[2] / ".env")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "raw_data")
TOPIC_PROCESSED = os.getenv("KAFKA_TOPIC_PROCESSED", "processed_data")
TOPIC_ANOMALIES = os.getenv("KAFKA_TOPIC_ANOMALIES", "anomalies")

TOPICS = (TOPIC_RAW, TOPIC_PROCESSED, TOPIC_ANOMALIES)