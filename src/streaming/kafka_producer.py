"""Producteur Kafka : publie les événements du simulateur IoT dans raw_data.

Le producteur réutilise le générateur de capteurs existant
(src.ingestion.sensor_generator) pour produire des événements conformes au
contrat JSON du sujet, puis les publie dans le topic ``raw_data``.
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

from src.ingestion.sensor_generator import generate_sensors, simulate_capture
from src.streaming.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_RAW,
    TOPICS,
)


def ensure_topics(
    bootstrap_servers: str,
    topics: tuple[str, ...],
    *,
    num_partitions: int = 3,
    replication_factor: int = 1,
) -> None:
    """Crée les topics manquants (KRaft mono-nœud : replication_factor = 1)."""
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
    new_topics = [
        NewTopic(
            name=topic,
            num_partitions=num_partitions,
            replication_factor=replication_factor,
        )
        for topic in topics
    ]
    try:
        admin.create_topics(new_topics=new_topics, validate_only=False)
        print(f"Topics créés : {', '.join(topics)}")
    except TopicAlreadyExistsError:
        print("Les topics existent déjà.")
    finally:
        admin.close()


def make_producer(bootstrap_servers: str) -> KafkaProducer:
    """Construit un producteur qui sérialise les événements en JSON UTF-8."""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
        acks="all",
    )



def publish_events(
    producer: KafkaProducer,
    topic: str,
    events: list[dict[str, Any]],
) -> int:
    """Publie les événements et compte uniquement les messages confirmés."""
    futures = []

    for event in events:
        try:
            future = producer.send(
                topic,
                key=event.get("sensor_id"),
                value=event,
            )
            futures.append(future)
        except Exception as exc:
            print(f"Erreur lors de l'envoi : {exc}")

    published_count = 0

    for future in futures:
        try:
            future.get(timeout=10)
            published_count += 1
        except Exception as exc:
            print(f"Erreur lors de la confirmation : {exc}")

    producer.flush()

    return published_count

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Publie des événements IoT simulés dans le topic Kafka raw_data."
    )
    parser.add_argument(
        "--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS,
        help="Adresse du broker Kafka (défaut : localhost:9092).",
    )
    parser.add_argument(
        "--topic", default=TOPIC_RAW,
        help="Topic de destination (défaut : raw_data).",
    )
    parser.add_argument(
        "--sensors", type=int, default=5,
        help="Nombre de capteurs à simuler (défaut : 5).",
    )
    parser.add_argument(
        "--events-per-sensor", type=int, default=10,
        help="Mesures par capteur (défaut : 10).",
    )
    parser.add_argument(
        "--interval-seconds", type=int, default=60,
        help="Intervalle entre mesures (défaut : 60).",
    )
    parser.add_argument(
        "--create-topics", action="store_true",
        help="Crée les 3 topics du projet s'ils n'existent pas encore.",
    )
    args = parser.parse_args(argv)

    if args.create_topics:
        ensure_topics(args.bootstrap_servers, TOPICS)

    # Réutilise le simulateur existant (même API que la CLI du générateur).
    sensors = generate_sensors(args.sensors)
    events = simulate_capture(
        sensors,
        args.events_per_sensor,
        interval_seconds=args.interval_seconds,
    )

    producer = make_producer(args.bootstrap_servers)
    try:
        count = publish_events(producer, args.topic, events)
    finally:
        producer.close()

    print(f"{count} événements publiés dans le topic {args.topic!r}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())