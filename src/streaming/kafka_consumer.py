"""Consommateur Kafka de test : lit et affiche les messages d'un topic.

Sert à vérifier la tâche DATA-04-08 : les événements publiés par le
producteur sont bien présents dans Kafka.
"""

from __future__ import annotations

import argparse
import json
import sys

from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata, TopicPartition

from src.streaming.config import (
    KAFKA_BATCH_POLL_TIMEOUT_MS,
    KAFKA_BATCH_SIZE,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP_ID,
    KAFKA_STARTING_OFFSETS,
    TOPIC_RAW,
)


def create_worker_consumer(
    *,
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    topic: str = TOPIC_RAW,
    group_id: str = KAFKA_CONSUMER_GROUP_ID,
    batch_size: int = KAFKA_BATCH_SIZE,
) -> KafkaConsumer:
    """Create the DATA-05 consumer with manual offset commits."""
    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size < 1:
        raise ValueError("batch_size must be a positive integer")
    if not topic:
        raise ValueError("topic must not be empty")
    if not group_id:
        raise ValueError("group_id must not be empty")
    return KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset=KAFKA_STARTING_OFFSETS,
        enable_auto_commit=False,
        max_poll_records=batch_size,
    )


def poll_batch(
    consumer: KafkaConsumer,
    *,
    batch_size: int = KAFKA_BATCH_SIZE,
    timeout_ms: int = KAFKA_BATCH_POLL_TIMEOUT_MS,
) -> list:
    """Poll at most one configured batch and flatten partition groups."""
    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size < 1:
        raise ValueError("batch_size must be a positive integer")
    if not isinstance(timeout_ms, int) or isinstance(timeout_ms, bool) or timeout_ms < 0:
        raise ValueError("timeout_ms must be a non-negative integer")
    records_by_partition = consumer.poll(
        timeout_ms=timeout_ms,
        max_records=batch_size,
    )
    return [
        record
        for partition_records in records_by_partition.values()
        for record in partition_records
    ]


def commit_batch(consumer: KafkaConsumer, records: list) -> None:
    """Commit only offsets following the highest record processed per partition."""
    next_offsets: dict[TopicPartition, OffsetAndMetadata] = {}
    for record in records:
        partition = TopicPartition(record.topic, record.partition)
        next_offset = record.offset + 1
        committed = next_offsets.get(partition)
        if committed is None or next_offset > committed.offset:
            next_offsets[partition] = OffsetAndMetadata(next_offset, "", -1)
    if next_offsets:
        consumer.commit(offsets=next_offsets)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Lit et affiche les messages d'un topic Kafka."
    )
    parser.add_argument(
        "--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS,
        help="Adresse du broker Kafka (défaut : localhost:9092).",
    )
    parser.add_argument(
        "--topic", default=TOPIC_RAW,
        help="Topic à lire (défaut : raw_data).",
    )
    parser.add_argument(
        "--max-messages", type=int, default=10,
        help="Nombre de messages à lire avant de s'arrêter (défaut : 10).",
    )
    parser.add_argument(
        "--timeout-ms", type=int, default=5000,
        help="Délai d'attente sans message avant arrêt (défaut : 5000 ms).",
    )
    args = parser.parse_args(argv)

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers,
        group_id="data04-test-reader",
        auto_offset_reset="earliest",   # relit depuis le début du topic
        enable_auto_commit=False,       # ne commite pas : chaque run relit tout
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k is not None else None,
    )

    count = 0
    try:
        while count < args.max_messages:
            records = consumer.poll(timeout_ms=args.timeout_ms)
            if not records:
                print("Aucun message supplémentaire reçu — arrêt de la lecture.")
                break
            for partition, messages in records.items():
                for message in messages:
                    print(
                        f"[partition={message.partition} offset={message.offset}] "
                        f"key={message.key}"
                    )
                    print(json.dumps(message.value, ensure_ascii=False))
                    count += 1
                    if count >= args.max_messages:
                        break
                if count >= args.max_messages:
                    break
    finally:
        consumer.close()

    print(f"\n{count} message(s) lu(s) depuis le topic {args.topic!r}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())