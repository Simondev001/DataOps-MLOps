"""Consommateur Kafka de test : lit et affiche les messages d'un topic.

Sert à vérifier la tâche DATA-04-08 : les événements publiés par le
producteur sont bien présents dans Kafka.
"""

from __future__ import annotations

import argparse
import json
import sys

from kafka import KafkaConsumer

from src.streaming.config import KAFKA_BOOTSTRAP_SERVERS, TOPIC_RAW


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