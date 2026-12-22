"""Read-only checks for the DATA-06 consumer's committed Kafka offsets."""

from __future__ import annotations

import logging
import os

from kafka import KafkaAdminClient, KafkaConsumer
from kafka.errors import (
    CoordinatorLoadInProgressError, CoordinatorNotAvailableError,
    GroupIdNotFoundError, NotCoordinatorError,
)
from kafka.structs import TopicPartition

from src.streaming.config import TOPIC_RAW

LOGGER = logging.getLogger(__name__)
DEFAULT_STREAMING_GROUP = "air-quality-data06-airflow"


def streaming_group() -> str:
    return os.getenv("DATA11_STREAMING_GROUP_ID", DEFAULT_STREAMING_GROUP)


def snapshot_offsets(bootstrap_servers: str, topic: str = TOPIC_RAW) -> list[dict]:
    """Capture exclusive end offsets without joining or committing to a group."""
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        enable_auto_commit=False,
        request_timeout_ms=15000,
        api_version_auto_timeout_ms=10000,
    )
    try:
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            raise RuntimeError(f"Kafka topic unavailable or without partitions: {topic}")
        keys = [TopicPartition(topic, p) for p in sorted(partitions)]
        ends = consumer.end_offsets(keys)
        starts = consumer.beginning_offsets(keys)
        return [
            {"topic": topic, "partition": key.partition,
             "end": ends[key], "empty": ends[key] == starts[key]}
            for key in keys
        ]
    finally:
        consumer.close()


def streaming_complete(bootstrap_servers: str, snapshot: list[dict], group: str) -> bool:
    """Check committed offsets against a fixed snapshot of the input topic."""
    if not snapshot or not group:
        raise ValueError("A non-empty snapshot and consumer group are required")
    keys = [TopicPartition(item["topic"], item["partition"]) for item in snapshot]
    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        request_timeout_ms=15000,
        api_version_auto_timeout_ms=10000,
    )
    try:
        try:
            offsets = admin.list_consumer_group_offsets(group, partitions=keys)
        except GroupIdNotFoundError:
            offsets = {}
        except (CoordinatorLoadInProgressError, CoordinatorNotAvailableError, NotCoordinatorError):
            LOGGER.info("Kafka group coordinator not ready for %s", group)
            return False
    finally:
        admin.close()
    for item, key in zip(snapshot, keys):
        committed = offsets.get(key)
        offset = committed.offset if committed is not None else -1
        if offset < item["end"] and not (offset < 0 and item["empty"]):
            LOGGER.info("Waiting for %s partition=%s committed=%s target=%s",
                        key.topic, key.partition, offset, item["end"])
            return False
    return True
