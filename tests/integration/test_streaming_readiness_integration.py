"""Opt-in Kafka test. Use a disposable broker, never the project broker."""

import os
import uuid

import pytest

BOOTSTRAP = os.getenv("DATAOPS_TEST_KAFKA_BOOTSTRAP")
if not BOOTSTRAP:
    pytest.skip("Disposable Kafka broker not configured", allow_module_level=True)

from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.admin import NewTopic
from kafka.structs import OffsetAndMetadata, TopicPartition

from src.batch.streaming_readiness import snapshot_offsets, streaming_complete


def test_snapshot_waits_for_committed_offsets():
    suffix = uuid.uuid4().hex
    topic, group = "data11_test_" + suffix, "data11_group_" + suffix
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP, api_version_auto_timeout_ms=10000)
    try:
        admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
        try:
            producer = KafkaProducer(bootstrap_servers=BOOTSTRAP)
            try:
                producer.send(topic, b"measurement", partition=0).get(timeout=15)
            finally:
                producer.close()
            snapshot = snapshot_offsets(BOOTSTRAP, topic)
            assert not streaming_complete(BOOTSTRAP, snapshot, group)
            consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP, group_id=group,
                                     enable_auto_commit=False)
            try:
                key = TopicPartition(topic, 0)
                consumer.assign([key])
                consumer.commit({key: OffsetAndMetadata(snapshot[0]["end"], "", -1)})
            finally:
                consumer.close()
            assert streaming_complete(BOOTSTRAP, snapshot, group)
        finally:
            admin.delete_topics([topic])
    finally:
        admin.close()
