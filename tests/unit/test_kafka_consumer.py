from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from kafka.structs import TopicPartition

import src.streaming.kafka_consumer as kafka_consumer
from src.streaming.config import (
    KAFKA_BATCH_POLL_TIMEOUT_MS,
    KAFKA_BATCH_SIZE,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP_ID,
    KAFKA_STARTING_OFFSETS,
    TOPIC_RAW,
)


def _record(topic, partition, offset):
    return SimpleNamespace(topic=topic, partition=partition, offset=offset)


def test_create_worker_consumer_uses_manual_batch_offset_management():
    with patch.object(kafka_consumer, "KafkaConsumer") as factory:
        kafka_consumer.create_worker_consumer()

    factory.assert_called_once_with(
        TOPIC_RAW,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_CONSUMER_GROUP_ID,
        auto_offset_reset=KAFKA_STARTING_OFFSETS,
        enable_auto_commit=False,
        max_poll_records=KAFKA_BATCH_SIZE,
    )


@pytest.mark.parametrize("batch_size", [0, -1, True])
def test_create_worker_consumer_rejects_invalid_batch_size(batch_size):
    with pytest.raises(ValueError, match="positive integer"):
        kafka_consumer.create_worker_consumer(batch_size=batch_size)


def test_poll_batch_flattens_partition_results_and_applies_limits():
    first = _record("raw_data", 0, 4)
    second = _record("raw_data", 1, 8)
    consumer = Mock()
    consumer.poll.return_value = {
        TopicPartition("raw_data", 0): [first],
        TopicPartition("raw_data", 1): [second],
    }

    records = kafka_consumer.poll_batch(
        consumer,
        batch_size=25,
        timeout_ms=300,
    )

    assert records == [first, second]
    consumer.poll.assert_called_once_with(timeout_ms=300, max_records=25)


@pytest.mark.parametrize(
    ("batch_size", "timeout_ms", "message"),
    [(0, 1, "batch_size"), (1, -1, "timeout_ms")],
)
def test_poll_batch_rejects_invalid_poll_settings(batch_size, timeout_ms, message):
    with pytest.raises(ValueError, match=message):
        kafka_consumer.poll_batch(Mock(), batch_size=batch_size, timeout_ms=timeout_ms)


def test_commit_batch_commits_the_next_offset_after_each_partition_maximum():
    consumer = Mock()
    kafka_consumer.commit_batch(
        consumer,
        [
            _record("raw_data", 0, 5),
            _record("raw_data", 0, 3),
            _record("raw_data", 1, 10),
        ],
    )

    offsets = consumer.commit.call_args.kwargs["offsets"]
    assert offsets[TopicPartition("raw_data", 0)].offset == 6
    assert offsets[TopicPartition("raw_data", 1)].offset == 11


def test_commit_batch_does_not_commit_empty_records():
    consumer = Mock()

    kafka_consumer.commit_batch(consumer, [])

    consumer.commit.assert_not_called()
