import json
from unittest.mock import Mock, patch

import pandas as pd
import pytest

import src.streaming.event_publisher as event_publisher
from src.streaming.event_publisher import (
    _serialize_processed_events,
    write_processed_batch,
)


def _event(**updates):
    row = {
        "sensor_id": "CAP_001",
        "timestamp": "2026-01-01T12:00:00Z",
        "latitude": 30.4,
        "longitude": -9.6,
        "pm2_5": 12.5,
        "pm10": 24.5,
        "no2": 18.2,
        "o3": 35.1,
        "temperature": 22.4,
        "humidity": 51.0,
        "status": "active",
        "topic": "raw_data",
        "partition": 2,
        "offset": 41,
        "key": b"CAP_001",
        "kafka_timestamp": 1767268800000,
    }
    row.update(updates)
    return row


class _Future:
    def __init__(self, error=None):
        self.error = error
        self.timeout = None

    def get(self, timeout):
        self.timeout = timeout
        if self.error:
            raise self.error


def test_serialization_preserves_processed_contract_and_source_identity():
    messages = _serialize_processed_events(pd.DataFrame([_event()]))

    assert len(messages) == 1
    message = messages[0]
    assert message["key"] == "CAP_001"
    assert tuple(message["value"]) == (
        "sensor_id",
        "timestamp",
        "latitude",
        "longitude",
        "pm2_5",
        "pm10",
        "no2",
        "o3",
        "temperature",
        "humidity",
        "status",
    )
    assert message["value"]["humidity"] == 51.0
    assert json.loads(json.dumps(message["value"]))["sensor_id"] == "CAP_001"
    assert message["headers"] == [
        ("source_topic", b"raw_data"),
        ("source_partition", b"2"),
        ("source_offset", b"41"),
    ]
    assert "topic" not in message["value"]
    assert "offset" not in message["value"]


def test_serialization_preserves_null_measurements_as_json_null():
    message = _serialize_processed_events(
        pd.DataFrame([_event(pm2_5=None, humidity=None)])
    )[0]

    encoded = json.dumps(message["value"], allow_nan=False)
    decoded = json.loads(encoded)
    assert decoded["pm2_5"] is None
    assert decoded["humidity"] is None


def test_serialization_rejects_missing_business_fields_or_identity():
    with pytest.raises(ValueError, match="missing fields"):
        _serialize_processed_events(pd.DataFrame([{"sensor_id": "CAP_001"}]))
    with pytest.raises(ValueError, match="source identity"):
        _serialize_processed_events(
            pd.DataFrame([{key: value for key, value in _event().items() if key != "offset"}])
        )


def test_write_processed_batch_waits_for_confirmed_sends_and_flushes():
    future = _Future()
    producer = Mock()
    producer.send.return_value = future

    count = write_processed_batch(pd.DataFrame([_event()]), producer)

    assert count == 1
    producer.send.assert_called_once_with(
        event_publisher.TOPIC_PROCESSED,
        key="CAP_001",
        value=_serialize_processed_events(pd.DataFrame([_event()]))[0]["value"],
        headers=[
            ("source_topic", b"raw_data"),
            ("source_partition", b"2"),
            ("source_offset", b"41"),
        ],
    )
    assert future.timeout == 10
    producer.flush.assert_called_once_with()


def test_write_processed_batch_propagates_publish_failure():
    producer = Mock()
    producer.send.return_value = _Future(RuntimeError("Kafka unavailable"))

    with pytest.raises(RuntimeError, match="Kafka unavailable"):
        write_processed_batch(pd.DataFrame([_event()]), producer)

    producer.flush.assert_not_called()


def test_write_processed_batch_handles_empty_batches_and_rejects_topic_collision():
    producer = Mock()
    assert write_processed_batch(pd.DataFrame(), producer) == 0
    producer.send.assert_not_called()

    with patch.object(event_publisher, "TOPIC_PROCESSED", event_publisher.TOPIC_RAW):
        with pytest.raises(ValueError, match="distinct"):
            write_processed_batch(pd.DataFrame(), producer)
