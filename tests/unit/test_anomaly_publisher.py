import json
from unittest.mock import Mock

import pandas as pd
import pytest

from src.streaming.anomaly_publisher import (
    _serialize_anomalies,
    write_anomaly_batch,
)
from src.streaming.config import TOPIC_ANOMALIES


def _anomaly(**updates):
    row = {
        "sensor_id": "CAP_001",
        "timestamp": "2026-01-01T12:00:00Z",
        "measurement": "pm2_5",
        "value": 51.0,
        "anomaly_type": "above_upper_bound",
        "severity": "high",
        "rule_code": "pm2_5_above_upper_bound",
        "description": "pm2_5 above configured upper bound 50.0",
        "source_topic": "raw_data",
        "source_partition": 2,
        "source_offset": 41,
    }
    row.update(updates)
    return row


class _Future:
    def __init__(self, error=None):
        self.error = error

    def get(self, timeout):
        if self.error:
            raise self.error


def test_serialization_uses_existing_eight_field_contract_and_source_identity():
    message = _serialize_anomalies(pd.DataFrame([_anomaly()]))[0]

    assert message["key"] == "CAP_001"
    assert tuple(message["value"]) == (
        "sensor_id",
        "timestamp",
        "measurement",
        "value",
        "anomaly_type",
        "severity",
        "rule_code",
        "description",
    )
    assert json.loads(json.dumps(message["value"]))["rule_code"] == (
        "pm2_5_above_upper_bound"
    )
    assert message["headers"] == [
        ("source_topic", b"raw_data"),
        ("source_partition", b"2"),
        ("source_offset", b"41"),
    ]


def test_serialization_rejects_missing_anomaly_fields_or_identity():
    with pytest.raises(ValueError, match="missing fields"):
        _serialize_anomalies(pd.DataFrame([{"sensor_id": "CAP_001"}]))
    with pytest.raises(ValueError, match="source identity"):
        _serialize_anomalies(
            pd.DataFrame([{key: value for key, value in _anomaly().items()
                           if key != "source_offset"}])
        )


def test_write_anomaly_batch_waits_for_confirmed_sends_and_flushes():
    producer = Mock()
    producer.send.return_value = _Future()

    count = write_anomaly_batch(pd.DataFrame([_anomaly()]), producer)

    assert count == 1
    producer.send.assert_called_once_with(
        TOPIC_ANOMALIES,
        key="CAP_001",
        value=_serialize_anomalies(pd.DataFrame([_anomaly()]))[0]["value"],
        headers=[
            ("source_topic", b"raw_data"),
            ("source_partition", b"2"),
            ("source_offset", b"41"),
        ],
    )
    producer.flush.assert_called_once_with()


def test_write_anomaly_batch_propagates_publish_failure_and_handles_empty_batch():
    producer = Mock()
    producer.send.return_value = _Future(RuntimeError("Kafka unavailable"))

    with pytest.raises(RuntimeError, match="Kafka unavailable"):
        write_anomaly_batch(pd.DataFrame([_anomaly()]), producer)
    producer.flush.assert_not_called()

    empty_producer = Mock()
    assert write_anomaly_batch(pd.DataFrame(), empty_producer) == 0
    empty_producer.send.assert_not_called()
