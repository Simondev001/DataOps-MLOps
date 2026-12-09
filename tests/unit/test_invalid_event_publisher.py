import base64
from unittest.mock import Mock

import pandas as pd
import pytest

from src.streaming.invalid_event_publisher import (
    _serialize_invalid_events,
    write_invalid_batch,
)


class _Future:
    def __init__(self, error=None):
        self.error = error

    def get(self, timeout):
        assert timeout == 10
        if self.error:
            raise self.error


def _invalid(value=b"{"):
    return pd.DataFrame([{
        "value": value,
        "rejection_reason": "Malformed JSON",
        "topic": "raw_data",
        "partition": 2,
        "offset": 41,
        "key": b"sensor-1",
        "kafka_timestamp": 1767268800000,
    }])


def test_serialization_preserves_invalid_payload_and_source_identity():
    message = _serialize_invalid_events(_invalid())[0]

    assert message["key"] == "raw_data:2:41"
    assert message["value"]["rejection_reason"] == "Malformed JSON"
    assert message["value"]["value"] == {
        "encoding": "base64",
        "data": base64.b64encode(b"{").decode("ascii"),
    }
    assert message["value"]["source"]["key"]["encoding"] == "base64"
    assert message["value"]["source"]["offset"] == 41


def test_write_invalid_batch_waits_for_delivery_confirmation_and_flushes():
    producer = Mock()
    future = _Future()
    producer.send.return_value = future

    assert write_invalid_batch(_invalid(), producer) == 1

    producer.send.assert_called_once()
    assert producer.send.call_args.args[0] == "invalid_events"
    assert producer.send.call_args.kwargs["value"]["rejection_reason"] == "Malformed JSON"
    producer.flush.assert_called_once_with()


def test_write_invalid_batch_propagates_delivery_failure():
    producer = Mock()
    producer.send.return_value = _Future(RuntimeError("Kafka unavailable"))

    with pytest.raises(RuntimeError, match="Kafka unavailable"):
        write_invalid_batch(_invalid(), producer)

    producer.flush.assert_not_called()
