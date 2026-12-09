import json
from types import SimpleNamespace

import pandas as pd
import pytest

from src.streaming.event_validation import (
    _validate_payload,
    validate_event_stream,
)


def _valid_event():
    return {
        "sensor_id": "CAP_001",
        "timestamp": "2026-01-01T12:00:00Z",
        "location": {"lat": 30.4, "lon": -9.6},
        "measurements": {
            "pm2_5": 12.3,
            "pm10": 24.5,
            "no2": 18.2,
            "o3": 35.1,
            "temperature": 22.4,
            "humidity": 55.0,
        },
        "status": "active",
    }


def _record(key, payload, offset=0):
    return SimpleNamespace(
        topic="raw_data",
        partition=2,
        offset=offset,
        key=key.encode("utf-8"),
        value=payload,
        timestamp=1767268800000 + offset,
    )


def _json_record(key, event, offset=0):
    return _record(
        key,
        json.dumps(event, allow_nan=True).encode("utf-8"),
        offset,
    )


def test_validate_event_stream_accepts_data03_events_and_null_measurements():
    regular = _valid_event()
    null_measurement = _valid_event()
    null_measurement["measurements"]["pm2_5"] = None

    result = validate_event_stream(
        [
            _json_record("regular", regular),
            _json_record("null_measurement", null_measurement, 1),
        ]
    )

    assert isinstance(result.valid_events, pd.DataFrame)
    assert result.valid_events["key"].tolist() == [b"regular", b"null_measurement"]
    assert result.valid_events.iloc[1]["event"]["measurements"]["pm2_5"] is None
    assert result.invalid_events.empty


def test_validate_event_stream_classifies_invalid_payloads_and_preserves_identity():
    missing_field = _valid_event()
    del missing_field["status"]
    wrong_measurement_type = _valid_event()
    wrong_measurement_type["measurements"]["pm2_5"] = "12.3"
    invalid_latitude = _valid_event()
    invalid_latitude["location"]["lat"] = 91
    inactive_event = _valid_event()
    inactive_event["status"] = "inactive"
    negative_measurement = _valid_event()
    negative_measurement["measurements"]["pm10"] = -0.1
    high_humidity = _valid_event()
    high_humidity["measurements"]["humidity"] = 100.1
    nan_measurement = _valid_event()
    nan_measurement["measurements"]["pm2_5"] = float("nan")
    infinite_measurement = _valid_event()
    infinite_measurement["measurements"]["pm10"] = float("inf")

    result = validate_event_stream(
        [
            _json_record("missing_field", missing_field, 1),
            _json_record("wrong_type", wrong_measurement_type, 2),
            _record("malformed", b'{"sensor_id":', 3),
            _record(
                "duplicate",
                b'{"sensor_id":"CAP_000","sensor_id":"CAP_001"}',
                4,
            ),
            _json_record("bad_latitude", invalid_latitude, 5),
            _json_record("inactive", inactive_event, 6),
            _json_record("negative", negative_measurement, 7),
            _json_record("high_humidity", high_humidity, 8),
            _json_record("nan", nan_measurement, 9),
            _json_record("infinite", infinite_measurement, 10),
            _record("invalid_utf8", b"\xff", 11),
            _record("null_payload", None, 12),
        ]
    )
    rejected = {
        row["key"].decode(): row["rejection_reason"]
        for row in result.invalid_events.to_dict(orient="records")
    }

    assert len(rejected) == 12
    assert all(rejected.values())
    assert "Malformed JSON" in rejected["malformed"]
    assert "Duplicate JSON key" in rejected["duplicate"]
    assert "UTF-8" in rejected["invalid_utf8"]
    assert "fini" in rejected["nan"]
    assert "fini" in rejected["infinite"]
    assert result.invalid_events["topic"].eq("raw_data").all()
    assert result.invalid_events["partition"].eq(2).all()


def test_validate_event_stream_rejects_large_integers_and_keeps_other_records():
    large_int_event = _valid_event()
    large_int_event["location"]["lat"] = 10**1000
    too_many_digits_payload = (
        '{"sensor_id":"CAP_999","timestamp":"2026-01-01T12:00:00Z",'
        '"location":{"lat":'
        + ("9" * 5000)
        + ',"lon":-9.6},"measurements":{"pm2_5":12.3,"pm10":24.5,'
        '"no2":18.2,"o3":35.1,"temperature":22.4,"humidity":55.0},'
        '"status":"active"}'
    ).encode("utf-8")

    result = validate_event_stream(
        [
            _json_record("finite_conversion_overflow", large_int_event),
            _record("python_digit_limit", too_many_digits_payload, 1),
            _json_record("valid", _valid_event(), 2),
        ]
    )

    rejected = {
        row["key"].decode(): row["rejection_reason"]
        for row in result.invalid_events.to_dict(orient="records")
    }
    assert set(rejected) == {"finite_conversion_overflow", "python_digit_limit"}
    assert "nombre fini" in rejected["finite_conversion_overflow"]
    assert "digit limit" in rejected["python_digit_limit"]
    assert result.valid_events["key"].tolist() == [b"valid"]


@pytest.mark.parametrize(
    ("payload", "expected_reason"),
    [
        (None, "null"),
        (b"\xff", "UTF-8"),
        (b'{"sensor_id":', "Malformed JSON"),
    ],
)
def test_validate_payload_rejects_invalid_values(payload, expected_reason):
    event, reason = _validate_payload(payload)

    assert event is None
    assert expected_reason in reason


def test_validate_event_stream_accepts_empty_batch_and_requires_iterable():
    result = validate_event_stream([])

    assert result.valid_events.empty
    assert result.invalid_events.empty
    with pytest.raises(TypeError, match="iterable"):
        validate_event_stream(None)


def test_validate_event_stream_rejects_missing_source_identity():
    record = SimpleNamespace(value=json.dumps(_valid_event()).encode())

    result = validate_event_stream([record])

    assert result.valid_events.empty
    assert "source topic" in result.invalid_events.iloc[0]["rejection_reason"]
