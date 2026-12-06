import json
import os
import sys

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from src.ingestion.sensor_generator import validate_event
from src.streaming.event_validation import validate_event_stream


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .appName("event-validation-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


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


def _kafka_rows(payloads):
    return [(case, payload) for case, payload in payloads]


def _record(case, event):
    return case, json.dumps(event, allow_nan=True).encode("utf-8")


def test_validate_event_stream_keeps_valid_and_explicit_null_measurements(spark):
    regular_event = _valid_event()
    null_measurement_event = _valid_event()
    null_measurement_event["measurements"]["pm2_5"] = None
    source = spark.createDataFrame(
        _kafka_rows(
            [
                _record("regular", regular_event),
                _record("explicit_null", null_measurement_event),
            ]
        ),
        ["case", "value"],
    )

    result = validate_event_stream(source)
    valid = {row["case"]: row["event"] for row in result.valid_events.collect()}

    assert set(valid) == {"regular", "explicit_null"}
    assert isinstance(result.valid_events.schema["event"].dataType, StructType)
    assert valid["regular"]["measurements"]["pm2_5"] == 12.3
    assert valid["explicit_null"]["measurements"]["pm2_5"] is None
    assert result.invalid_events.count() == 0


def test_validate_event_stream_rejects_invalid_payloads_with_reasons(spark):
    missing_field = _valid_event()
    del missing_field["status"]

    extra_field = _valid_event()
    extra_field["unexpected"] = "value"

    missing_nested_field = _valid_event()
    del missing_nested_field["location"]["lat"]

    extra_nested_field = _valid_event()
    extra_nested_field["measurements"]["extra"] = 1.0

    wrong_sensor_id_type = _valid_event()
    wrong_sensor_id_type["sensor_id"] = 123

    wrong_measurement_type = _valid_event()
    wrong_measurement_type["measurements"]["pm2_5"] = "12.3"

    invalid_timestamp = _valid_event()
    invalid_timestamp["timestamp"] = "not-a-timestamp"

    timezone_free_timestamp = _valid_event()
    timezone_free_timestamp["timestamp"] = "2026-01-01T12:00:00"

    invalid_latitude = _valid_event()
    invalid_latitude["location"]["lat"] = 91.0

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

    payloads = [
        _record("missing_field", missing_field),
        _record("extra_field", extra_field),
        _record("missing_nested_field", missing_nested_field),
        _record("extra_nested_field", extra_nested_field),
        _record("wrong_sensor_id_type", wrong_sensor_id_type),
        _record("wrong_measurement_type", wrong_measurement_type),
        ("malformed_json", b'{"sensor_id":'),
        (
            "duplicate_json_key",
            json.dumps(_valid_event()).replace(
                '"sensor_id": "CAP_001"',
                '"sensor_id": "CAP_000", "sensor_id": "CAP_001"',
                1,
            ).encode("utf-8"),
        ),
        _record("invalid_timestamp", invalid_timestamp),
        _record("timezone_free_timestamp", timezone_free_timestamp),
        _record("invalid_latitude", invalid_latitude),
        _record("inactive_event", inactive_event),
        _record("negative_measurement", negative_measurement),
        _record("high_humidity", high_humidity),
        _record("nan_measurement", nan_measurement),
        _record("infinite_measurement", infinite_measurement),
        ("invalid_utf8", b"\xff"),
        ("null_payload", None),
    ]
    source = spark.createDataFrame(_kafka_rows(payloads), ["case", "value"])

    result = validate_event_stream(source)
    invalid = {
        row["case"]: row["rejection_reason"]
        for row in result.invalid_events.select("case", "rejection_reason").collect()
    }

    assert set(invalid) == {case for case, _ in payloads}
    assert all(reason for reason in invalid.values())
    assert "Malformed JSON" in invalid["malformed_json"]
    assert "Duplicate JSON key" in invalid["duplicate_json_key"]
    assert "UTF-8" in invalid["invalid_utf8"]
    assert "timestamp" in invalid["invalid_timestamp"]
    assert "fuseau" in invalid["timezone_free_timestamp"]
    assert "fini" in invalid["nan_measurement"]
    assert "fini" in invalid["infinite_measurement"]
    assert result.valid_events.count() == 0


def test_validate_event_stream_requires_kafka_value_column(spark):
    source = spark.createDataFrame([("metadata",)], ["topic"])

    with pytest.raises(ValueError, match="value"):
        validate_event_stream(source)


def test_validate_event_stream_rejects_very_large_json_integers(spark):
    large_latitude = _valid_event()
    large_latitude["location"]["lat"] = 10**1000
    large_longitude = _valid_event()
    large_longitude["location"]["lon"] = 10**1000
    large_measurement = _valid_event()
    large_measurement["measurements"]["pm2_5"] = 10**1000
    cases = [
        ("large_latitude", large_latitude),
        ("large_longitude", large_longitude),
        ("large_measurement", large_measurement),
    ]

    for _, event in cases:
        with pytest.raises(ValueError, match="nombre fini"):
            validate_event(event)

    source = spark.createDataFrame(
        _kafka_rows([_record(case, event) for case, event in cases]),
        ["case", "value"],
    )

    result = validate_event_stream(source)
    invalid = {
        row["case"]: row["rejection_reason"]
        for row in result.invalid_events.select("case", "rejection_reason").collect()
    }

    assert set(invalid) == {case for case, _ in cases}
    assert all(reason for reason in invalid.values())
    assert result.valid_events.count() == 0


def test_validate_event_stream_rejects_integer_over_python_digit_limit(spark):
    oversized_integer = "9" * 5000
    oversized_payload = (
        '{"sensor_id":"CAP_999","timestamp":"2026-01-01T12:00:00Z",'
        '"location":{"lat":'
        + oversized_integer
        + ',"lon":-9.6},"measurements":{"pm2_5":12.3,"pm10":24.5,'
        '"no2":18.2,"o3":35.1,"temperature":22.4,"humidity":55.0},'
        '"status":"active"}'
    ).encode("utf-8")
    source = spark.createDataFrame(
        _kafka_rows(
            [
                ("over_digit_limit", oversized_payload),
                _record("valid", _valid_event()),
            ]
        ),
        ["case", "value"],
    )

    result = validate_event_stream(source)
    invalid = {
        row["case"]: row["rejection_reason"]
        for row in result.invalid_events.select("case", "rejection_reason").collect()
    }
    valid_cases = {row["case"] for row in result.valid_events.select("case").collect()}

    assert set(invalid) == {"over_digit_limit"}
    assert "digit limit" in invalid["over_digit_limit"]
    assert valid_cases == {"valid"}
