import os
import sys
from datetime import datetime, timezone

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.streaming.event_cleaning import clean_event_stream
from src.streaming.event_schema import EVENT_SCHEMA
from src.streaming.event_validation import EventValidationResult


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .appName("event-cleaning-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def _event():
    return {
        "sensor_id": "CAP_001",
        "timestamp": "2026-01-01T12:00:00Z",
        "location": {"lat": 30.4, "lon": -9.6},
        "measurements": {
            "pm2_5": 12.3,
            "pm10": 24.5,
            "no2": 18.2,
            "o3": 35.1,
            "temperature": -4.0,
            "humidity": None,
        },
        "status": "active",
    }


def _valid_schema():
    return StructType(
        [
            StructField("key", BinaryType(), nullable=True),
            StructField("value", BinaryType(), nullable=True),
            StructField("topic", StringType(), nullable=True),
            StructField("partition", IntegerType(), nullable=True),
            StructField("offset", LongType(), nullable=True),
            StructField("timestamp", TimestampType(), nullable=True),
            StructField("timestampType", IntegerType(), nullable=True),
            StructField("trace_id", StringType(), nullable=True),
            StructField("event", EVENT_SCHEMA, nullable=True),
        ]
    )


def _validation_result(spark, rows, invalid_rows=None):
    valid_events = spark.createDataFrame(rows, schema=_valid_schema())
    invalid_schema = StructType(
        [
            StructField("value", BinaryType(), nullable=True),
            StructField("rejection_reason", StringType(), nullable=True),
        ]
    )
    invalid_events = spark.createDataFrame(
        invalid_rows or [], schema=invalid_schema
    )
    return EventValidationResult(valid_events, invalid_events)


def test_clean_event_stream_flattens_fields_and_preserves_metadata_and_nulls(spark):
    event = _event()
    kafka_timestamp = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    source_row = (
        b"CAP_001",
        b"raw-json-payload",
        "raw_data",
        2,
        41,
        kafka_timestamp,
        0,
        "trace-abc",
        event,
    )

    result = clean_event_stream(_validation_result(spark, [source_row]))
    row = result.cleaned_events.first()

    assert row.sensor_id == "CAP_001"
    assert row.timestamp == "2026-01-01T12:00:00Z"
    assert row.latitude == 30.4
    assert row.longitude == -9.6
    assert row.pm2_5 == 12.3
    assert row.pm10 == 24.5
    assert row.no2 == 18.2
    assert row.o3 == 35.1
    assert row.temperature == -4.0
    assert row.humidity is None
    assert row.status == "active"
    assert row.key == b"CAP_001"
    assert row.value == b"raw-json-payload"
    assert row.topic == "raw_data"
    assert row.partition == 2
    assert row.offset == 41
    assert row.kafka_timestamp.replace(tzinfo=timezone.utc) == kafka_timestamp
    assert row.timestampType == 0
    assert row.trace_id == "trace-abc"


def test_clean_event_stream_does_not_deduplicate_or_filter_extreme_values(spark):
    event = _event()
    event["measurements"]["pm2_5"] = 1_000_000.0
    row_one = (
        b"CAP_001",
        b"same-event",
        "raw_data",
        0,
        100,
        datetime(2026, 1, 1, tzinfo=timezone.utc),
        0,
        "trace-1",
        event,
    )
    row_two = (*row_one[:4], 101, *row_one[5:])

    result = clean_event_stream(_validation_result(spark, [row_one, row_two]))
    cleaned_rows = result.cleaned_events.select("pm2_5", "offset").collect()

    assert len(cleaned_rows) == 2
    assert {row.offset for row in cleaned_rows} == {100, 101}
    assert all(row.pm2_5 == 1_000_000.0 for row in cleaned_rows)


def test_clean_event_stream_passes_invalid_events_through_unchanged(spark):
    invalid_schema = StructType(
        [
            StructField("value", BinaryType(), nullable=True),
            StructField("rejection_reason", StringType(), nullable=True),
        ]
    )
    invalid_events = spark.createDataFrame(
        [(b"invalid-payload", "bad timestamp")], schema=invalid_schema
    )
    result = clean_event_stream(
        EventValidationResult(
            _validation_result(spark, []).valid_events,
            invalid_events,
        )
    )

    assert result.invalid_events is invalid_events
    assert result.invalid_events.first().asDict() == {
        "value": b"invalid-payload",
        "rejection_reason": "bad timestamp",
    }


def test_clean_event_stream_accepts_empty_inputs(spark):
    invalid_schema = StructType(
        [
            StructField("value", BinaryType(), nullable=True),
            StructField("rejection_reason", StringType(), nullable=True),
        ]
    )
    invalid_events = spark.createDataFrame([], schema=invalid_schema)
    validation = EventValidationResult(
        spark.createDataFrame([], schema=_valid_schema()),
        invalid_events,
    )

    result = clean_event_stream(validation)

    assert result.cleaned_events.count() == 0
    assert result.cleaned_events.schema["sensor_id"].dataType == StringType()
    assert result.invalid_events is invalid_events


def test_clean_event_stream_rejects_incorrect_inputs(spark):
    invalid_schema = StructType(
        [StructField("rejection_reason", StringType(), nullable=True)]
    )
    result_without_event = EventValidationResult(
        spark.createDataFrame([("raw_data",)], ["topic"]),
        spark.createDataFrame([], schema=invalid_schema),
    )
    result_without_reason = EventValidationResult(
        spark.createDataFrame([], schema=_valid_schema()),
        spark.createDataFrame([], schema=StructType([])),
    )

    with pytest.raises(TypeError, match="EventValidationResult"):
        clean_event_stream((None, None))
    with pytest.raises(ValueError, match="event"):
        clean_event_stream(result_without_event)
    with pytest.raises(ValueError, match="rejection_reason"):
        clean_event_stream(result_without_reason)
