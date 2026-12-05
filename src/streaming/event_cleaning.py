"""Flatten validated IoT events for downstream streaming stages."""

from __future__ import annotations

from typing import NamedTuple

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StructType

from src.streaming.event_validation import EventValidationResult


class EventCleaningResult(NamedTuple):
    """The flattened valid events and the unchanged invalid records."""

    cleaned_events: DataFrame
    invalid_events: DataFrame


_MEASUREMENT_FIELDS = (
    "pm2_5",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity",
)


def clean_event_stream(
    validation_result: EventValidationResult,
) -> EventCleaningResult:
    """Flatten valid event fields and pass invalid records through unchanged.

    The raw Kafka columns are retained. The Kafka record timestamp is renamed
    to ``kafka_timestamp`` so the event's own ``timestamp`` remains distinct.
    """
    if not isinstance(validation_result, EventValidationResult):
        raise TypeError("validation_result must be an EventValidationResult")

    valid_events = validation_result.valid_events
    invalid_events = validation_result.invalid_events
    if "event" not in valid_events.columns:
        raise ValueError("valid_events must contain an 'event' column")
    if "rejection_reason" not in invalid_events.columns:
        raise ValueError("invalid_events must contain a 'rejection_reason' column")

    event_schema = valid_events.schema["event"].dataType
    if not isinstance(event_schema, StructType):
        raise ValueError("valid_events.event must be a struct")

    required_fields = {
        "sensor_id",
        "timestamp",
        "location",
        "measurements",
        "status",
    }
    if not required_fields.issubset(event_schema.fieldNames()):
        raise ValueError("valid_events.event does not match the event schema")

    location_schema = event_schema["location"].dataType
    measurements_schema = event_schema["measurements"].dataType
    if not isinstance(location_schema, StructType) or not {"lat", "lon"}.issubset(
        location_schema.fieldNames()
    ):
        raise ValueError("valid_events.event.location must contain lat and lon")
    if not isinstance(measurements_schema, StructType) or not set(
        _MEASUREMENT_FIELDS
    ).issubset(measurements_schema.fieldNames()):
        raise ValueError("valid_events.event.measurements has an invalid schema")

    event_columns = [
        F.col("event.sensor_id").alias("sensor_id"),
        F.col("event.timestamp").alias("timestamp"),
        F.col("event.location.lat").alias("latitude"),
        F.col("event.location.lon").alias("longitude"),
        *[
            F.col(f"event.measurements.{field}").alias(field)
            for field in _MEASUREMENT_FIELDS
        ],
        F.col("event.status").alias("status"),
    ]
    event_field_names = {
        "sensor_id",
        "timestamp",
        "latitude",
        "longitude",
        "status",
        *_MEASUREMENT_FIELDS,
    }

    metadata_columns = []
    output_names = set(event_field_names)
    for name in valid_events.columns:
        if name == "event":
            continue
        output_name = "kafka_timestamp" if name == "timestamp" else name
        if output_name in output_names:
            output_name = f"kafka_{name}"
        if output_name in output_names:
            raise ValueError(f"Kafka metadata column name collision: {name}")
        output_names.add(output_name)
        metadata_columns.append(F.col(name).alias(output_name))

    cleaned_events = valid_events.select(*event_columns, *metadata_columns)
    return EventCleaningResult(cleaned_events, invalid_events)
