"""Validation and separation of JSON events consumed from Kafka."""

from __future__ import annotations

import json
from typing import Any, NamedTuple

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.ingestion.sensor_generator import validate_event
from src.streaming.event_schema import EVENT_SCHEMA


class EventValidationResult(NamedTuple):
    """The conforming events and rejected Kafka records."""

    valid_events: DataFrame
    invalid_events: DataFrame


_VALIDATION_RESULT_SCHEMA = StructType(
    [
        StructField("event", EVENT_SCHEMA, nullable=True),
        StructField("rejection_reason", StringType(), nullable=True),
    ]
)


class _DuplicateJSONKeyError(ValueError):
    """Raised when a JSON object contains an ambiguous duplicate key."""


class _JSONIntegerLimitError(ValueError):
    """Raised when a JSON integer exceeds Python's conversion digit limit."""


def _parse_json_integer(value: str) -> int:
    try:
        return int(value)
    except ValueError as exc:
        raise _JSONIntegerLimitError(
            "JSON integer exceeds Python's maximum conversion digit limit"
        ) from exc


def _object_without_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise _DuplicateJSONKeyError(f"Duplicate JSON key: {key}")
        result[key] = value
    return result


def _validate_payload(
    payload: bytes | bytearray | str | None,
) -> tuple[dict[str, Any] | None, str | None]:
    """Decode a Kafka value and apply the existing event contract validator."""
    if payload is None:
        return None, "Kafka value is null"

    try:
        raw_json = (
            payload.decode("utf-8")
            if isinstance(payload, (bytes, bytearray))
            else payload
        )
    except UnicodeDecodeError as exc:
        return None, f"Invalid UTF-8 payload: {exc.reason}"

    if not isinstance(raw_json, str):
        return None, (
            f"Kafka value must be bytes or a string, got {type(payload).__name__}"
        )

    try:
        event = json.loads(
            raw_json,
            object_pairs_hook=_object_without_duplicate_keys,
            parse_int=_parse_json_integer,
        )
    except _JSONIntegerLimitError as exc:
        return None, str(exc)
    except _DuplicateJSONKeyError as exc:
        return None, str(exc)
    except json.JSONDecodeError as exc:
        return None, f"Malformed JSON: {exc.msg}"

    try:
        validate_event(event)
    except ValueError as exc:
        return None, str(exc)

    return event, None


_validate_payload_udf = F.udf(_validate_payload, _VALIDATION_RESULT_SCHEMA)


def validate_event_stream(kafka_events: DataFrame) -> EventValidationResult:
    """Validate Kafka ``value`` payloads and return valid and rejected records.

    Both results retain the original Kafka columns. ``valid_events`` adds an
    ``event`` struct matching :data:`EVENT_SCHEMA`; ``invalid_events`` adds a
    ``rejection_reason`` string so rejected records are not silently dropped.
    """
    if "value" not in kafka_events.columns:
        raise ValueError("Kafka input DataFrame must contain a 'value' column")

    validation_column = "__dataops_event_validation"
    validated = kafka_events.withColumn(
        validation_column,
        _validate_payload_udf(F.col("value")),
    )
    rejection_reason = F.col(f"{validation_column}.rejection_reason")

    valid_events = (
        validated.filter(rejection_reason.isNull())
        .withColumn("event", F.col(f"{validation_column}.event"))
        .drop(validation_column)
    )
    invalid_events = (
        validated.filter(rejection_reason.isNotNull())
        .withColumn("rejection_reason", rejection_reason)
        .drop(validation_column)
    )

    return EventValidationResult(valid_events, invalid_events)
