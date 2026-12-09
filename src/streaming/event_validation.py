"""Decode and validate Kafka records before batch processing."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
import json
from typing import Any, NamedTuple

import pandas as pd

from src.ingestion.sensor_generator import validate_event
from src.streaming.event_schema import SOURCE_METADATA_FIELDS


class EventValidationResult(NamedTuple):
    """Validated event objects and records rejected with a reason."""

    valid_events: pd.DataFrame
    invalid_events: pd.DataFrame


_VALID_COLUMNS = ("event", *SOURCE_METADATA_FIELDS)
_INVALID_COLUMNS = ("value", "rejection_reason", *SOURCE_METADATA_FIELDS)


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
    """Decode a Kafka value and apply the DATA-03 event contract."""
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


def _record_field(record: Any, name: str, default: Any = None) -> Any:
    if isinstance(record, Mapping):
        return record.get(name, default)
    return getattr(record, name, default)


def _source_metadata(record: Any) -> dict[str, Any]:
    return {
        "topic": _record_field(record, "topic"),
        "partition": _record_field(record, "partition"),
        "offset": _record_field(record, "offset"),
        "key": _record_field(record, "key"),
        "kafka_timestamp": _record_field(record, "timestamp"),
    }


def _source_identity_error(metadata: Mapping[str, Any]) -> str | None:
    if not isinstance(metadata["topic"], str) or not metadata["topic"]:
        return "Kafka record has an invalid source topic"
    partition = metadata["partition"]
    if isinstance(partition, bool) or not isinstance(partition, int) or partition < 0:
        return "Kafka record has an invalid source partition"
    offset = metadata["offset"]
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        return "Kafka record has an invalid source offset"
    return None


def validate_event_stream(kafka_events: Iterable[Any]) -> EventValidationResult:
    """Validate a batch of Kafka records, retaining source identity for each."""
    try:
        records = iter(kafka_events)
    except TypeError as exc:
        raise TypeError("kafka_events must be an iterable of Kafka records") from exc

    valid_rows = []
    invalid_rows = []
    for record in records:
        payload = _record_field(record, "value")
        event, rejection_reason = _validate_payload(payload)
        metadata = _source_metadata(record)
        if rejection_reason is None:
            rejection_reason = _source_identity_error(metadata)
        if rejection_reason is None:
            valid_rows.append({"event": event, **metadata})
        else:
            invalid_rows.append(
                {
                    "value": payload,
                    "rejection_reason": rejection_reason,
                    **metadata,
                }
            )

    return EventValidationResult(
        valid_events=pd.DataFrame(valid_rows, columns=_VALID_COLUMNS),
        invalid_events=pd.DataFrame(invalid_rows, columns=_INVALID_COLUMNS),
    )
