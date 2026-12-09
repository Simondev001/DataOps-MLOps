"""Flatten validated DATA-03 events into Pandas processing batches."""

from __future__ import annotations

from typing import NamedTuple

import pandas as pd

from src.streaming.event_schema import (
    MEASUREMENT_FIELDS,
    PROCESSED_EVENT_FIELDS,
    SOURCE_METADATA_FIELDS,
)
from src.streaming.event_validation import EventValidationResult


class EventCleaningResult(NamedTuple):
    """Flattened valid events and unchanged invalid records."""

    cleaned_events: pd.DataFrame
    invalid_events: pd.DataFrame


_CLEANED_COLUMNS = (
    *PROCESSED_EVENT_FIELDS,
    *SOURCE_METADATA_FIELDS,
)


def clean_event_stream(
    validation_result: EventValidationResult,
) -> EventCleaningResult:
    """Flatten valid event fields while preserving Kafka source metadata."""
    if not isinstance(validation_result, EventValidationResult):
        raise TypeError("validation_result must be an EventValidationResult")
    if not isinstance(validation_result.valid_events, pd.DataFrame):
        raise TypeError("valid_events must be a Pandas DataFrame")
    if not isinstance(validation_result.invalid_events, pd.DataFrame):
        raise TypeError("invalid_events must be a Pandas DataFrame")
    if "event" not in validation_result.valid_events.columns:
        raise ValueError("valid_events must contain an 'event' column")
    if "rejection_reason" not in validation_result.invalid_events.columns:
        raise ValueError("invalid_events must contain a 'rejection_reason' column")

    rows = []
    for source_row in validation_result.valid_events.to_dict(orient="records"):
        event = source_row["event"]
        row = {
            "sensor_id": event["sensor_id"],
            "timestamp": event["timestamp"],
            "latitude": event["location"]["lat"],
            "longitude": event["location"]["lon"],
            **event["measurements"],
            "status": event["status"],
        }
        row.update(
            (field, source_row[field])
            for field in SOURCE_METADATA_FIELDS
            if field in source_row
        )
        rows.append(row)

    cleaned_events = pd.DataFrame(rows, columns=_CLEANED_COLUMNS)
    if not set(MEASUREMENT_FIELDS).issubset(cleaned_events.columns):
        raise ValueError("cleaned_events is missing DATA-03 measurement fields")
    return EventCleaningResult(cleaned_events, validation_result.invalid_events)
