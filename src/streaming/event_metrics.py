"""Batch quality metrics calculated from Pandas event frames."""

from __future__ import annotations

from dataclasses import dataclass

import pandas as pd

from src.streaming.event_cleaning import EventCleaningResult
from src.streaming.event_schema import MEASUREMENT_FIELDS


@dataclass(frozen=True)
class EventMetrics:
    """Stable in-memory summary for one consumed Kafka batch."""

    valid_event_count: int
    invalid_event_count: int
    invalid_events_by_reason: dict[str | None, int]
    null_measurement_counts: dict[str, int]
    null_measurement_rates: dict[str, float | None]


def calculate_event_metrics(cleaning_result: EventCleaningResult) -> EventMetrics:
    """Count accepted/rejected events and null measurement values in a batch."""
    if not isinstance(cleaning_result, EventCleaningResult):
        raise TypeError("cleaning_result must be an EventCleaningResult")

    cleaned_events = cleaning_result.cleaned_events
    invalid_events = cleaning_result.invalid_events
    if not isinstance(cleaned_events, pd.DataFrame):
        raise TypeError("cleaned_events must be a Pandas DataFrame")
    if not isinstance(invalid_events, pd.DataFrame):
        raise TypeError("invalid_events must be a Pandas DataFrame")

    missing_measurements = set(MEASUREMENT_FIELDS) - set(cleaned_events.columns)
    if missing_measurements:
        raise ValueError(
            "cleaned_events is missing measurement columns: "
            f"{sorted(missing_measurements)}"
        )
    if "rejection_reason" not in invalid_events.columns:
        raise ValueError("invalid_events must contain a 'rejection_reason' column")

    valid_event_count = len(cleaned_events)
    null_measurement_counts = {
        field: int(cleaned_events[field].isna().sum())
        for field in MEASUREMENT_FIELDS
    }
    null_measurement_rates = {
        field: (
            count / valid_event_count if valid_event_count else None
        )
        for field, count in null_measurement_counts.items()
    }

    invalid_events_by_reason: dict[str | None, int] = {}
    for reason in invalid_events["rejection_reason"].tolist():
        normalized_reason = None if pd.isna(reason) else str(reason)
        invalid_events_by_reason[normalized_reason] = (
            invalid_events_by_reason.get(normalized_reason, 0) + 1
        )

    return EventMetrics(
        valid_event_count=valid_event_count,
        invalid_event_count=len(invalid_events),
        invalid_events_by_reason=invalid_events_by_reason,
        null_measurement_counts=null_measurement_counts,
        null_measurement_rates=null_measurement_rates,
    )
