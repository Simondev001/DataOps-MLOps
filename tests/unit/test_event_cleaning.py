import json
from types import SimpleNamespace

import pandas as pd
import pytest

from src.streaming.event_cleaning import clean_event_stream
from src.streaming.event_schema import PROCESSED_EVENT_FIELDS
from src.streaming.event_validation import EventValidationResult, validate_event_stream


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


def _record(event, offset=41):
    return SimpleNamespace(
        topic="raw_data",
        partition=2,
        offset=offset,
        key=b"CAP_001",
        value=json.dumps(event).encode(),
        timestamp=1767268800000,
    )


def test_clean_event_stream_flattens_data03_fields_and_retains_source_identity():
    result = clean_event_stream(validate_event_stream([_record(_event())]))

    assert isinstance(result.cleaned_events, pd.DataFrame)
    row = result.cleaned_events.iloc[0]
    assert set(PROCESSED_EVENT_FIELDS).issubset(row.index)
    assert row["sensor_id"] == "CAP_001"
    assert row["timestamp"] == "2026-01-01T12:00:00Z"
    assert row["latitude"] == 30.4
    assert row["longitude"] == -9.6
    assert row["temperature"] == -4.0
    assert pd.isna(row["humidity"])
    assert row["topic"] == "raw_data"
    assert row["partition"] == 2
    assert row["offset"] == 41
    assert row["key"] == b"CAP_001"
    assert row["kafka_timestamp"] == 1767268800000


def test_clean_event_stream_preserves_invalid_events_without_flattening():
    invalid = SimpleNamespace(
        topic="raw_data",
        partition=0,
        offset=4,
        key=b"invalid",
        value=b"{",
        timestamp=1767268800000,
    )
    validation = validate_event_stream([invalid])

    result = clean_event_stream(validation)

    assert result.cleaned_events.empty
    assert result.invalid_events is validation.invalid_events
    assert result.invalid_events.iloc[0]["value"] == b"{"
    assert "Malformed JSON" in result.invalid_events.iloc[0]["rejection_reason"]


def test_clean_event_stream_supports_empty_batches_and_validates_input():
    result = clean_event_stream(validate_event_stream([]))

    assert result.cleaned_events.empty
    assert list(result.cleaned_events.columns)[: len(PROCESSED_EVENT_FIELDS)] == list(
        PROCESSED_EVENT_FIELDS
    )
    with pytest.raises(TypeError, match="EventValidationResult"):
        clean_event_stream((None, None))


def test_clean_event_stream_rejects_incomplete_validation_results():
    with pytest.raises(ValueError, match="event"):
        clean_event_stream(
            EventValidationResult(
                valid_events=pd.DataFrame(),
                invalid_events=pd.DataFrame({"rejection_reason": []}),
            )
        )
