import pandas as pd
import pytest

from src.streaming.event_cleaning import EventCleaningResult
from src.streaming.event_metrics import (
    MEASUREMENT_FIELDS,
    calculate_event_metrics,
)


def _result(valid_rows=(), invalid_reasons=()):
    return EventCleaningResult(
        pd.DataFrame(valid_rows, columns=MEASUREMENT_FIELDS),
        pd.DataFrame({"rejection_reason": list(invalid_reasons)}),
    )


def test_calculate_event_metrics_counts_events_reasons_and_null_rates():
    result = _result(
        valid_rows=[
            {
                "pm2_5": None,
                "pm10": 1.0,
                "no2": 2.0,
                "o3": None,
                "temperature": -10.0,
                "humidity": 50.0,
            },
            {
                "pm2_5": 3.0,
                "pm10": None,
                "no2": 4.0,
                "o3": 5.0,
                "temperature": -20.0,
                "humidity": 100.0,
            },
        ],
        invalid_reasons=["invalid timestamp", "invalid timestamp", "bad schema"],
    )

    metrics = calculate_event_metrics(result)

    assert metrics.valid_event_count == 2
    assert metrics.invalid_event_count == 3
    assert metrics.invalid_events_by_reason == {
        "bad schema": 1,
        "invalid timestamp": 2,
    }
    assert metrics.null_measurement_counts == {
        "pm2_5": 1,
        "pm10": 1,
        "no2": 0,
        "o3": 1,
        "temperature": 0,
        "humidity": 0,
    }
    assert metrics.null_measurement_rates == {
        "pm2_5": 0.5,
        "pm10": 0.5,
        "no2": 0.0,
        "o3": 0.5,
        "temperature": 0.0,
        "humidity": 0.0,
    }


def test_calculate_event_metrics_handles_empty_batches_and_null_reasons():
    empty_metrics = calculate_event_metrics(_result())
    nullable_reason_metrics = calculate_event_metrics(
        _result(invalid_reasons=[None, "invalid JSON"])
    )

    assert empty_metrics.valid_event_count == 0
    assert empty_metrics.invalid_event_count == 0
    assert empty_metrics.invalid_events_by_reason == {}
    assert empty_metrics.null_measurement_counts == {
        field: 0 for field in MEASUREMENT_FIELDS
    }
    assert empty_metrics.null_measurement_rates == {
        field: None for field in MEASUREMENT_FIELDS
    }
    assert nullable_reason_metrics.invalid_events_by_reason == {
        None: 1,
        "invalid JSON": 1,
    }


def test_calculate_event_metrics_rejects_incorrect_inputs():
    with pytest.raises(TypeError, match="EventCleaningResult"):
        calculate_event_metrics((None, None))

    with pytest.raises(ValueError, match="measurement columns"):
        calculate_event_metrics(
            EventCleaningResult(
                pd.DataFrame(columns=["pm2_5"]),
                pd.DataFrame({"rejection_reason": []}),
            )
        )
    with pytest.raises(ValueError, match="rejection_reason"):
        calculate_event_metrics(
            EventCleaningResult(
                pd.DataFrame(columns=MEASUREMENT_FIELDS),
                pd.DataFrame(),
            )
        )
