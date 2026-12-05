import os
import sys

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from src.streaming.event_cleaning import EventCleaningResult
from src.streaming.event_metrics import MEASUREMENT_FIELDS, calculate_event_metrics


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .appName("event-metrics-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def _result(spark, valid_rows=(), invalid_reasons=()):
    valid_schema = StructType(
        [
            StructField(field, DoubleType(), nullable=True)
            for field in MEASUREMENT_FIELDS
        ]
    )
    invalid_schema = StructType(
        [StructField("rejection_reason", StringType(), nullable=True)]
    )
    return EventCleaningResult(
        spark.createDataFrame(list(valid_rows), schema=valid_schema),
        spark.createDataFrame(
            [(reason,) for reason in invalid_reasons], schema=invalid_schema
        ),
    )


def test_calculate_event_metrics_counts_events_reasons_and_null_rates(spark):
    result = _result(
        spark,
        valid_rows=[
            (None, 1.0, 2.0, None, -10.0, 50.0),
            (3.0, None, 4.0, 5.0, -20.0, 100.0),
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


def test_calculate_event_metrics_counts_duplicates_and_extreme_valid_values(spark):
    event = (1_000_000.0, 2.0, 3.0, 4.0, -100.0, 100.0)
    result = _result(
        spark,
        valid_rows=[event, event],
        invalid_reasons=["same rejection", "same rejection"],
    )

    metrics = calculate_event_metrics(result)

    assert metrics.valid_event_count == 2
    assert metrics.invalid_event_count == 2
    assert metrics.invalid_events_by_reason == {"same rejection": 2}
    assert all(count == 0 for count in metrics.null_measurement_counts.values())
    assert all(rate == 0.0 for rate in metrics.null_measurement_rates.values())


def test_calculate_event_metrics_returns_zero_counts_and_none_rates_for_empty_batch(
    spark,
):
    metrics = calculate_event_metrics(_result(spark))

    assert metrics.valid_event_count == 0
    assert metrics.invalid_event_count == 0
    assert metrics.invalid_events_by_reason == {}
    assert metrics.null_measurement_counts == {
        field: 0 for field in MEASUREMENT_FIELDS
    }
    assert metrics.null_measurement_rates == {
        field: None for field in MEASUREMENT_FIELDS
    }


def test_calculate_event_metrics_preserves_null_rejection_reason(spark):
    metrics = calculate_event_metrics(
        _result(spark, invalid_reasons=[None, "invalid JSON"])
    )

    assert metrics.invalid_event_count == 2
    assert metrics.invalid_events_by_reason == {
        None: 1,
        "invalid JSON": 1,
    }


def test_calculate_event_metrics_rejects_incorrect_inputs(spark):
    with pytest.raises(TypeError, match="EventCleaningResult"):
        calculate_event_metrics((None, None))

    missing_measurement = _result(spark)
    incomplete_valid = spark.createDataFrame(
        [], schema=StructType([StructField("pm2_5", DoubleType(), nullable=True)])
    )
    with pytest.raises(ValueError, match="measurement columns"):
        calculate_event_metrics(
            EventCleaningResult(incomplete_valid, missing_measurement.invalid_events)
        )

    incomplete_invalid = spark.createDataFrame([], schema=StructType([]))
    with pytest.raises(ValueError, match="rejection_reason"):
        calculate_event_metrics(
            EventCleaningResult(missing_measurement.cleaned_events, incomplete_invalid)
        )


def test_calculate_event_metrics_requires_microbatch_dataframes(spark):
    streaming_events = spark.readStream.format("rate").load()
    invalid_events = spark.createDataFrame(
        [], schema=StructType([StructField("rejection_reason", StringType(), True)])
    )

    with pytest.raises(ValueError, match="foreachBatch"):
        calculate_event_metrics(EventCleaningResult(streaming_events, invalid_events))
