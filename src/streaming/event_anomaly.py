"""Configurable business anomaly detection for cleaned sensor events."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Mapping

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import IntegerType, LongType, NumericType, StringType


MEASUREMENT_FIELDS = (
    "pm2_5",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity",
)
SEVERITY_LEVELS = frozenset({"low", "medium", "high", "critical"})
_SOURCE_IDENTITY_FIELDS = ("topic", "partition", "offset")


@dataclass(frozen=True)
class MeasurementThreshold:
    """Optional strict bounds and their configured severity levels.

    A bound is active only when explicitly supplied. No default business or
    pollution thresholds are provided by this module.
    """

    lower_bound: float | None = None
    upper_bound: float | None = None
    lower_severity: str | None = None
    upper_severity: str | None = None

    def __post_init__(self) -> None:
        _validate_bound(self.lower_bound, "lower_bound")
        _validate_bound(self.upper_bound, "upper_bound")
        if (
            self.lower_bound is not None
            and self.upper_bound is not None
            and self.lower_bound >= self.upper_bound
        ):
            raise ValueError("lower_bound must be less than upper_bound")
        _validate_severity(self.lower_severity, "lower_severity", self.lower_bound)
        _validate_severity(self.upper_severity, "upper_severity", self.upper_bound)


def _validate_bound(value: float | None, name: str) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be a finite number or None")
    try:
        is_finite = math.isfinite(value)
    except OverflowError as exc:
        raise ValueError(f"{name} must be finite") from exc
    if not is_finite:
        raise ValueError(f"{name} must be finite")


def _validate_severity(
    severity: str | None,
    name: str,
    bound: float | None,
) -> None:
    if bound is None:
        if severity is not None:
            raise ValueError(f"{name} requires its corresponding bound")
        return
    if severity not in SEVERITY_LEVELS:
        raise ValueError(
            f"{name} must be one of {sorted(SEVERITY_LEVELS)} when its bound is set"
        )


def _validate_rules(rules: Mapping[str, MeasurementThreshold]) -> None:
    if not isinstance(rules, Mapping):
        raise TypeError("rules must be a mapping of measurement names to thresholds")
    unknown_fields = set(rules) - set(MEASUREMENT_FIELDS)
    if unknown_fields:
        raise ValueError(
            f"rules contain unknown measurements: {sorted(unknown_fields)}"
        )
    for field, threshold in rules.items():
        if not isinstance(field, str):
            raise TypeError("measurement names in rules must be strings")
        if not isinstance(threshold, MeasurementThreshold):
            raise TypeError(f"rule for {field} must be a MeasurementThreshold")


def _validate_events(
    events: DataFrame,
    rules: Mapping[str, MeasurementThreshold],
) -> None:
    required_columns = {"sensor_id", "timestamp", *MEASUREMENT_FIELDS}
    missing_columns = required_columns - set(events.columns)
    if missing_columns:
        raise ValueError(
            f"cleaned_events is missing columns: {sorted(missing_columns)}"
        )

    if not isinstance(events.schema["sensor_id"].dataType, StringType):
        raise TypeError("cleaned_events.sensor_id must be a string")
    if not isinstance(events.schema["timestamp"].dataType, StringType):
        raise TypeError("cleaned_events.timestamp must be a string")
    for field in MEASUREMENT_FIELDS:
        if not isinstance(events.schema[field].dataType, NumericType):
            raise TypeError(f"cleaned_events.{field} must be numeric")

    source_fields = set(_SOURCE_IDENTITY_FIELDS) & set(events.columns)
    if source_fields and source_fields != set(_SOURCE_IDENTITY_FIELDS):
        raise ValueError(
            "cleaned_events must contain all Kafka source identity columns "
            f"{list(_SOURCE_IDENTITY_FIELDS)} or none"
        )
    if source_fields:
        if not isinstance(events.schema["topic"].dataType, StringType):
            raise TypeError("cleaned_events.topic must be a string")
        if not isinstance(events.schema["partition"].dataType, IntegerType):
            raise TypeError("cleaned_events.partition must be an integer")
        if not isinstance(events.schema["offset"].dataType, LongType):
            raise TypeError("cleaned_events.offset must be a long integer")


def _source_identity_columns(events: DataFrame) -> list:
    if not set(_SOURCE_IDENTITY_FIELDS).issubset(events.columns):
        return []
    return [
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
    ]


def detect_event_anomalies(
    cleaned_events: DataFrame,
    rules: Mapping[str, MeasurementThreshold],
) -> DataFrame:
    """Return one row per configured threshold violation.

    The input is expected to be the valid, flattened output of
    ``clean_event_stream``. Null measurements are skipped. Bounds are strict:
    a value equal to a configured bound is not a violation. The implementation
    uses Spark SQL expressions and works with batch or streaming DataFrames.
    """
    if not isinstance(cleaned_events, DataFrame):
        raise TypeError("cleaned_events must be a PySpark DataFrame")
    _validate_rules(rules)
    _validate_events(cleaned_events, rules)

    anomaly_frames = []
    source_columns = _source_identity_columns(cleaned_events)
    for measurement, threshold in rules.items():
        value = F.col(measurement)
        if threshold.lower_bound is not None:
            anomaly_frames.append(
                cleaned_events
                .filter(value.isNotNull() & (value < F.lit(threshold.lower_bound)))
                .select(
                    F.col("sensor_id"),
                    F.col("timestamp"),
                    *source_columns,
                    F.lit(measurement).alias("measurement"),
                    value.cast("double").alias("value"),
                    F.lit("below_lower_bound").alias("anomaly_type"),
                    F.lit(threshold.lower_severity).alias("severity"),
                    F.lit(f"{measurement}_below_lower_bound").alias("rule_code"),
                    F.lit(
                        f"{measurement} below configured lower bound "
                        f"{threshold.lower_bound}"
                    ).alias("description"),
                )
            )
        if threshold.upper_bound is not None:
            anomaly_frames.append(
                cleaned_events
                .filter(value.isNotNull() & (value > F.lit(threshold.upper_bound)))
                .select(
                    F.col("sensor_id"),
                    F.col("timestamp"),
                    *source_columns,
                    F.lit(measurement).alias("measurement"),
                    value.cast("double").alias("value"),
                    F.lit("above_upper_bound").alias("anomaly_type"),
                    F.lit(threshold.upper_severity).alias("severity"),
                    F.lit(f"{measurement}_above_upper_bound").alias("rule_code"),
                    F.lit(
                        f"{measurement} above configured upper bound "
                        f"{threshold.upper_bound}"
                    ).alias("description"),
                )
            )

    if not anomaly_frames:
        return cleaned_events.limit(0).select(
            F.col("sensor_id"),
            F.col("timestamp"),
            *source_columns,
            F.lit(None).cast("string").alias("measurement"),
            F.lit(None).cast("double").alias("value"),
            F.lit(None).cast("string").alias("anomaly_type"),
            F.lit(None).cast("string").alias("severity"),
            F.lit(None).cast("string").alias("rule_code"),
            F.lit(None).cast("string").alias("description"),
        )

    result = anomaly_frames[0]
    for frame in anomaly_frames[1:]:
        result = result.unionByName(frame)
    return result
