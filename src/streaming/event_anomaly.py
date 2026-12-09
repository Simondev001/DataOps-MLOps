"""Configurable business anomaly detection for Pandas event batches."""

from __future__ import annotations

import math
from dataclasses import dataclass
from numbers import Integral, Real
from typing import Mapping

import pandas as pd

from src.streaming.event_schema import ANOMALY_EVENT_FIELDS, MEASUREMENT_FIELDS


SEVERITY_LEVELS = frozenset({"low", "medium", "high", "critical"})
_SOURCE_IDENTITY_FIELDS = ("topic", "partition", "offset")
_ANOMALY_SOURCE_FIELDS = (
    "source_topic",
    "source_partition",
    "source_offset",
)


@dataclass(frozen=True)
class MeasurementThreshold:
    """Optional strict bounds and their severity levels.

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
    for field in rules:
        if not isinstance(field, str):
            raise TypeError("measurement names in rules must be strings")
    unknown_fields = set(rules) - set(MEASUREMENT_FIELDS)
    if unknown_fields:
        raise ValueError(
            f"rules contain unknown measurements: {sorted(unknown_fields)}"
        )
    for field, threshold in rules.items():
        if not isinstance(threshold, MeasurementThreshold):
            raise TypeError(f"rule for {field} must be a MeasurementThreshold")


def _validate_events(
    events: pd.DataFrame,
) -> tuple[str, ...]:
    required_columns = {"sensor_id", "timestamp", *MEASUREMENT_FIELDS}
    missing_columns = required_columns - set(events.columns)
    if missing_columns:
        raise ValueError(
            f"cleaned_events is missing columns: {sorted(missing_columns)}"
        )

    source_fields = set(_SOURCE_IDENTITY_FIELDS) & set(events.columns)
    if source_fields and source_fields != set(_SOURCE_IDENTITY_FIELDS):
        raise ValueError(
            "cleaned_events must contain all Kafka source identity columns "
            f"{list(_SOURCE_IDENTITY_FIELDS)} or none"
        )

    for row in events.to_dict(orient="records"):
        if not isinstance(row["sensor_id"], str):
            raise TypeError("cleaned_events.sensor_id must be a string")
        if not isinstance(row["timestamp"], str):
            raise TypeError("cleaned_events.timestamp must be a string")
        for field in MEASUREMENT_FIELDS:
            value = row[field]
            if pd.isna(value):
                continue
            if isinstance(value, bool) or not isinstance(value, Real):
                raise TypeError(f"cleaned_events.{field} must be numeric")
            try:
                finite = math.isfinite(value)
            except OverflowError as exc:
                raise ValueError(f"cleaned_events.{field} must be finite") from exc
            if not finite:
                raise ValueError(f"cleaned_events.{field} must be finite")

        if source_fields:
            if not isinstance(row["topic"], str) or not row["topic"]:
                raise ValueError("cleaned_events.topic must be a non-empty string")
            for name in ("partition", "offset"):
                value = row[name]
                if (
                    isinstance(value, bool)
                    or not isinstance(value, Integral)
                    or value < 0
                ):
                    raise ValueError(
                        f"cleaned_events.{name} must be a non-negative integer"
                    )

    return _ANOMALY_SOURCE_FIELDS if source_fields else ()


def detect_event_anomalies(
    cleaned_events: pd.DataFrame,
    rules: Mapping[str, MeasurementThreshold],
) -> pd.DataFrame:
    """Return one row per configured strict threshold violation."""
    if not isinstance(cleaned_events, pd.DataFrame):
        raise TypeError("cleaned_events must be a Pandas DataFrame")
    _validate_rules(rules)
    source_columns = _validate_events(cleaned_events)
    output_columns = (*ANOMALY_EVENT_FIELDS, *source_columns)
    anomaly_rows = []

    for measurement, threshold in rules.items():
        values = cleaned_events[measurement]
        if threshold.lower_bound is not None:
            matching_rows = cleaned_events.loc[
                values.notna() & values.lt(threshold.lower_bound)
            ]
            for row in matching_rows.to_dict(orient="records"):
                anomaly_rows.append(
                    _anomaly_row(
                        row,
                        measurement,
                        "below_lower_bound",
                        threshold.lower_severity,
                        threshold.lower_bound,
                        source_columns,
                    )
                )
        if threshold.upper_bound is not None:
            matching_rows = cleaned_events.loc[
                values.notna() & values.gt(threshold.upper_bound)
            ]
            for row in matching_rows.to_dict(orient="records"):
                anomaly_rows.append(
                    _anomaly_row(
                        row,
                        measurement,
                        "above_upper_bound",
                        threshold.upper_severity,
                        threshold.upper_bound,
                        source_columns,
                    )
                )

    return pd.DataFrame(anomaly_rows, columns=output_columns)


def _anomaly_row(
    event: Mapping[str, object],
    measurement: str,
    anomaly_type: str,
    severity: str | None,
    bound: float,
    source_columns: tuple[str, ...],
) -> dict[str, object]:
    direction = "lower" if anomaly_type == "below_lower_bound" else "upper"
    row: dict[str, object] = {
        "sensor_id": event["sensor_id"],
        "timestamp": event["timestamp"],
        "measurement": measurement,
        "value": float(event[measurement]),
        "anomaly_type": anomaly_type,
        "severity": severity,
        "rule_code": f"{measurement}_{anomaly_type}",
        "description": f"{measurement} below configured {direction} bound {bound}"
        if direction == "lower"
        else f"{measurement} above configured {direction} bound {bound}",
    }
    if source_columns:
        row.update(
            {
                "source_topic": event["topic"],
                "source_partition": event["partition"],
                "source_offset": event["offset"],
            }
        )
    return row
