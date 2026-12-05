"""Global quality and processing metrics for one Spark microbatch."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame, functions as F

from src.streaming.event_cleaning import EventCleaningResult


MEASUREMENT_FIELDS = (
    "pm2_5",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity",
)


@dataclass(frozen=True)
class EventMetrics:
    """Stable in-memory summary of one event microbatch."""

    valid_event_count: int
    invalid_event_count: int
    invalid_events_by_reason: dict[str | None, int]
    null_measurement_counts: dict[str, int]
    null_measurement_rates: dict[str, float | None]


def _require_batch_dataframe(dataframe: DataFrame, name: str) -> None:
    if dataframe.isStreaming:
        raise ValueError(
            f"{name} must be a foreachBatch DataFrame, not an unbounded stream"
        )


def calculate_event_metrics(
    cleaning_result: EventCleaningResult,
) -> EventMetrics:
    """Calculate global counts for a single ``foreachBatch`` result.

    Null rates use the valid event count as denominator. A batch with no valid
    events reports ``None`` for each rate. Null measurements remain valid data.
    """
    if not isinstance(cleaning_result, EventCleaningResult):
        raise TypeError("cleaning_result must be an EventCleaningResult")

    cleaned_events = cleaning_result.cleaned_events
    invalid_events = cleaning_result.invalid_events
    _require_batch_dataframe(cleaned_events, "cleaned_events")
    _require_batch_dataframe(invalid_events, "invalid_events")

    missing_measurements = set(MEASUREMENT_FIELDS) - set(cleaned_events.columns)
    if missing_measurements:
        raise ValueError(
            "cleaned_events is missing measurement columns: "
            f"{sorted(missing_measurements)}"
        )
    if "rejection_reason" not in invalid_events.columns:
        raise ValueError("invalid_events must contain a 'rejection_reason' column")

    aggregate_columns = [F.count(F.lit(1)).alias("valid_event_count")]
    aggregate_columns.extend(
        F.coalesce(
            F.sum(F.when(F.col(field).isNull(), F.lit(1)).otherwise(F.lit(0))),
            F.lit(0),
        ).cast("long").alias(f"null_{field}")
        for field in MEASUREMENT_FIELDS
    )
    summary = cleaned_events.agg(*aggregate_columns).first().asDict()

    invalid_reason_rows = (
        invalid_events.groupBy("rejection_reason")
        .agg(F.count(F.lit(1)).alias("event_count"))
        .collect()
    )
    invalid_reason_rows.sort(
        key=lambda row: (
            row["rejection_reason"] is not None,
            row["rejection_reason"] or "",
        )
    )
    invalid_events_by_reason = {
        row["rejection_reason"]: int(row["event_count"])
        for row in invalid_reason_rows
    }

    valid_event_count = int(summary["valid_event_count"])
    null_measurement_counts = {
        field: int(summary[f"null_{field}"]) for field in MEASUREMENT_FIELDS
    }
    null_measurement_rates = {
        field: (
            count / valid_event_count if valid_event_count else None
        )
        for field, count in null_measurement_counts.items()
    }

    return EventMetrics(
        valid_event_count=valid_event_count,
        invalid_event_count=sum(invalid_events_by_reason.values()),
        invalid_events_by_reason=invalid_events_by_reason,
        null_measurement_counts=null_measurement_counts,
        null_measurement_rates=null_measurement_rates,
    )
