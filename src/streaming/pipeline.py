"""Single-query Spark Structured Streaming pipeline orchestration."""

from __future__ import annotations

import json
import logging
import os
import tempfile
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Callable, Mapping, TypeVar

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery

from src.streaming.anomaly_publisher import write_anomaly_batch
from src.streaming.event_anomaly import MeasurementThreshold, detect_event_anomalies
from src.streaming.event_cleaning import clean_event_stream
from src.streaming.event_metrics import EventMetrics, calculate_event_metrics
from src.streaming.event_publisher import write_processed_batch
from src.streaming.event_validation import validate_event_stream
from src.streaming.postgres_writer import PostgresSettings, write_postgres_batch
from src.streaming.spark_streaming import create_spark_session, read_raw_stream


LOGGER = logging.getLogger(__name__)
MetricsCallback = Callable[[EventMetrics, int], None]
T = TypeVar("T")

_LEGACY_CHECKPOINTS = (
    ("DATAOPS_CHECKPOINT_PROCESSED", "processed_data"),
    ("DATAOPS_CHECKPOINT_ANOMALIES", "anomalies"),
    ("DATAOPS_CHECKPOINT_POSTGRES", "postgres"),
    ("DATAOPS_CHECKPOINT_METRICS", "metrics"),
)


def _default_checkpoint_root() -> Path:
    base = Path(os.getenv("LOCALAPPDATA") or Path.home() / ".cache")
    return base / "air-quality-dataops" / "data-05-11"


def _canonical_path(value: str) -> str:
    return os.path.realpath(
        os.path.abspath(os.path.expandvars(os.path.expanduser(value)))
    )


def _paths_overlap(first: str, second: str) -> bool:
    first = os.path.normcase(first)
    second = os.path.normcase(second)
    try:
        common = os.path.commonpath([first, second])
    except ValueError:
        return False
    return common in {first, second}


@dataclass(frozen=True)
class PipelineCheckpoint:
    """One durable checkpoint for the Kafka source and its whole microbatch."""

    location: str

    def __post_init__(self) -> None:
        if not isinstance(self.location, str) or not self.location.strip():
            raise ValueError("pipeline checkpoint must be a non-empty path")
        if "://" in self.location:
            raise ValueError("pipeline checkpoint must be a local filesystem path")

    @classmethod
    def from_environment(cls) -> PipelineCheckpoint:
        """Read the single active checkpoint setting.

        The old per-output settings are not used for configuration. Their
        locations are checked only to prevent accidental reuse or nesting.
        """
        legacy_root = Path(
            os.getenv("DATAOPS_CHECKPOINT_ROOT", str(_default_checkpoint_root()))
        )
        location = os.getenv(
            "DATAOPS_CHECKPOINT_PIPELINE", str(legacy_root / "pipeline")
        )
        return cls(location=location)

    def prepare(self) -> str:
        """Validate separation from old checkpoints and confirm writability."""
        location = _canonical_path(self.location)
        legacy_root = Path(
            os.getenv("DATAOPS_CHECKPOINT_ROOT", str(_default_checkpoint_root()))
        )
        known_legacy_paths = []
        for variable, suffix in _LEGACY_CHECKPOINTS:
            legacy_value = os.getenv(variable, str(legacy_root / suffix))
            known_legacy_paths.append(_canonical_path(legacy_value))

        for legacy_path in known_legacy_paths:
            if _paths_overlap(location, legacy_path):
                raise ValueError(
                    "DATAOPS_CHECKPOINT_PIPELINE must not be identical to or nested "
                    f"with a legacy checkpoint path: {legacy_path}"
                )

        checkpoint_directory = Path(location)
        checkpoint_directory.mkdir(parents=True, exist_ok=True)
        probe_path = None
        try:
            descriptor, probe_path = tempfile.mkstemp(
                prefix=".dataops-checkpoint-write-test-",
                dir=checkpoint_directory,
            )
            os.close(descriptor)
        finally:
            if probe_path and os.path.exists(probe_path):
                os.unlink(probe_path)
        return location


@dataclass
class PipelineRun:
    """Owns the single query and, when created internally, its Spark session."""

    spark: SparkSession
    query: StreamingQuery
    query_id: str
    owns_spark: bool

    def await_termination(self) -> None:
        self.query.awaitTermination()

    def stop(self) -> None:
        """Stop the query and close only a session owned by this run."""
        first_error: Exception | None = None
        try:
            if self.query.isActive:
                self.query.stop()
        except Exception as exc:
            first_error = exc
        finally:
            if self.owns_spark:
                try:
                    self.spark.stop()
                except Exception as exc:
                    if first_error is None:
                        first_error = exc
        if first_error is not None:
            raise first_error


def _safe_log(level: str, message: str, *args, exc_info: bool = False) -> None:
    """Logging must not fail a microbatch and cause business writes to replay."""
    try:
        getattr(LOGGER, level)(message, *args, exc_info=exc_info)
    except Exception:
        # A broken logging handler is observable to its owner, but is not a
        # reason to repeat already completed Kafka/PostgreSQL side effects.
        pass


def _run_stage(query_id: str, batch_id: int, stage: str, action: Callable[[], T]) -> T:
    try:
        return action()
    except Exception:
        _safe_log(
            "exception",
            "Microbatch failed query_id=%s batch_id=%s stage=%s",
            query_id,
            batch_id,
            stage,
            exc_info=True,
        )
        raise


def start_pipeline(
    *,
    rules: Mapping[str, MeasurementThreshold] | None = None,
    checkpoint: PipelineCheckpoint | None = None,
    spark: SparkSession | None = None,
    metrics_callback: MetricsCallback | None = None,
    postgres_settings: PostgresSettings | None = None,
) -> PipelineRun:
    """Start one Kafka source query and fan each microbatch to every sink.

    PostgreSQL is written before the Kafka topics. PostgreSQL operations are
    idempotent by Kafka source identity. The Kafka writes to two topics and the
    PostgreSQL writes are not one atomic transaction; downstream Kafka writes
    can be duplicated if a later output fails and Spark retries the batch.
    """
    if rules is not None and not isinstance(rules, Mapping):
        raise TypeError("rules must be a mapping of measurements to thresholds")
    anomaly_rules = {} if rules is None else rules
    checkpoint_location = (checkpoint or PipelineCheckpoint.from_environment()).prepare()
    owns_spark = spark is None
    session = spark
    query = None
    query_id = str(uuid.uuid4())

    try:
        if session is None:
            session = create_spark_session()
        raw_stream = read_raw_stream(session)

        def process_microbatch(batch_df: DataFrame, batch_id: int) -> None:
            validation = _run_stage(
                query_id,
                batch_id,
                "validation",
                lambda: validate_event_stream(batch_df),
            )
            cleaning = _run_stage(
                query_id,
                batch_id,
                "cleaning",
                lambda: clean_event_stream(validation),
            )
            anomalies = _run_stage(
                query_id,
                batch_id,
                "anomaly_detection",
                lambda: detect_event_anomalies(cleaning.cleaned_events, anomaly_rules),
            )
            metrics = _run_stage(
                query_id,
                batch_id,
                "metrics_calculation",
                lambda: calculate_event_metrics(cleaning),
            )

            _run_stage(
                query_id,
                batch_id,
                "postgresql",
                lambda: write_postgres_batch(
                    cleaning.cleaned_events,
                    anomalies,
                    settings=postgres_settings,
                ),
            )
            _run_stage(
                query_id,
                batch_id,
                "processed_data",
                lambda: write_processed_batch(cleaning.cleaned_events),
            )
            _run_stage(
                query_id,
                batch_id,
                "anomalies_topic",
                lambda: write_anomaly_batch(anomalies),
            )

            if metrics_callback is not None:
                try:
                    metrics_callback(metrics, batch_id)
                except Exception:
                    _safe_log(
                        "exception",
                        "Metrics callback failed and was ignored query_id=%s batch_id=%s",
                        query_id,
                        batch_id,
                        exc_info=True,
                    )
            _safe_log(
                "info",
                "Microbatch complete query_id=%s batch_id=%s metrics=%s",
                query_id,
                batch_id,
                {
                    "received_event_count": (
                        metrics.valid_event_count + metrics.invalid_event_count
                    ),
                    **asdict(metrics),
                },
            )

        query = (
            raw_stream.writeStream.option("checkpointLocation", checkpoint_location)
            .foreachBatch(process_microbatch)
            .start()
        )
        _safe_log(
            "info",
            "Started single pipeline query query_id=%s spark_query_id=%s checkpoint=%s",
            query_id,
            query.id,
            checkpoint_location,
        )
        return PipelineRun(
            spark=session,
            query=query,
            query_id=query_id,
            owns_spark=owns_spark,
        )
    except BaseException:
        if query is not None:
            try:
                query.stop()
            except BaseException:
                _safe_log(
                    "exception",
                    "Failed to stop partially started query query_id=%s",
                    query_id,
                    exc_info=True,
                )
        if owns_spark and session is not None:
            try:
                session.stop()
            except BaseException:
                _safe_log(
                    "exception",
                    "Failed to close SparkSession after startup failure query_id=%s",
                    query_id,
                    exc_info=True,
                )
        raise


def _rules_from_environment() -> dict[str, MeasurementThreshold]:
    raw_rules = os.getenv("DATAOPS_ANOMALY_RULES_JSON", "{}")
    try:
        parsed = json.loads(raw_rules)
    except json.JSONDecodeError as exc:
        raise ValueError("DATAOPS_ANOMALY_RULES_JSON must contain valid JSON") from exc
    if not isinstance(parsed, dict):
        raise ValueError("DATAOPS_ANOMALY_RULES_JSON must be a JSON object")

    rules: dict[str, MeasurementThreshold] = {}
    for field, values in parsed.items():
        if not isinstance(values, dict):
            raise ValueError(f"Anomaly rule for {field!r} must be a JSON object")
        try:
            rules[field] = MeasurementThreshold(**values)
        except TypeError as exc:
            raise ValueError(f"Invalid anomaly rule for {field!r}: {exc}") from exc
    return rules


def main() -> int:
    """Run the pipeline until interrupted or its one streaming query fails."""
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    run = start_pipeline(rules=_rules_from_environment())
    try:
        run.await_termination()
    except KeyboardInterrupt:
        _safe_log("info", "Stopping Air Quality DataOps pipeline query_id=%s", run.query_id)
        run.stop()
    except Exception:
        try:
            run.stop()
        except Exception:
            _safe_log(
                "exception",
                "Failed to stop pipeline during error handling query_id=%s",
                run.query_id,
                exc_info=True,
            )
        raise
    else:
        run.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
