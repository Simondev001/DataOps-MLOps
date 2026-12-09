"""Single-process Kafka, Pandas and PostgreSQL DATA-05 worker."""

from __future__ import annotations

import json
import logging
import os
from contextlib import ExitStack
from typing import Callable, Mapping

from kafka import KafkaConsumer, KafkaProducer

from src.streaming.anomaly_publisher import write_anomaly_batch
from src.streaming.config import (
    KAFKA_BATCH_POLL_TIMEOUT_MS,
    KAFKA_BATCH_SIZE,
    KAFKA_BOOTSTRAP_SERVERS,
    validate_topic_configuration,
)
from src.streaming.event_anomaly import (
    MeasurementThreshold,
    detect_event_anomalies,
)
from src.streaming.event_cleaning import clean_event_stream
from src.streaming.event_metrics import EventMetrics, calculate_event_metrics
from src.streaming.event_publisher import write_processed_batch
from src.streaming.invalid_event_publisher import write_invalid_batch
from src.streaming.event_validation import validate_event_stream
from src.streaming.kafka_consumer import (
    commit_batch,
    create_worker_consumer,
    poll_batch,
)
from src.streaming.kafka_producer import make_producer
from src.streaming.postgres_writer import (
    PostgresSettings,
    ensure_database_schema,
    write_postgres_batch,
)


LOGGER = logging.getLogger(__name__)
MetricsCallback = Callable[[EventMetrics, int], None]


def _run_stage(stage: str, action):
    try:
        return action()
    except Exception:
        LOGGER.exception("DATA-05 batch stage failed stage=%s", stage)
        raise


def process_batch(
    records: list,
    *,
    producer: KafkaProducer,
    rules: Mapping[str, MeasurementThreshold] | None = None,
    postgres_settings: PostgresSettings | None = None,
    metrics_callback: MetricsCallback | None = None,
    batch_id: int = 0,
) -> EventMetrics:
    """Validate, clean, analyze and persist one Kafka batch."""
    anomaly_rules = {} if rules is None else rules
    validation = _run_stage(
        "validation",
        lambda: validate_event_stream(records),
    )
    cleaning = _run_stage(
        "cleaning",
        lambda: clean_event_stream(validation),
    )
    anomalies = _run_stage(
        "anomaly_detection",
        lambda: detect_event_anomalies(cleaning.cleaned_events, anomaly_rules),
    )
    metrics = _run_stage(
        "metrics_calculation",
        lambda: calculate_event_metrics(cleaning),
    )

    _run_stage(
        "postgresql",
        lambda: write_postgres_batch(
            cleaning.cleaned_events,
            anomalies,
            settings=postgres_settings,
        ),
    )
    _run_stage(
        "processed_data",
        lambda: write_processed_batch(cleaning.cleaned_events, producer),
    )
    _run_stage(
        "anomalies_topic",
        lambda: write_anomaly_batch(anomalies, producer),
    )
    _run_stage(
        "invalid_events_topic",
        lambda: write_invalid_batch(cleaning.invalid_events, producer),
    )

    if metrics_callback is not None:
        try:
            metrics_callback(metrics, batch_id)
        except Exception:
            LOGGER.exception(
                "Metrics callback failed and was ignored batch_id=%s",
                batch_id,
            )
    LOGGER.info(
        "DATA-05 batch complete batch_id=%s received=%s valid=%s invalid=%s metrics=%s",
        batch_id,
        metrics.valid_event_count + metrics.invalid_event_count,
        metrics.valid_event_count,
        metrics.invalid_event_count,
        metrics,
    )
    return metrics


def run_worker(
    consumer: KafkaConsumer,
    producer: KafkaProducer,
    *,
    batch_size: int = KAFKA_BATCH_SIZE,
    poll_timeout_ms: int = KAFKA_BATCH_POLL_TIMEOUT_MS,
    rules: Mapping[str, MeasurementThreshold] | None = None,
    postgres_settings: PostgresSettings | None = None,
    metrics_callback: MetricsCallback | None = None,
    max_batches: int | None = None,
) -> int:
    """Process and commit batches until stopped or the optional limit is met.

    Offsets are committed only after PostgreSQL and both Kafka publishers
    succeed. A failure propagates without committing the consumed batch.
    """
    if max_batches is not None and (
        isinstance(max_batches, bool)
        or not isinstance(max_batches, int)
        or max_batches < 0
    ):
        raise ValueError("max_batches must be a non-negative integer or None")

    validate_topic_configuration()

    batches_processed = 0
    while max_batches is None or batches_processed < max_batches:
        records = poll_batch(
            consumer,
            batch_size=batch_size,
            timeout_ms=poll_timeout_ms,
        )
        if not records:
            continue

        process_batch(
            records,
            producer=producer,
            rules=rules,
            postgres_settings=postgres_settings,
            metrics_callback=metrics_callback,
            batch_id=batches_processed,
        )
        commit_batch(consumer, records)
        batches_processed += 1
    return batches_processed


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
    """Run the worker until interrupted; failures exit without offset commit."""
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    validate_topic_configuration()
    ensure_database_schema()
    with ExitStack() as clients:
        consumer = create_worker_consumer()
        clients.callback(consumer.close)
        producer = make_producer(KAFKA_BOOTSTRAP_SERVERS)
        clients.callback(producer.close)
        try:
            run_worker(consumer, producer, rules=_rules_from_environment())
        except KeyboardInterrupt:
            LOGGER.info("Stopping DATA-05 worker")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
