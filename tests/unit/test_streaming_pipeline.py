import logging
from unittest.mock import Mock, patch

import pytest

import src.streaming.pipeline as pipeline
from src.streaming.event_cleaning import EventCleaningResult
from src.streaming.event_metrics import EventMetrics


def _metrics():
    return EventMetrics(
        valid_event_count=2,
        invalid_event_count=1,
        invalid_events_by_reason={"invalid status": 1},
        null_measurement_counts={"pm2_5": 1},
        null_measurement_rates={"pm2_5": 0.5},
    )


def test_process_batch_runs_all_stages_before_returning_metrics():
    records = [object()]
    producer = object()
    validation = object()
    cleaning = EventCleaningResult(object(), object())
    anomalies = object()
    metrics = _metrics()
    order = []

    with patch.object(
        pipeline, "validate_event_stream", side_effect=lambda value: order.append("validate") or validation
    ), patch.object(
        pipeline, "clean_event_stream", side_effect=lambda value: order.append("clean") or cleaning
    ), patch.object(
        pipeline, "detect_event_anomalies", side_effect=lambda *args: order.append("anomaly") or anomalies
    ), patch.object(
        pipeline, "calculate_event_metrics", side_effect=lambda value: order.append("metrics") or metrics
    ), patch.object(
        pipeline, "write_postgres_batch", side_effect=lambda *args, **kwargs: order.append("postgres")
    ), patch.object(
        pipeline, "write_processed_batch", side_effect=lambda *args: order.append("processed")
    ), patch.object(
        pipeline, "write_anomaly_batch", side_effect=lambda *args: order.append("anomalies")
    ), patch.object(
        pipeline, "write_invalid_batch", side_effect=lambda *args: order.append("invalid")
    ):
        callback_results = []
        result = pipeline.process_batch(
            records,
            producer=producer,
            rules={"pm2_5": object()},
            metrics_callback=lambda value, batch_id: callback_results.append((value, batch_id)),
            batch_id=9,
        )

    assert result is metrics
    assert order == [
        "validate",
        "clean",
        "anomaly",
        "metrics",
        "postgres",
        "processed",
        "anomalies",
        "invalid",
    ]
    assert callback_results == [(metrics, 9)]


def test_process_batch_propagates_output_failure_for_replay(caplog):
    caplog.set_level(logging.ERROR, logger="src.streaming.pipeline")
    cleaning = EventCleaningResult(object(), object())
    failure = RuntimeError("Kafka output unavailable")

    with patch.object(pipeline, "validate_event_stream", return_value=object()), patch.object(
        pipeline, "clean_event_stream", return_value=cleaning
    ), patch.object(
        pipeline, "detect_event_anomalies", return_value=object()
    ), patch.object(
        pipeline, "calculate_event_metrics", return_value=_metrics()
    ), patch.object(
        pipeline, "write_postgres_batch"
    ), patch.object(
        pipeline, "write_processed_batch", side_effect=failure
    ) as processed, patch.object(
        pipeline, "write_anomaly_batch"
    ) as anomalies:
        with pytest.raises(RuntimeError, match="Kafka output unavailable") as raised:
            pipeline.process_batch([object()], producer=object())

    assert raised.value is failure
    processed.assert_called_once()
    anomalies.assert_not_called()
    assert "stage=processed_data" in caplog.text


def test_process_batch_publishes_invalid_events_before_reporting_metrics():
    cleaning = EventCleaningResult(object(), object())
    metrics = _metrics()
    producer = object()
    with patch.object(pipeline, "validate_event_stream", return_value=object()), patch.object(
        pipeline, "clean_event_stream", return_value=cleaning
    ), patch.object(pipeline, "detect_event_anomalies", return_value=object()), patch.object(
        pipeline, "calculate_event_metrics", return_value=metrics
    ), patch.object(pipeline, "write_postgres_batch"), patch.object(
        pipeline, "write_processed_batch"
    ), patch.object(pipeline, "write_anomaly_batch"), patch.object(
        pipeline, "write_invalid_batch", return_value=1
    ) as write_invalid:
        result = pipeline.process_batch([object()], producer=producer)

    assert result is metrics
    write_invalid.assert_called_once_with(cleaning.invalid_events, producer)


def test_run_worker_commits_offsets_only_after_all_batch_sinks_succeed():
    consumer = object()
    producer = object()
    records = [object()]
    order = []

    with patch.object(pipeline, "poll_batch", return_value=records), patch.object(
        pipeline,
        "process_batch",
        side_effect=lambda *args, **kwargs: order.append("process") or _metrics(),
    ), patch.object(
        pipeline, "commit_batch", side_effect=lambda *args: order.append("commit")
    ) as commit:
        batches = pipeline.run_worker(
            consumer,
            producer,
            batch_size=10,
            poll_timeout_ms=50,
            max_batches=1,
        )

    assert batches == 1
    assert order == ["process", "commit"]
    commit.assert_called_once_with(consumer, records)


def test_run_worker_does_not_commit_when_batch_processing_fails():
    consumer = object()
    failure = RuntimeError("PostgreSQL unavailable")

    with patch.object(pipeline, "poll_batch", return_value=[object()]), patch.object(
        pipeline, "process_batch", side_effect=failure
    ), patch.object(pipeline, "commit_batch") as commit:
        with pytest.raises(RuntimeError, match="PostgreSQL unavailable"):
            pipeline.run_worker(consumer, object(), max_batches=1)

    commit.assert_not_called()


def test_run_worker_skips_empty_polls_without_committing():
    records = [object()]
    consumer = object()
    with patch.object(pipeline, "poll_batch", side_effect=[[], records]), patch.object(
        pipeline, "process_batch", return_value=_metrics()
    ) as process, patch.object(pipeline, "commit_batch") as commit:
        assert pipeline.run_worker(consumer, object(), max_batches=1) == 1

    process.assert_called_once()
    commit.assert_called_once_with(consumer, records)


@pytest.mark.parametrize("max_batches", [-1, True, 1.5])
def test_run_worker_rejects_invalid_batch_limit(max_batches):
    with pytest.raises(ValueError, match="max_batches"):
        pipeline.run_worker(object(), object(), max_batches=max_batches)


def test_rules_from_environment_requires_valid_explicit_json(monkeypatch):
    monkeypatch.delenv("DATAOPS_ANOMALY_RULES_JSON", raising=False)
    assert pipeline._rules_from_environment() == {}

    monkeypatch.setenv(
        "DATAOPS_ANOMALY_RULES_JSON",
        '{"pm2_5":{"upper_bound":50,"upper_severity":"high"}}',
    )
    rules = pipeline._rules_from_environment()
    assert rules["pm2_5"].upper_bound == 50
    assert rules["pm2_5"].upper_severity == "high"

    monkeypatch.setenv("DATAOPS_ANOMALY_RULES_JSON", "[]")
    with pytest.raises(ValueError, match="JSON object"):
        pipeline._rules_from_environment()
