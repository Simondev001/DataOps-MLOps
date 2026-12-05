import logging
from unittest.mock import MagicMock, Mock, call, patch

import pytest
from pyspark.sql import DataFrame, SparkSession

import src.streaming.pipeline as pipeline
from src.streaming.event_cleaning import EventCleaningResult
from src.streaming.event_metrics import EventMetrics


def _checkpoint(tmp_path):
    return pipeline.PipelineCheckpoint(str(tmp_path / "one-query-checkpoint"))


def _metrics():
    return EventMetrics(
        valid_event_count=2,
        invalid_event_count=1,
        invalid_events_by_reason={"invalid status": 1},
        null_measurement_counts={"pm2_5": 1},
        null_measurement_rates={"pm2_5": 0.5},
    )


def _pipeline_mocks():
    spark = MagicMock(spec=SparkSession)
    raw_stream = MagicMock(spec=DataFrame)
    cleaned_events = MagicMock(spec=DataFrame)
    invalid_events = MagicMock(spec=DataFrame)
    anomalies = MagicMock(spec=DataFrame)
    validation = object()
    cleaning = EventCleaningResult(cleaned_events, invalid_events)
    query = MagicMock()
    query.id = "spark-query-id"
    writer = MagicMock()
    writer.option.return_value = writer
    writer.foreachBatch.return_value = writer
    writer.start.return_value = query
    raw_stream.writeStream = writer
    return {
        "spark": spark,
        "raw": raw_stream,
        "cleaned": cleaned_events,
        "invalid": invalid_events,
        "anomalies": anomalies,
        "validation": validation,
        "cleaning": cleaning,
        "query": query,
        "writer": writer,
    }


def test_checkpoint_uses_one_setting_and_ignores_legacy_locations(
    monkeypatch, tmp_path
):
    root = tmp_path / "old-checkpoints"
    monkeypatch.setenv("DATAOPS_CHECKPOINT_ROOT", str(root))
    monkeypatch.setenv("DATAOPS_CHECKPOINT_PROCESSED", str(root / "processed_data"))
    monkeypatch.setenv("DATAOPS_CHECKPOINT_ANOMALIES", str(root / "anomalies"))
    monkeypatch.setenv("DATAOPS_CHECKPOINT_POSTGRES", str(root / "postgres"))
    monkeypatch.setenv("DATAOPS_CHECKPOINT_METRICS", str(root / "metrics"))
    monkeypatch.delenv("DATAOPS_CHECKPOINT_PIPELINE", raising=False)

    checkpoint = pipeline.PipelineCheckpoint.from_environment()

    assert checkpoint.location == str(root / "pipeline")
    assert checkpoint.prepare() == str((root / "pipeline").resolve())
    assert (root / "pipeline").is_dir()
    assert not (root / "processed_data").exists()


@pytest.mark.parametrize(
    "location_suffix",
    ["processed_data", "processed_data/nested", ""],
)
def test_checkpoint_rejects_identical_or_nested_legacy_paths(
    monkeypatch, tmp_path, location_suffix
):
    root = tmp_path / "old-checkpoints"
    legacy_processed = root / "processed_data"
    monkeypatch.setenv("DATAOPS_CHECKPOINT_ROOT", str(root))
    monkeypatch.setenv("DATAOPS_CHECKPOINT_PROCESSED", str(legacy_processed))
    location = root / location_suffix

    with pytest.raises(ValueError, match="legacy checkpoint"):
        pipeline.PipelineCheckpoint(str(location)).prepare()


def test_checkpoint_rejects_empty_or_non_local_locations():
    with pytest.raises(ValueError, match="non-empty"):
        pipeline.PipelineCheckpoint(" ")
    with pytest.raises(ValueError, match="local filesystem"):
        pipeline.PipelineCheckpoint("s3a://bucket/checkpoint")


def test_start_pipeline_starts_one_query_and_fans_out_one_microbatch(
    tmp_path, caplog
):
    caplog.set_level(logging.INFO, logger="src.streaming.pipeline")
    mocks = _pipeline_mocks()
    callback_events = []
    rules = {"pm2_5": object()}
    checkpoint = _checkpoint(tmp_path)
    settings = object()
    metrics = _metrics()
    order = Mock()

    with patch.object(
        pipeline.PipelineCheckpoint, "prepare", return_value=str(tmp_path)
    ), patch.object(
        pipeline, "read_raw_stream", return_value=mocks["raw"]
    ) as read_raw, patch.object(
        pipeline, "validate_event_stream", return_value=mocks["validation"]
    ) as validate, patch.object(
        pipeline, "clean_event_stream", return_value=mocks["cleaning"]
    ) as clean, patch.object(
        pipeline, "detect_event_anomalies", return_value=mocks["anomalies"]
    ) as detect, patch.object(
        pipeline, "calculate_event_metrics", return_value=metrics
    ) as calculate, patch.object(
        pipeline,
        "write_postgres_batch",
        side_effect=lambda *args, **kwargs: order("postgres"),
    ) as postgres, patch.object(
        pipeline,
        "write_processed_batch",
        side_effect=lambda *args, **kwargs: order("processed_data"),
    ) as processed, patch.object(
        pipeline,
        "write_anomaly_batch",
        side_effect=lambda *args, **kwargs: order("anomalies"),
    ) as publish_anomalies:
        run = pipeline.start_pipeline(
            spark=mocks["spark"],
            rules=rules,
            checkpoint=checkpoint,
            postgres_settings=settings,
            metrics_callback=lambda result, batch_id: callback_events.append(
                (result, batch_id)
            ),
        )
        batch_df = MagicMock(spec=DataFrame)
        batch_id = 23
        mocks["writer"].foreachBatch.call_args.args[0](batch_df, batch_id)

    read_raw.assert_called_once_with(mocks["spark"])
    mocks["writer"].option.assert_called_once_with(
        "checkpointLocation", str(tmp_path)
    )
    mocks["writer"].foreachBatch.assert_called_once()
    mocks["writer"].start.assert_called_once_with()
    validate.assert_called_once_with(batch_df)
    clean.assert_called_once_with(mocks["validation"])
    detect.assert_called_once_with(mocks["cleaned"], rules)
    calculate.assert_called_once_with(mocks["cleaning"])
    postgres.assert_called_once_with(
        mocks["cleaned"], mocks["anomalies"], settings=settings
    )
    processed.assert_called_once_with(mocks["cleaned"])
    publish_anomalies.assert_called_once_with(mocks["anomalies"])
    assert order.mock_calls == [call("postgres"), call("processed_data"), call("anomalies")]
    assert callback_events == [(metrics, batch_id)]
    assert run.query is mocks["query"]
    assert "batch_id=23" in caplog.text
    assert "received_event_count" in caplog.text
    assert run.owns_spark is False


def test_metrics_callback_errors_do_not_fail_or_repeat_business_writes(tmp_path):
    mocks = _pipeline_mocks()
    metrics = _metrics()

    with patch.object(
        pipeline.PipelineCheckpoint, "prepare", return_value=str(tmp_path)
    ), patch.object(pipeline, "read_raw_stream", return_value=mocks["raw"]), patch.object(
        pipeline, "validate_event_stream", return_value=mocks["validation"]
    ), patch.object(
        pipeline, "clean_event_stream", return_value=mocks["cleaning"]
    ), patch.object(
        pipeline, "detect_event_anomalies", return_value=mocks["anomalies"]
    ), patch.object(
        pipeline, "calculate_event_metrics", return_value=metrics
    ), patch.object(pipeline, "write_postgres_batch") as postgres, patch.object(
        pipeline, "write_processed_batch"
    ) as processed, patch.object(pipeline, "write_anomaly_batch") as anomalies:
        pipeline.start_pipeline(
            spark=mocks["spark"],
            checkpoint=_checkpoint(tmp_path),
            metrics_callback=Mock(side_effect=RuntimeError("metrics offline")),
        )
        callback = mocks["writer"].foreachBatch.call_args.args[0]
        callback(MagicMock(spec=DataFrame), 7)

    postgres.assert_called_once()
    processed.assert_called_once()
    anomalies.assert_called_once()


def test_sink_error_is_logged_with_stage_and_propagated_for_retry(tmp_path, caplog):
    mocks = _pipeline_mocks()
    failure = RuntimeError("postgres unavailable")

    with patch.object(
        pipeline.PipelineCheckpoint, "prepare", return_value=str(tmp_path)
    ), patch.object(pipeline, "read_raw_stream", return_value=mocks["raw"]), patch.object(
        pipeline, "validate_event_stream", return_value=mocks["validation"]
    ), patch.object(
        pipeline, "clean_event_stream", return_value=mocks["cleaning"]
    ), patch.object(
        pipeline, "detect_event_anomalies", return_value=mocks["anomalies"]
    ), patch.object(
        pipeline, "calculate_event_metrics", return_value=_metrics()
    ), patch.object(
        pipeline, "write_postgres_batch", side_effect=failure
    ) as postgres, patch.object(pipeline, "write_processed_batch") as processed:
        pipeline.start_pipeline(spark=mocks["spark"], checkpoint=_checkpoint(tmp_path))
        callback = mocks["writer"].foreachBatch.call_args.args[0]
        with pytest.raises(RuntimeError, match="postgres unavailable") as raised:
            callback(MagicMock(spec=DataFrame), 11)

    assert raised.value is failure
    postgres.assert_called_once()
    processed.assert_not_called()
    assert "batch_id=11" in caplog.text
    assert "stage=postgresql" in caplog.text


def test_retry_after_partial_output_repeats_prior_sinks_and_pg_upsert(tmp_path):
    mocks = _pipeline_mocks()
    metrics = _metrics()
    callback_events = []
    publish_error = RuntimeError("anomalies topic unavailable")

    with patch.object(
        pipeline.PipelineCheckpoint, "prepare", return_value=str(tmp_path)
    ), patch.object(pipeline, "read_raw_stream", return_value=mocks["raw"]), patch.object(
        pipeline, "validate_event_stream", return_value=mocks["validation"]
    ), patch.object(
        pipeline, "clean_event_stream", return_value=mocks["cleaning"]
    ), patch.object(
        pipeline, "detect_event_anomalies", return_value=mocks["anomalies"]
    ), patch.object(
        pipeline, "calculate_event_metrics", return_value=metrics
    ), patch.object(pipeline, "write_postgres_batch") as postgres, patch.object(
        pipeline, "write_processed_batch"
    ) as processed, patch.object(
        pipeline, "write_anomaly_batch", side_effect=[publish_error, None]
    ) as anomalies:
        run = pipeline.start_pipeline(
            spark=mocks["spark"],
            checkpoint=_checkpoint(tmp_path),
            metrics_callback=lambda result, batch_id: callback_events.append(
                (result, batch_id)
            ),
        )
        callback = mocks["writer"].foreachBatch.call_args.args[0]
        batch_df = MagicMock(spec=DataFrame)
        with pytest.raises(RuntimeError, match="anomalies topic unavailable"):
            callback(batch_df, 31)
        callback(batch_df, 31)

    assert postgres.call_count == 2
    assert processed.call_count == 2
    assert anomalies.call_count == 2
    assert callback_events == [(metrics, 31)]


def test_start_failure_closes_owned_session_without_masking_original_error(
    tmp_path,
):
    spark = MagicMock(spec=SparkSession)
    spark.stop.side_effect = RuntimeError("cleanup failed")
    initial_error = RuntimeError("read source failed")

    with patch.object(
        pipeline.PipelineCheckpoint, "prepare", return_value=str(tmp_path)
    ), patch.object(pipeline, "create_spark_session", return_value=spark), patch.object(
        pipeline, "read_raw_stream", side_effect=initial_error
    ):
        with pytest.raises(RuntimeError, match="read source failed") as raised:
            pipeline.start_pipeline(checkpoint=_checkpoint(tmp_path))

    assert raised.value is initial_error
    spark.stop.assert_called_once_with()


def test_pipeline_run_stops_query_and_owned_session_even_if_query_stop_fails():
    spark = MagicMock(spec=SparkSession)
    query = MagicMock()
    query.isActive = True
    query.stop.side_effect = RuntimeError("query stop failed")
    run = pipeline.PipelineRun(
        spark=spark,
        query=query,
        query_id="pipeline-id",
        owns_spark=True,
    )

    with pytest.raises(RuntimeError, match="query stop failed"):
        run.stop()

    query.stop.assert_called_once_with()
    spark.stop.assert_called_once_with()


def test_rules_from_environment_requires_explicit_valid_json(monkeypatch):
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
