from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from src.mlops import experiment_tracking, model_api
from src.mlops.data_preparation import prepare_measurements
from src.mlops.dataset import split_dataset
from src.mlops.model_training import compare_models
from src.mlops import pipeline


def _measurements(count: int = 10) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "sensor_id": ["sensor-a"] * count,
            "measured_at": pd.date_range("2026-01-01", periods=count, freq="h"),
            "pm2_5": np.arange(count, dtype=float) + 1,
            "pm10": np.arange(count, dtype=float) + 2,
            "no2": np.arange(count, dtype=float) + 3,
            "o3": np.arange(count, dtype=float) + 4,
            "temperature": np.arange(count, dtype=float) + 15,
            "humidity": np.arange(count, dtype=float) + 40,
        }
    )


def test_prepare_measurements_drops_invalid_rows_and_keeps_last_duplicate():
    rows = _measurements(3)
    duplicate = rows.iloc[[1]].copy()
    duplicate["pm2_5"] = 99
    rows = pd.concat(
        [rows, duplicate, rows.iloc[[0]].assign(sensor_id=" ")],
        ignore_index=True,
    )

    prepared = prepare_measurements(rows)

    assert len(prepared) == 3
    assert prepared.loc[prepared["pm2_5"] == 99, "sensor_id"].tolist() == ["sensor-a"]
    assert str(prepared["measured_at"].dt.tz) == "UTC"


def test_split_dataset_keeps_timestamps_in_only_one_side():
    dataset = split_dataset(prepare_measurements(_measurements()))

    assert len(dataset.X_train) == 8
    assert len(dataset.X_test) == 2
    assert list(dataset.X_train.columns) == ["pm10", "no2", "o3", "temperature", "humidity"]
    assert _measurements()["measured_at"].iloc[7] < _measurements()["measured_at"].iloc[8]


def test_split_dataset_rejects_a_single_timestamp():
    rows = _measurements(1)
    with pytest.raises(ValueError, match="two distinct timestamps"):
        split_dataset(prepare_measurements(rows))


def test_compare_models_returns_ranked_metrics():
    result = compare_models(split_dataset(prepare_measurements(_measurements())))

    assert result.best_model_name in result.models
    assert set(result.metrics["model"]) == {"linear_regression", "random_forest"}
    assert result.metrics["rmse"].is_monotonic_increasing


def test_log_model_comparison_logs_metrics_and_artifacts(monkeypatch):
    dataset = split_dataset(prepare_measurements(_measurements()))
    result = compare_models(dataset)
    calls: list[tuple[str, object]] = []
    run_counter = iter(("run-1", "run-2"))

    monkeypatch.setattr(experiment_tracking.mlflow, "set_tracking_uri", lambda uri: None)
    monkeypatch.setattr(experiment_tracking.mlflow, "set_experiment", lambda name: None)

    @contextmanager
    def start_run(run_name):
        calls.append(("run", run_name))
        yield SimpleNamespace(info=SimpleNamespace(run_id=next(run_counter)))

    monkeypatch.setattr(experiment_tracking.mlflow, "start_run", start_run)
    monkeypatch.setattr(
        experiment_tracking.mlflow,
        "log_params",
        lambda params: calls.append(("params", params)),
    )
    monkeypatch.setattr(
        experiment_tracking.mlflow,
        "log_metrics",
        lambda metrics: calls.append(("metrics", metrics)),
    )
    monkeypatch.setattr(
        experiment_tracking.mlflow,
        "set_tags",
        lambda tags: calls.append(("tags", tags)),
    )
    monkeypatch.setattr(
        experiment_tracking.mlflow.sklearn,
        "log_model",
        lambda model, **kwargs: calls.append(("model", kwargs)),
    )

    run_ids = experiment_tracking.log_model_comparison(result, "test-experiment", "http://mlflow")

    assert set(run_ids) == set(result.models)
    assert len([call for call in calls if call[0] == "model"]) == 2
    assert all("rmse" in call[1] for call in calls if call[0] == "metrics")


def test_predict_returns_model_metadata_and_prediction(monkeypatch):
    class StubModel:
        def predict(self, features):
            assert list(features.columns) == ["pm10", "no2", "o3", "temperature", "humidity"]
            return np.array([12.5])

    monkeypatch.setattr(
        model_api,
        "_load_best_model",
        lambda: (StubModel(), "linear_regression", "run-123"),
    )

    response = TestClient(model_api.app).post(
        "/predict",
        json={"pm10": 5, "no2": 3, "o3": 2, "temperature": 20, "humidity": 50},
    )

    assert response.status_code == 200
    assert response.json() == {
        "predicted_pm2_5": 12.5,
        "model_name": "linear_regression",
        "run_id": "run-123",
    }


def test_predict_validates_measurement_ranges():
    response = TestClient(model_api.app).post(
        "/predict",
        json={"pm10": -1, "no2": 3, "o3": 2, "temperature": 20, "humidity": 50},
    )

    assert response.status_code == 422


def test_load_best_model_selects_lowest_rmse_and_refreshes_after_ttl(monkeypatch):
    model_api._load_best_model_for_window.cache_clear()
    monkeypatch.setattr(model_api, "MODEL_CACHE_TTL_SECONDS", 300)
    ticks = iter((0, 299, 300))
    monkeypatch.setattr(model_api, "monotonic", lambda: next(ticks))
    runs = [
        SimpleNamespace(
            info=SimpleNamespace(run_id="worse"),
            data=SimpleNamespace(metrics={"rmse": 2.0}, params={"model_name": "forest"}),
        ),
        SimpleNamespace(
            info=SimpleNamespace(run_id="best"),
            data=SimpleNamespace(metrics={"rmse": 1.0}, params={"model_name": "linear"}),
        ),
    ]
    client = SimpleNamespace(
        get_experiment_by_name=lambda name: SimpleNamespace(experiment_id="exp-1"),
        search_runs=lambda **kwargs: runs,
    )
    calls = []
    monkeypatch.setattr(model_api, "MlflowClient", lambda **kwargs: client)
    monkeypatch.setattr(model_api.mlflow, "set_tracking_uri", lambda uri: None)
    monkeypatch.setattr(
        model_api.mlflow.sklearn,
        "load_model",
        lambda uri: calls.append(uri) or "loaded-model",
    )

    first = model_api._load_best_model()
    second = model_api._load_best_model()
    refreshed = model_api._load_best_model()

    assert first == ("loaded-model", "linear", "best")
    assert second == first
    assert refreshed == first
    assert calls == ["runs:/best/model", "runs:/best/model"]


def test_run_pipeline_uses_mocked_postgres_and_tracking(monkeypatch):
    rows = [("sensor-a", "2026-01-01T00:00:00Z", 1, 2, 3, 4, 20, 50)]

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, query, params):
            assert "FROM air_quality_measurements" in query
            assert "WHERE measured_at >= NOW()" in query
            assert params == (90,)

        def fetchall(self):
            return rows

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def cursor(self):
            return Cursor()

    monkeypatch.setattr(pipeline.psycopg, "connect", lambda **kwargs: Connection())
    monkeypatch.setattr(pipeline, "prepare_measurements", lambda frame: frame)
    monkeypatch.setattr(pipeline, "split_dataset", lambda frame: "dataset")
    monkeypatch.setattr(
        pipeline,
        "compare_models",
        lambda dataset: SimpleNamespace(metrics="mock metrics"),
    )
    monkeypatch.setattr(
        pipeline,
        "log_model_comparison",
        lambda *args, **kwargs: {"linear_regression": "run-id"},
    )

    assert pipeline.run_pipeline() == {"linear_regression": "run-id"}
