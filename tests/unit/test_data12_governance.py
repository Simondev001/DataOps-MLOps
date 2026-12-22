from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
from fastapi.testclient import TestClient

from src.governance.monitoring import compare_reference
from src.governance import catalogue
from src.mlops import model_api
from src.mlops.dataset import FEATURE_COLUMNS, TARGET_COLUMN
from src.mlops.model_registry import promote


def frame(offset=0):
    return pd.DataFrame({c: np.arange(40, dtype=float) + offset for c in (*FEATURE_COLUMNS, TARGET_COLUMN)})


class Model:
    def predict(self, x):
        return x["pm10"].to_numpy()


def test_drift_and_insufficient_data():
    status, result = compare_reference(frame(), frame(100), Model(), 1, min_samples=10)
    assert status == "alert" and "drift:pm10" in result["alerts"]
    assert result["variables"]["pm10"]["ks"] == 1
    assert compare_reference(frame(), frame(), Model(), 1, min_samples=10)[0] == "ok"
    status, result = compare_reference(frame(), frame().iloc[:2], Model(), 1, min_samples=10)
    assert status == "insufficient" and "alerts" not in result


def test_performance_degradation():
    class WrongModel:
        def predict(self, x):
            return np.zeros(len(x))

    status, result = compare_reference(frame(), frame(), WrongModel(), 1, min_samples=10)
    assert status == "alert" and "performance:rmse" in result["alerts"]


def test_api_refuses_unapproved_version(monkeypatch):
    model_api._load_version.cache_clear()
    version = SimpleNamespace(version="1", run_id="r", tags={})
    monkeypatch.setattr(model_api, "MlflowClient", lambda **kwargs: SimpleNamespace(
        get_model_version_by_alias=lambda *args: version))
    assert TestClient(model_api.app).get("/health").status_code == 503
    assert TestClient(model_api.app).post("/predict", json={
        "pm10": 1, "no2": 1, "o3": 1, "temperature": 20, "humidity": 50,
    }).status_code == 503


def test_promotion_requires_validation_and_staging(monkeypatch):
    monkeypatch.setenv("DATA12_MAX_RMSE", "5")
    version = SimpleNamespace(run_id="r", tags={})
    run = SimpleNamespace(info=SimpleNamespace(status="FINISHED"), data=SimpleNamespace(metrics={"rmse": 2}))
    calls = []
    client = SimpleNamespace(
        get_model_version=lambda *args: version, get_run=lambda *args: run,
        get_model_version_by_alias=lambda *args: SimpleNamespace(version="1"),
        set_model_version_tag=lambda *args: calls.append(args),
        set_registered_model_alias=lambda *args: calls.append(args),
    )
    with pytest.raises(ValueError):
        promote(client, "1", "production", "test")
    promote(client, "1", "staging", "review")
    version.tags["validated"] = "true"
    promote(client, "1", "production", "approved")
    with pytest.raises(ValueError):
        promote(client, "1", "rollback", "restore")
    version.tags["deployed"] = "true"
    promote(client, "1", "rollback", "restore")
    assert any("production" in call for call in calls)
    run.data.metrics["rmse"] = 10
    with pytest.raises(ValueError):
        promote(client, "1", "staging", "too high")


def test_airflow_catalogue_uses_api_without_importing_dagbag(monkeypatch):
    class Response:
        def __init__(self, value):
            self.value = value

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def read(self):
            import json
            return json.dumps(self.value).encode()

    responses = iter([
        {"access_token": "token"},
        {"dags": [{"dag_id": "demo", "description": "Demo", "timetable_summary": "@daily"}]},
        {"tasks": [{"task_id": "work"}]},
    ])
    monkeypatch.setenv("AIRFLOW_API_URL", "http://airflow-test:8080")
    monkeypatch.setenv("AIRFLOW_API_USERNAME", "test")
    monkeypatch.setenv("AIRFLOW_API_PASSWORD", "secret")
    monkeypatch.setattr(catalogue, "urlopen", lambda *_args, **_kwargs: Response(next(responses)))

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self):
            return Cursor()

    saved = []
    monkeypatch.setattr(catalogue, "connect", lambda: Connection())
    monkeypatch.setattr(catalogue, "upsert_object", lambda _cursor, *args: saved.append(args))

    catalogue.sync_airflow()

    assert saved == [("airflow_dag", "demo", "Airflow", {
        "description": "Demo", "schedule": "@daily", "tasks": ["work"]
    })]
