"""Exercise a real local MLflow SQL registry in a temporary directory."""

from types import SimpleNamespace
import hashlib
from pathlib import Path

import mlflow
import pandas as pd
from mlflow import MlflowClient
from sklearn.linear_model import LinearRegression

from src.mlops.dataset import FEATURE_COLUMNS, TARGET_COLUMN
from src.mlops.experiment_tracking import log_model_comparison
from src.mlops.model_registry import MODEL_NAME, promote, register_version


def test_registry_versions_and_promotions(tmp_path, monkeypatch):
    uri = "sqlite:///" + (tmp_path / "tracking.db").as_posix()
    previous = mlflow.get_tracking_uri()
    try:
        mlflow.set_tracking_uri(uri)
        client = MlflowClient(tracking_uri=uri, registry_uri=uri)
        client.create_experiment("data12-test", artifact_location=(tmp_path / "artifacts").as_uri())
        x = pd.DataFrame({c: range(40) for c in FEATURE_COLUMNS})
        y = pd.Series(range(40), name=TARGET_COLUMN)
        model = LinearRegression().fit(x, y)
        result = SimpleNamespace(models={"linear_regression": model}, best_model_name="linear_regression",
                                 metrics=pd.DataFrame([{"model": "linear_regression", "rmse": 1, "mae": 1, "r2": 0.9}]))
        dataset = SimpleNamespace(X_train=x, y_train=y)
        ids = [log_model_comparison(result, "data12-test", uri, dataset)["linear_regression"] for _ in range(2)]
        versions = list(client.search_model_versions(f"name = '{MODEL_NAME}'"))
        assert len(versions) == 2
        by_run = {v.run_id: v for v in versions}
        assert set(by_run) == set(ids)
        first, second = (by_run[rid].version for rid in ids)
        assert register_version(client, "unused", ids[0]).version == first
        promote(client, first, "staging", "review")
        promote(client, first, "production", "approve")
        promote(client, second, "staging", "review")
        promote(client, second, "production", "approve")
        promote(client, first, "rollback", "restore")
        assert client.get_model_version_by_alias(MODEL_NAME, "production").version == first
        from fastapi.testclient import TestClient
        from src.mlops import model_api

        monkeypatch.setattr(model_api, "TRACKING_URI", uri)
        monkeypatch.setattr(model_api, "record_prediction", lambda *args: "test-prediction")
        model_api._load_version.cache_clear()
        api = TestClient(model_api.app)
        assert api.get("/health").json()["model_version"] == str(first)
        prediction = api.post("/predict", json={"pm10": 2, "no2": 2, "o3": 2,
                                                "temperature": 2, "humidity": 2})
        assert prediction.status_code == 200
        assert prediction.json()["model_version"] == str(first)
        model_api._load_version.cache_clear()
        digest = client.get_run(ids[0]).data.tags["training_reference_sha256"]
        reference = Path(client.download_artifacts(ids[0], "reference/training.csv")).read_bytes()
        assert hashlib.sha256(reference.replace(b"\r\n", b"\n")).hexdigest() == digest
    finally:
        mlflow.set_tracking_uri(previous)
