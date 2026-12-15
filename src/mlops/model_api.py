"""FastAPI service for PM2.5 model predictions."""

from __future__ import annotations

import os
from functools import lru_cache
from time import monotonic

import mlflow
import mlflow.sklearn
import pandas as pd
from fastapi import FastAPI
from pydantic import BaseModel, Field
from mlflow.tracking import MlflowClient

from src.mlops.dataset import FEATURE_COLUMNS

TRACKING_URI = os.getenv(
    "MLFLOW_TRACKING_URI",
    "http://127.0.0.1:5000",
)
EXPERIMENT_NAME = os.getenv(
    "MLFLOW_EXPERIMENT_NAME",
    "air-quality-pm25-airflow",
)
MODEL_CACHE_TTL_SECONDS = max(
    1, int(os.getenv("MODEL_CACHE_TTL_SECONDS", "300"))
)

app = FastAPI(
    title="Air Quality PM2.5 Prediction API",
    version="1.0.0",
)


class PredictionRequest(BaseModel):
    pm10: float = Field(ge=0)
    no2: float = Field(ge=0)
    o3: float = Field(ge=0)
    temperature: float
    humidity: float = Field(ge=0, le=100)


class PredictionResponse(BaseModel):
    predicted_pm2_5: float
    model_name: str
    run_id: str


@lru_cache(maxsize=2)
def _load_best_model_for_window(cache_window: int) -> tuple[object, str, str]:
    """Load the lowest-RMSE finished model from the MLflow experiment."""
    mlflow.set_tracking_uri(TRACKING_URI)
    client = MlflowClient(tracking_uri=TRACKING_URI)

    experiment = client.get_experiment_by_name(EXPERIMENT_NAME)
    if experiment is None:
        raise RuntimeError(f"MLflow experiment not found: {EXPERIMENT_NAME}")

    runs = client.search_runs(
        experiment_ids=[experiment.experiment_id],
        filter_string="attributes.status = 'FINISHED'",
        order_by=["metrics.rmse ASC"],
        max_results=100,
    )

    best_run = min(
        (
            run
            for run in runs
            if "rmse" in run.data.metrics
            and "model_name" in run.data.params
        ),
        key=lambda run: run.data.metrics["rmse"],
        default=None,
    )
    if best_run is None:
        raise RuntimeError("No finished model run with an RMSE metric was found")

    model_name = best_run.data.params["model_name"]
    model_uri = f"runs:/{best_run.info.run_id}/model"
    model = mlflow.sklearn.load_model(model_uri)

    return model, model_name, best_run.info.run_id


def _load_best_model() -> tuple[object, str, str]:
    """Return the current best model, refreshing the cache at the configured TTL."""
    cache_window = int(monotonic() // MODEL_CACHE_TTL_SECONDS)
    return _load_best_model_for_window(cache_window)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/predict", response_model=PredictionResponse)
def predict(request: PredictionRequest) -> PredictionResponse:
    model, model_name, run_id = _load_best_model()
    features = pd.DataFrame(
        [request.model_dump()],
        columns=FEATURE_COLUMNS,
    )
    prediction = float(model.predict(features)[0])

    return PredictionResponse(
        predicted_pm2_5=prediction,
        model_name=model_name,
        run_id=run_id,
    )
