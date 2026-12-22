"""FastAPI service for PM2.5 model predictions."""

from __future__ import annotations

import os
from functools import lru_cache
from time import monotonic

import mlflow
import mlflow.sklearn
import pandas as pd
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from mlflow.tracking import MlflowClient

from src.mlops.dataset import FEATURE_COLUMNS
from src.mlops.model_registry import MODEL_NAME
from src.governance.storage import record_prediction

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
    model_version: str
    prediction_id: str


@lru_cache(maxsize=2)
def _load_version(version: str, cache_window: int):
    mlflow.set_tracking_uri(TRACKING_URI)
    return mlflow.sklearn.load_model(f"models:/{MODEL_NAME}/{version}")


def _load_production_model() -> tuple[object, str, str]:
    """Resolve the current alias and cache only its model artifact."""
    client = MlflowClient(tracking_uri=TRACKING_URI, registry_uri=TRACKING_URI)
    version = client.get_model_version_by_alias(MODEL_NAME, "production")
    if version.tags.get("validated") != "true" or version.tags.get("deployed") != "true":
        raise RuntimeError("Production version has not been approved")
    cache_window = int(monotonic() // MODEL_CACHE_TTL_SECONDS)
    model = _load_version(str(version.version), cache_window)
    return model, str(version.version), version.run_id


def _approved_model():
    try:
        return _load_production_model()
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Approved production model unavailable") from exc


@app.get("/health")
def health() -> dict[str, str]:
    _, version, run_id = _approved_model()
    return {"status": "ok", "model_name": MODEL_NAME, "model_version": version, "run_id": run_id}


@app.post("/predict", response_model=PredictionResponse)
def predict(request: PredictionRequest) -> PredictionResponse:
    model, version, run_id = _approved_model()
    features = pd.DataFrame(
        [request.model_dump()],
        columns=FEATURE_COLUMNS,
    )
    prediction = float(model.predict(features)[0])
    try:
        prediction_id = record_prediction(MODEL_NAME, version, run_id)
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Prediction lineage unavailable") from exc

    return PredictionResponse(
        predicted_pm2_5=prediction,
        model_name=MODEL_NAME,
        run_id=run_id,
        model_version=version,
        prediction_id=prediction_id,
    )
