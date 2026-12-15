"""Track model comparison runs and artifacts with MLflow."""

from __future__ import annotations

import os

import mlflow
import mlflow.sklearn
import numpy as np

from src.mlops.dataset import FEATURE_COLUMNS, TARGET_COLUMN
from src.mlops.model_training import ModelComparisonResult


def log_model_comparison(
    result: ModelComparisonResult,
    experiment_name: str = "air-quality-pm25",
    tracking_uri: str | None = None,
) -> dict[str, str]:
    """Log each fitted candidate model and its evaluation metrics to MLflow."""
    if not result.models:
        raise ValueError("result must contain at least one fitted model")

    uri = tracking_uri or os.getenv(
        "MLFLOW_TRACKING_URI",
        "sqlite:///mlflow.db",
    )
    mlflow.set_tracking_uri(uri)
    mlflow.set_experiment(experiment_name)

    run_ids: dict[str, str] = {}

    for model_name, model in result.models.items():
        rows = result.metrics[result.metrics["model"] == model_name]
        if rows.empty:
            raise ValueError(f"metrics are missing for model: {model_name}")

        row = rows.iloc[0]

        with mlflow.start_run(run_name=model_name) as run:
            mlflow.log_params(
                {
                    "model_name": model_name,
                    "target": TARGET_COLUMN,
                    "features": ",".join(FEATURE_COLUMNS),
                    "split_strategy": "chronological",
                }
            )

            metrics = {
                metric: float(row[metric])
                for metric in ("mae", "rmse", "r2")
                if metric in row and np.isfinite(row[metric])
            }
            mlflow.log_metrics(metrics)

            mlflow.set_tags(
                {
                    "best_model": str(
                        model_name == result.best_model_name
                    ).lower(),
                    "experiment_type": "model_comparison",
                }
            )

            trusted_types = (
                ["sklearn.tree._tree.Tree"]
                if model_name == "random_forest"
                else None
            )
            mlflow.sklearn.log_model(
                model,
                name="model",
                skops_trusted_types=trusted_types,
            )

            run_ids[model_name] = run.info.run_id

    return run_ids