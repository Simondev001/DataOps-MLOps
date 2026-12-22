"""Track model comparison runs and artifacts with MLflow."""

from __future__ import annotations

import os
import hashlib
from pathlib import Path

import mlflow
import mlflow.sklearn
import numpy as np

from src.mlops.dataset import FEATURE_COLUMNS, TARGET_COLUMN
from src.mlops.model_training import ModelComparisonResult
from src.mlops.model_registry import register_version


def log_model_comparison(
    result: ModelComparisonResult,
    experiment_name: str = "air-quality-pm25",
    tracking_uri: str | None = None,
    training_dataset=None,
    source_metadata: dict | None = None,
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

            if training_dataset is not None:
                reference = training_dataset.X_train.copy()
                reference[TARGET_COLUMN] = training_dataset.y_train.to_numpy()
                csv = reference.to_csv(index=False)
                mlflow.log_text(csv, "reference/training.csv")
                if getattr(training_dataset, "training_keys", None) is not None:
                    mlflow.log_text(training_dataset.training_keys.to_csv(index=False), "reference/keys.csv")
                mlflow.log_dict(source_metadata or {}, "reference/source.json")
                mlflow.set_tags({
                    "data_source": "postgres_table:air_quality_measurements",
                    "airflow_dag_id": os.getenv("AIRFLOW_CTX_DAG_ID", ""),
                    "airflow_run_id": os.getenv("AIRFLOW_CTX_DAG_RUN_ID", ""),
                })

            trusted_types = (
                ["sklearn.tree._tree.Tree"]
                if model_name == "random_forest"
                else None
            )
            model_info = mlflow.sklearn.log_model(
                model,
                name="model",
                skops_trusted_types=trusted_types,
            )

            run_ids[model_name] = run.info.run_id
        if training_dataset is not None:
            client = mlflow.tracking.MlflowClient(tracking_uri=uri, registry_uri=uri)
            reference_path = client.download_artifacts(run.info.run_id, "reference/training.csv")
            digest = hashlib.sha256(Path(reference_path).read_bytes().replace(b"\r\n", b"\n")).hexdigest()
            client.set_tag(run.info.run_id, "training_reference_sha256", digest)
            register_version(client, model_info.model_uri, run.info.run_id, {
                "algorithm": model_name, "training_reference_sha256": digest,
            })

    return run_ids
