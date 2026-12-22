"""Compare recent observations with the exact training reference of Production."""

import hashlib
import io
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import mlflow
import mlflow.sklearn
from mlflow.exceptions import MlflowException
import numpy as np
import pandas as pd
from mlflow import MlflowClient
from psycopg.types.json import Jsonb

from src.governance.storage import connect
from src.mlops.dataset import FEATURE_COLUMNS, TARGET_COLUMN
from src.mlops.model_registry import MODEL_NAME

LOGGER = logging.getLogger(__name__)


def compare_reference(reference, recent, model, baseline_rmse, *, min_samples=30,
                      ks_threshold=0.2, degradation_ratio=1.25):
    """Compute empirical KS distances and retrospective RMSE on complete rows."""
    if min_samples < 2 or not 0 < ks_threshold <= 1 or degradation_ratio <= 1:
        raise ValueError("Invalid monitoring thresholds")
    columns = [*FEATURE_COLUMNS, TARGET_COLUMN]
    if not set(columns).issubset(reference.columns) or not set(columns).issubset(recent.columns):
        return "insufficient", {"reason": "missing_columns"}
    reference = reference[columns].apply(pd.to_numeric, errors="coerce").replace([np.inf, -np.inf], np.nan).dropna()
    recent = recent[columns].apply(pd.to_numeric, errors="coerce").replace([np.inf, -np.inf], np.nan).dropna()
    result = {"reference_rows": len(reference), "recent_rows": len(recent), "variables": {}}
    if min(len(reference), len(recent)) < min_samples:
        return "insufficient", {**result, "reason": "too_few_complete_rows"}
    alerts = []
    for column in columns:
        a, b = np.sort(reference[column].to_numpy()), np.sort(recent[column].to_numpy())
        points = np.unique(np.concatenate([a, b]))
        ks = float(np.max(np.abs(np.searchsorted(a, points, side="right") / len(a)
                                 - np.searchsorted(b, points, side="right") / len(b))))
        low, high = float(points[0]), float(points[-1])
        if low == high:
            low, high = low - 0.5, high + 0.5
        edges = np.linspace(low, high, 11)
        result["variables"][column] = {
            "ks": ks, "bin_edges": edges.tolist(),
            "reference_counts": np.histogram(a, bins=edges)[0].tolist(),
            "recent_counts": np.histogram(b, bins=edges)[0].tolist(),
        }
        if ks >= ks_threshold:
            alerts.append(f"drift:{column}")
    predictions = np.asarray(model.predict(recent[list(FEATURE_COLUMNS)]), dtype=float)
    rmse = float(np.sqrt(np.mean((predictions - recent[TARGET_COLUMN].to_numpy()) ** 2)))
    if not np.isfinite(rmse):
        raise ValueError("Non-finite prediction metric")
    result["recent_rmse"] = rmse
    result["baseline_rmse"] = float(baseline_rmse) if baseline_rmse is not None and np.isfinite(baseline_rmse) else None
    if result["baseline_rmse"] is not None and rmse > result["baseline_rmse"] * degradation_ratio:
        alerts.append("performance:rmse")
    result["alerts"] = alerts
    result["thresholds"] = {"ks": ks_threshold, "rmse_ratio": degradation_ratio, "min_samples": min_samples}
    return ("alert" if alerts else "ok"), result


def save_result(version, run_id, window_end, status, result):
    with connect() as connection:
        with connection.cursor() as cursor:
            cursor.execute("""
                INSERT INTO model_monitoring_results
                  (model_name, model_version, run_id, window_end, status, results)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (model_name, model_version, window_end) DO UPDATE SET
                  run_id=EXCLUDED.run_id, status=EXCLUDED.status, results=EXCLUDED.results, observed_at=NOW()
            """, (MODEL_NAME, str(version), run_id, window_end, status, Jsonb(result)))


def run_monitoring():
    uri = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
    mlflow.set_tracking_uri(uri)
    client = MlflowClient(tracking_uri=uri, registry_uri=uri)
    try:
        registered = client.get_registered_model(MODEL_NAME)
    except MlflowException as exc:
        if exc.error_code == "RESOURCE_DOES_NOT_EXIST":
            LOGGER.info("No registered model; monitoring skipped")
            return
        raise
    if "production" not in registered.aliases:
        LOGGER.info("No production alias; monitoring skipped")
        return
    version = client.get_model_version_by_alias(MODEL_NAME, "production")
    if version.tags.get("validated") != "true" or version.tags.get("deployed") != "true":
        raise ValueError("Production version is not approved")
    end = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    days = int(os.getenv("DATA12_WINDOW_DAYS", "7"))
    if days < 1:
        raise ValueError("DATA12_WINDOW_DAYS must be positive")
    run = client.get_run(version.run_id)
    digest = run.data.tags.get("training_reference_sha256")
    if not digest:
        save_result(version.version, version.run_id, end, "insufficient", {"reason": "no_training_reference"})
        return
    path = client.download_artifacts(version.run_id, "reference/training.csv")
    content = Path(path).read_bytes()
    if hashlib.sha256(content.replace(b"\r\n", b"\n")).hexdigest() != digest:
        raise ValueError("Training reference checksum mismatch")
    reference = pd.read_csv(io.BytesIO(content))
    with connect() as connection:
        recent = pd.read_sql_query("""
            SELECT pm10, no2, o3, temperature, humidity, pm2_5
            FROM air_quality_measurements WHERE measured_at >= %s AND measured_at < %s
            ORDER BY measured_at DESC LIMIT 10000
        """, connection, params=(end - timedelta(days=days), end))
    model = mlflow.sklearn.load_model(f"models:/{MODEL_NAME}/{version.version}")
    status, result = compare_reference(reference, recent, model, run.data.metrics.get("rmse"),
        min_samples=int(os.getenv("DATA12_MIN_SAMPLES", "30")),
        ks_threshold=float(os.getenv("DATA12_DRIFT_KS_THRESHOLD", "0.2")),
        degradation_ratio=float(os.getenv("DATA12_RMSE_DEGRADATION_RATIO", "1.25")))
    result["window_days"] = days
    save_result(version.version, version.run_id, end, status, result)
    if status == "alert":
        LOGGER.warning("Model monitoring alert version=%s alerts=%s", version.version, result["alerts"])
    else:
        LOGGER.info("Model monitoring version=%s status=%s", version.version, status)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_monitoring()
