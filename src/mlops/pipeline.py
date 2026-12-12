"""Load measurements, train candidate models, and track the results."""

from __future__ import annotations

import logging
import os

import pandas as pd
import psycopg

from src.mlops.data_preparation import prepare_measurements
from src.mlops.dataset import split_dataset
from src.mlops.experiment_tracking import log_model_comparison
from src.mlops.model_training import compare_models
from src.streaming.config import (
    POSTGRES_CONNECT_PORT,
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_USER,
)

LOGGER = logging.getLogger(__name__)

MEASUREMENT_COLUMNS = (
    "sensor_id",
    "measured_at",
    "pm2_5",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity",
)


def run_pipeline() -> dict[str, str]:
    """Run the end-to-end ML workflow against persisted PostgreSQL data."""
    with psycopg.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_CONNECT_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        connect_timeout=10,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT sensor_id, measured_at, pm2_5, pm10, no2, o3,
                       temperature, humidity
                FROM air_quality_measurements
                ORDER BY measured_at, sensor_id
                """
            )
            rows = cursor.fetchall()

    if not rows:
        raise ValueError("No measurements found in air_quality_measurements")

    raw_data = pd.DataFrame(rows, columns=MEASUREMENT_COLUMNS)
    prepared = prepare_measurements(raw_data)
    dataset = split_dataset(prepared)
    comparison = compare_models(dataset)

    run_ids = log_model_comparison(
        comparison,
        experiment_name="air-quality-pm25-airflow",
        tracking_uri=os.getenv("MLFLOW_TRACKING_URI"),
    )
    LOGGER.info("MLflow runs created: %s", run_ids)
    LOGGER.info("Model comparison:\n%s", comparison.metrics)
    return run_ids


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_pipeline()
