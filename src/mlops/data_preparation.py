"""Prepare persisted air quality measurements for downstream ML tasks."""

from __future__ import annotations

import numpy as np
import pandas as pd

REQUIRED_COLUMNS = (
    "sensor_id",
    "measured_at",
    "pm2_5",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity",
)
NUMERIC_COLUMNS = REQUIRED_COLUMNS[2:]


def prepare_measurements(measurements: pd.DataFrame) -> pd.DataFrame:
    """Normalize and order measurements while retaining missing readings."""
    if not isinstance(measurements, pd.DataFrame):
        raise TypeError("measurements must be a Pandas DataFrame")

    missing = set(REQUIRED_COLUMNS) - set(measurements.columns)
    if missing:
        raise ValueError(
            f"measurements is missing required columns: {sorted(missing)}"
        )

    prepared = measurements.loc[:, REQUIRED_COLUMNS].copy()
    prepared["sensor_id"] = prepared["sensor_id"].astype("string").str.strip()
    prepared["measured_at"] = pd.to_datetime(
        prepared["measured_at"], errors="coerce", utc=True
    )

    for column in NUMERIC_COLUMNS:
        prepared[column] = pd.to_numeric(prepared[column], errors="coerce")
        prepared[column] = prepared[column].replace([np.inf, -np.inf], np.nan)

    prepared = prepared.dropna(subset=["sensor_id", "measured_at"])
    prepared = prepared[prepared["sensor_id"] != ""]
    prepared = prepared.drop_duplicates(
        subset=["sensor_id", "measured_at"], keep="last"
    )

    return prepared.sort_values(
        ["sensor_id", "measured_at"], kind="stable"
    ).reset_index(drop=True)
