"""Define model variables and create a chronological train/test split."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

FEATURE_COLUMNS = (
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity",
)
TARGET_COLUMN = "pm2_5"
REQUIRED_COLUMNS = ("measured_at", *FEATURE_COLUMNS, TARGET_COLUMN)


@dataclass(frozen=True)
class DatasetSplit:
    """Feature and target frames for chronological training and evaluation."""

    X_train: pd.DataFrame
    y_train: pd.Series
    X_test: pd.DataFrame
    y_test: pd.Series
    training_keys: pd.DataFrame | None = None


def split_dataset(
    prepared: pd.DataFrame,
    test_fraction: float = 0.2,
) -> DatasetSplit:
    """Build model inputs and split them by timestamp to avoid time leakage."""
    if not isinstance(prepared, pd.DataFrame):
        raise TypeError("prepared must be a Pandas DataFrame")
    if not isinstance(test_fraction, (int, float)) or isinstance(test_fraction, bool):
        raise TypeError("test_fraction must be a number")
    if not 0 < test_fraction < 1:
        raise ValueError("test_fraction must be between 0 and 1")

    missing = set(REQUIRED_COLUMNS) - set(prepared.columns)
    if missing:
        raise ValueError(f"prepared is missing required columns: {sorted(missing)}")

    key_columns = ["sensor_id"] if "sensor_id" in prepared.columns else []
    data = prepared.loc[:, [*REQUIRED_COLUMNS, *key_columns]].copy()
    data["measured_at"] = pd.to_datetime(
        data["measured_at"], errors="coerce", utc=True
    )

    for column in (*FEATURE_COLUMNS, TARGET_COLUMN):
        data[column] = pd.to_numeric(data[column], errors="coerce")
        data[column] = data[column].replace([np.inf, -np.inf], np.nan)

    data = data.dropna(subset=list(REQUIRED_COLUMNS))
    data = data.sort_values("measured_at", kind="stable").reset_index(drop=True)

    timestamps = data["measured_at"].drop_duplicates().sort_values().reset_index(drop=True)
    if len(timestamps) < 2:
        raise ValueError("at least two distinct timestamps are required for a split")

    split_index = int(len(timestamps) * (1 - test_fraction))
    split_index = min(max(split_index, 1), len(timestamps) - 1)
    split_timestamp = timestamps.iloc[split_index]

    train = data[data["measured_at"] < split_timestamp]
    test = data[data["measured_at"] >= split_timestamp]

    if train.empty or test.empty:
        raise ValueError("the chronological split produced an empty dataset")

    return DatasetSplit(
        X_train=train.loc[:, FEATURE_COLUMNS].reset_index(drop=True),
        y_train=train[TARGET_COLUMN].reset_index(drop=True),
        X_test=test.loc[:, FEATURE_COLUMNS].reset_index(drop=True),
        y_test=test[TARGET_COLUMN].reset_index(drop=True),
        training_keys=train.loc[:, [*key_columns, "measured_at"]].reset_index(drop=True),
    )
