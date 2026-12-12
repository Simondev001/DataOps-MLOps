"""Train and compare regression models for PM2.5 prediction."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from src.mlops.dataset import DatasetSplit


@dataclass(frozen=True)
class ModelComparisonResult:
    """Fitted models, their evaluation metrics, and the best model name."""

    models: dict[str, object]
    metrics: pd.DataFrame
    best_model_name: str

    @property
    def best_model(self) -> object:
        return self.models[self.best_model_name]


def compare_models(dataset: DatasetSplit) -> ModelComparisonResult:
    """Fit two regressors and rank them by RMSE on the held-out test set."""
    if dataset.X_train.empty or dataset.X_test.empty:
        raise ValueError("training and test features must not be empty")
    if len(dataset.X_train) != len(dataset.y_train):
        raise ValueError("training features and targets must have equal lengths")
    if len(dataset.X_test) != len(dataset.y_test):
        raise ValueError("test features and targets must have equal lengths")
    if list(dataset.X_train.columns) != list(dataset.X_test.columns):
        raise ValueError("training and test features must have matching columns")

    models = {
        "linear_regression": make_pipeline(StandardScaler(), LinearRegression()),
        "random_forest": RandomForestRegressor(
            n_estimators=200,
            random_state=42,
            n_jobs=-1,
        ),
    }
    results = []

    for name, model in models.items():
        model.fit(dataset.X_train, dataset.y_train)
        predictions = model.predict(dataset.X_test)
        mse = mean_squared_error(dataset.y_test, predictions)

        results.append(
            {
                "model": name,
                "mae": float(mean_absolute_error(dataset.y_test, predictions)),
                "rmse": float(np.sqrt(mse)),
                "r2": (
                    float(r2_score(dataset.y_test, predictions))
                    if len(dataset.y_test) > 1
                    else float("nan")
                ),
            }
        )

    metrics = pd.DataFrame(results).sort_values("rmse").reset_index(drop=True)
    return ModelComparisonResult(
        models=models,
        metrics=metrics,
        best_model_name=str(metrics.loc[0, "model"]),
    )
