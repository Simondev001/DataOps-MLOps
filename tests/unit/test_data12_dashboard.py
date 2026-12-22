import pandas as pd
from streamlit.testing.v1 import AppTest

from src.dashboard import governance


def test_monitoring_dashboard_displays_real_results(monkeypatch):
    monkeypatch.setattr(governance, "registry_versions", lambda: pd.DataFrame([{"Version": "1", "RMSE": 2.0}]))
    monkeypatch.setattr(governance, "query_frame", lambda *args: pd.DataFrame([{
        "model_version": "1", "window_end": pd.Timestamp("2026-01-01", tz="UTC"), "status": "ok",
        "results": {"recent_rmse": 2.0, "baseline_rmse": 1.5, "alerts": [], "variables": {}},
    }]))
    app = AppTest.from_string("from src.dashboard.governance import show_registry_monitoring\nshow_registry_monitoring()")
    app.run(timeout=30)
    assert not app.exception
    assert len(app.dataframe) >= 2


def test_monitoring_dashboard_handles_missing_data(monkeypatch):
    monkeypatch.setattr(governance, "registry_versions", lambda: pd.DataFrame())
    monkeypatch.setattr(governance, "query_frame", lambda *args: pd.DataFrame())
    app = AppTest.from_string("from src.dashboard.governance import show_registry_monitoring\nshow_registry_monitoring()")
    app.run(timeout=30)
    assert not app.exception
    assert len(app.info) >= 2
