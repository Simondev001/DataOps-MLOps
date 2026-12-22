import os

import pandas as pd
import streamlit as st
from mlflow.tracking import MlflowClient
from src.dashboard.governance import show_registry_monitoring


st.set_page_config(page_title="MLOps — Modèles", page_icon="📈", layout="wide")
st.title("Dashboard MLOps")
st.caption("Comparaison des modèles entraînés et suivis dans MLflow.")
show_registry_monitoring()

TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
EXPERIMENT_NAME = os.getenv("MLFLOW_EXPERIMENT_NAME", "air-quality-pm25-airflow")


@st.cache_data(ttl=30)
def load_model_runs(tracking_uri: str, experiment_name: str) -> pd.DataFrame:
    client = MlflowClient(tracking_uri=tracking_uri)
    experiment = client.get_experiment_by_name(experiment_name)

    if experiment is None:
        return pd.DataFrame()

    runs = client.search_runs(
        experiment_ids=[experiment.experiment_id],
        filter_string="attributes.status = 'FINISHED'",
        order_by=["metrics.rmse ASC"],
        max_results=100,
    )

    rows = []
    for run in runs:
        metrics = run.data.metrics
        params = run.data.params

        if not all(name in metrics for name in ("rmse", "mae", "r2")):
            continue

        rows.append(
            {
                "Modèle": params.get("model_name", run.info.run_name),
                "RMSE": metrics["rmse"],
                "MAE": metrics["mae"],
                "R²": metrics["r2"],
                "Créé le": pd.to_datetime(
                    run.info.start_time, unit="ms", utc=True
                ),
                "Meilleur modèle": run.data.tags.get("best_model", "false").lower()
                == "true",
            }
        )

    return pd.DataFrame(rows)


try:
    runs = load_model_runs(TRACKING_URI, EXPERIMENT_NAME)
except Exception as exc:
    st.error("Connexion à MLflow impossible.")
    st.caption(
        "Vérifie que le service MLflow fonctionne et que "
        "MLFLOW_TRACKING_URI est correct."
    )
    st.caption(f"Détail technique : {exc}")
    st.stop()


if runs.empty:
    st.info(
        f"Aucun run terminé avec les métriques attendues dans "
        f"l'expérience « {EXPERIMENT_NAME} »."
    )
    st.stop()


runs = runs.sort_values("RMSE", ascending=True).reset_index(drop=True)
best = runs.iloc[0]

st.success(f"Meilleur modèle selon RMSE : {best['Modèle']}")

metric_cols = st.columns(3)
metric_cols[0].metric("RMSE", f"{best['RMSE']:.3f}")
metric_cols[1].metric("MAE", f"{best['MAE']:.3f}")
metric_cols[2].metric("R²", f"{best['R²']:.3f}")

st.caption(
    f"Scores du modèle {best['Modèle']} — "
    f"expérience MLflow : {EXPERIMENT_NAME}"
)

st.subheader("Comparaison des erreurs")

error_cols = st.columns(2)

with error_cols[0]:
    st.caption("RMSE — plus la valeur est faible, meilleur est le modèle.")
    st.bar_chart(runs.set_index("Modèle")[["RMSE"]])

with error_cols[1]:
    st.caption("MAE — plus la valeur est faible, meilleur est le modèle.")
    st.bar_chart(runs.set_index("Modèle")[["MAE"]])

st.subheader("Coefficient de détermination")
st.bar_chart(runs, x="Modèle", y="R²")

st.subheader("Runs terminés")
display_runs = runs.rename(
    columns={
        "Meilleur modèle": "Meilleur",
        "Créé le": "Date de création",
    }
)
st.dataframe(display_runs, use_container_width=True, hide_index=True)

st.caption(f"Source des résultats : MLflow ({TRACKING_URI})")
