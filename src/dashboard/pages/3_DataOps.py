import json
import os
from pathlib import Path
from urllib.request import Request, urlopen

import pandas as pd
import streamlit as st
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(PROJECT_ROOT / ".env")


@st.cache_data(ttl=60)
def load_airflow_runs() -> list[dict]:
    """Authenticate with Airflow and load all runs of the project DAG."""
    base_url = os.getenv("AIRFLOW_API_URL", "").rstrip("/")
    username = os.getenv("AIRFLOW_API_USERNAME")
    password = os.getenv("AIRFLOW_API_PASSWORD")

    if not base_url or not username or not password:
        raise ValueError("Les variables Airflow API sont absentes du fichier .env.")

    token_request = Request(
        f"{base_url}/auth/token",
        data=json.dumps({"username": username, "password": password}).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    with urlopen(token_request, timeout=10) as response:
        token = json.loads(response.read())["access_token"]

    runs = []
    offset = 0
    limit = 100

    while True:
        runs_request = Request(
            f"{base_url}/api/v2/dags/data06_streaming_pipeline/"
            f"dagRuns?limit={limit}&offset={offset}",
            headers={"Authorization": f"Bearer {token}"},
        )
        with urlopen(runs_request, timeout=10) as response:
            batch = json.loads(response.read()).get("dag_runs", [])

        runs.extend(batch)
        if len(batch) < limit:
            break
        offset += limit

    return runs


st.set_page_config(page_title="DataOps — Airflow", page_icon="⚙️", layout="wide")
st.title("Dashboard DataOps")
st.caption("Suivi opérationnel des pipelines et de leurs exécutions Airflow.")

st.subheader("Orchestration Airflow")

try:
    airflow_runs = load_airflow_runs()
    successful_runs = sum(run.get("state") == "success" for run in airflow_runs)
    failed_runs = sum(run.get("state") == "failed" for run in airflow_runs)
    total_runs = len(airflow_runs)

    if airflow_runs:
        latest_run = max(
            airflow_runs,
            key=lambda run: run.get("start_date") or run.get("logical_date") or "",
        )
        latest_state = latest_run.get("state", "inconnu")
        latest_date = (
            latest_run.get("start_date")
            or latest_run.get("logical_date")
            or "Date indisponible"
        )

        if latest_state == "success":
            st.success("Airflow est connecté. Le dernier run a réussi.")
        elif latest_state == "failed":
            st.error("Airflow est connecté. Le dernier run a échoué.")
        else:
            st.info(f"Airflow est connecté. État du dernier run : {latest_state}.")
    else:
        latest_date = None
        st.info("Airflow est connecté, mais aucune exécution du DAG n'est enregistrée.")

    metric_cols = st.columns(3)
    metric_cols[0].metric("Exécutions réussies", successful_runs)
    metric_cols[1].metric("Exécutions échouées", failed_runs)
    metric_cols[2].metric("Exécutions totales", total_runs)

    st.write("DAG : data06_streaming_pipeline")
    if latest_date:
        st.caption(f"Dernière exécution : {latest_date}")

    if airflow_runs:
        st.subheader("Répartition des exécutions")
        status_counts = pd.DataFrame(
            {
                "État": ["Réussies", "Échouées", "Autres"],
                "Exécutions": [
                    successful_runs,
                    failed_runs,
                    total_runs - successful_runs - failed_runs,
                ],
            }
        )
        chart_col, _ = st.columns([1, 1])
        with chart_col:
            st.bar_chart(
                status_counts,
                x="État",
                y="Exécutions",
                horizontal=False,
                sort=False,
                height=250,
                alt="Nombre de runs Airflow par état",
            )

        st.subheader("Exécutions récentes")
        recent_runs = sorted(
            airflow_runs,
            key=lambda run: run.get("start_date") or run.get("logical_date") or "",
            reverse=True,
        )[:10]
        recent_view = pd.DataFrame(
            [
                {
                    "Run": run.get("dag_run_id", "—"),
                    "État": run.get("state", "inconnu"),
                    "Date logique": run.get("logical_date", "—"),
                    "Début": run.get("start_date", "—"),
                    "Fin": run.get("end_date", "—"),
                }
                for run in recent_runs
            ]
        )
        st.dataframe(
            recent_view,
            width="stretch",
            hide_index=True,
            alt="Dix exécutions Airflow les plus récentes",
        )

except Exception as exc:
    st.warning("Les indicateurs Airflow sont momentanément indisponibles.")
    st.caption(f"Détail technique : {exc}")
