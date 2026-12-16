import json
import os
from pathlib import Path
from urllib.request import Request, urlopen

import pandas as pd
import streamlit as st
from dotenv import load_dotenv

from src.dashboard.db import connect_read_only


PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


@st.cache_data(ttl=30)
def load_overview_metrics() -> dict:
    with connect_read_only() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM sensors),
                    COUNT(*),
                    AVG(pm2_5),
                    AVG(temperature),
                    AVG(humidity),
                    MAX(measured_at)
                FROM air_quality_measurements
                WHERE measured_at >= NOW() - INTERVAL '24 hours'
                """
            )
            sensor_count, measurement_count, pm25_avg, temp_avg, humidity_avg, latest = cursor.fetchone()

            cursor.execute("SELECT COUNT(*) FROM data_catalogue_objects")
            catalogue_count = cursor.fetchone()[0]

            cursor.execute(
                """
                SELECT
                    COUNT(*),
                    COALESCE(SUM(problem_count), 0),
                    MAX(executed_at)
                FROM data_quality_results
                WHERE executed_at = (
                    SELECT MAX(executed_at) FROM data_quality_results
                )
                """
            )
            quality_checks, quality_problems, quality_last_run = cursor.fetchone()

    return {
        "sensor_count": sensor_count,
        "measurement_count": measurement_count,
        "pm25_avg": pm25_avg,
        "temp_avg": temp_avg,
        "humidity_avg": humidity_avg,
        "latest_measurement": latest,
        "catalogue_count": catalogue_count,
        "quality_checks": quality_checks,
        "quality_problems": quality_problems,
        "quality_last_run": quality_last_run,
    }


@st.cache_data(ttl=30)
def load_pm25_trend() -> pd.DataFrame:
    query = """
        SELECT date_trunc('hour', measured_at) AS hour, AVG(pm2_5) AS pm2_5
        FROM air_quality_measurements
        WHERE measured_at >= NOW() - INTERVAL '24 hours'
          AND pm2_5 IS NOT NULL
        GROUP BY hour
        ORDER BY hour
    """
    with connect_read_only() as connection:
        with connection.cursor() as cursor:
            cursor.execute(query)
            rows = cursor.fetchall()

    trend = pd.DataFrame(rows, columns=["hour", "PM2.5"])
    if not trend.empty:
        trend["hour"] = pd.to_datetime(trend["hour"], utc=True)
        trend = trend.set_index("hour")
    return trend


@st.cache_data(ttl=30)
def load_pm25_by_sensor() -> pd.DataFrame:
    query = """
        SELECT sensor_id AS capteur, AVG(pm2_5) AS pm25
        FROM air_quality_measurements
        WHERE measured_at >= NOW() - INTERVAL '24 hours'
          AND pm2_5 IS NOT NULL
        GROUP BY sensor_id
        ORDER BY pm25 DESC
        LIMIT 10
    """
    with connect_read_only() as connection:
        with connection.cursor() as cursor:
            cursor.execute(query)
            rows = cursor.fetchall()

    return pd.DataFrame(rows, columns=["Capteur", "PM2.5"])


@st.cache_data(ttl=60)
def load_airflow_runs() -> list[dict]:
    base_url = os.getenv("AIRFLOW_API_URL", "").rstrip("/")
    username = os.getenv("AIRFLOW_API_USERNAME")
    password = os.getenv("AIRFLOW_API_PASSWORD")
    if not base_url or not username or not password:
        raise ValueError("La configuration de l'API Airflow est absente.")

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


st.set_page_config(page_title="Overview", page_icon="🏠", layout="wide")
st.title("Overview")
st.caption("Vue générale des données, de la qualité et des intégrations du projet.")

if st.button("Actualiser l'aperçu", icon=":material/refresh:"):
    load_overview_metrics.clear()
    load_pm25_trend.clear()
    load_airflow_runs.clear()
    st.rerun()

try:
    overview = load_overview_metrics()
    pm25_trend = load_pm25_trend()
except Exception as exc:
    st.error("Impossible de charger l'aperçu depuis PostgreSQL.")
    st.caption(f"Détail technique : {exc}")
    st.stop()


def metric_value(value, suffix=""):
    return "—" if value is None else f"{value:.1f}{suffix}"


kpi_cols = st.columns(5)
kpi_cols[0].metric("Capteurs recensés", overview["sensor_count"], border=True)
kpi_cols[1].metric("Mesures (24 h)", overview["measurement_count"], border=True)
kpi_cols[2].metric("PM2.5 moyen (24 h)", metric_value(overview["pm25_avg"], " µg/m³"), border=True)
kpi_cols[3].metric("Température moyenne (24 h)", metric_value(overview["temp_avg"], " °C"), border=True)
kpi_cols[4].metric("Humidité moyenne (24 h)", metric_value(overview["humidity_avg"], " %"), border=True)

trend_col, ranking_col = st.columns([1.2, 1])

with trend_col:
    st.subheader("Évolution PM2.5 — 24 h")
    if len(pm25_trend) >= 2:
        st.line_chart(
            pm25_trend,
            y_label="Concentration (µg/m³)",
            height=300,
            alt="Moyenne horaire de PM2.5 sur les dernières 24 heures",
        )
    else:
        st.info(
            "Pas assez de points horaires pour tracer une évolution. "
            "Le classement des capteurs reste disponible à côté."
        )

with ranking_col:
    st.subheader("Top 10 — moyenne PM2.5")
    pm25_by_sensor = load_pm25_by_sensor()
    if pm25_by_sensor.empty:
        st.info("Aucune mesure PM2.5 disponible sur les dernières 24 heures.")
    else:
        st.caption("Capteurs classés selon leur moyenne sur les dernières 24 heures.")
        st.bar_chart(
            pm25_by_sensor,
            x="Capteur",
            y="PM2.5",
            horizontal=True,
            sort="-PM2.5",
            height=360,
            alt="Top 10 des capteurs selon leur moyenne PM2.5 sur 24 heures",
        )

st.page_link("pages/0_Air_Quality.py", label="Ouvrir Air Quality")
st.subheader("État des modules")
quality_col, dataops_col, mlops_col = st.columns(3)

with quality_col:
    with st.container(border=True):
        st.markdown("#### Data Quality")
        st.metric("Sources du catalogue", overview["catalogue_count"])
        st.metric("Contrôles récents", overview["quality_checks"])
        st.metric("Problèmes détectés", overview["quality_problems"])
        if overview["quality_last_run"]:
            st.caption(f"Dernière exécution : {overview['quality_last_run']:%d/%m/%Y %H:%M UTC}")
        st.page_link("pages/2_Data_Quality.py", label="Ouvrir Data Quality")

with dataops_col:
    with st.container(border=True):
        st.markdown("#### DataOps — Airflow")
        try:
            airflow_runs = load_airflow_runs()
            succeeded = sum(run.get("state") == "success" for run in airflow_runs)
            failed = sum(run.get("state") == "failed" for run in airflow_runs)
            st.metric("Runs totaux", len(airflow_runs))
            st.caption(f"Réussis : {succeeded} · Échoués : {failed}")
            if airflow_runs:
                latest_run = max(
                    airflow_runs,
                    key=lambda run: run.get("start_date") or run.get("logical_date") or "",
                )
                st.caption(f"Dernier état : {latest_run.get('state', 'inconnu')}")
            else:
                st.caption("Aucun run enregistré.")
        except Exception:
            st.info("API Airflow indisponible ou non configurée.")
        st.page_link("pages/3_DataOps.py", label="Ouvrir DataOps")

with mlops_col:
    with st.container(border=True):
        st.markdown("#### MLOps")
        st.info("MLflow n'est pas encore configuré.")
        st.caption("RMSE, MAE et R² apparaîtront quand des résultats réels de modèle seront disponibles.")
        st.page_link("pages/4_MLOps.py", label="Ouvrir MLOps")

st.caption(
    "Les indicateurs Air Quality et Data Quality viennent de PostgreSQL. "
    "Les informations Airflow viennent de son API."
)
