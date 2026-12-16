from datetime import date, timedelta

import pandas as pd
import streamlit as st

from src.dashboard.db import connect_read_only


st.set_page_config(
    page_title="Qualité de l'air",
    page_icon="🌫️",
    layout="wide",
)


@st.cache_data(ttl=30)
def load_sensor_ids() -> list[str]:
    with connect_read_only() as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT sensor_id FROM sensors ORDER BY sensor_id")
            return [row[0] for row in cursor.fetchall()]


@st.cache_data(ttl=30)
def load_measurements(
    start_date: date,
    end_before: date,
    sensor_ids: tuple[str, ...],
) -> pd.DataFrame:
    query = """
        SELECT sensor_id, measured_at,
               pm2_5, pm10, no2, o3, temperature, humidity
        FROM air_quality_measurements
        WHERE measured_at >= %s
          AND measured_at < %s
          AND sensor_id = ANY(%s)
        ORDER BY measured_at
    """

    with connect_read_only() as connection:
        with connection.cursor() as cursor:
            cursor.execute(query, (start_date, end_before, list(sensor_ids)))
            rows = cursor.fetchall()
            columns = [column.name for column in cursor.description]

    frame = pd.DataFrame(rows, columns=columns)

    if not frame.empty:
        frame["measured_at"] = pd.to_datetime(frame["measured_at"], utc=True)

    return frame


def format_mean(frame: pd.DataFrame, column: str) -> str:
    values = frame[column].dropna()

    if values.empty:
        return "—"

    return f"{values.mean():.1f}"


st.title("Qualité de l'air")
st.caption("Mesures du simulateur IoT enregistrées dans PostgreSQL")

if st.button("Actualiser les données", icon=":material/refresh:"):
    load_sensor_ids.clear()
    load_measurements.clear()
    st.rerun()


try:
    sensor_options = load_sensor_ids()
    st.success("Connexion PostgreSQL réussie")
except Exception as exc:
    st.error(
        "Connexion à PostgreSQL impossible. Vérifie que le conteneur postgres "
        "fonctionne et que les variables du fichier .env sont correctes."
    )
    st.caption(f"Détail technique : {exc}")
    st.stop()


if not sensor_options:
    st.info("Aucun capteur n'est enregistré dans la table sensors.")
    st.stop()


today = date.today()

with st.sidebar:
    st.header("Filtres")

    selected_period = st.date_input(
        "Période",
        value=(today - timedelta(days=6), today),
        max_value=today,
        help="Les dates de début et de fin sont incluses.",
    )

    selected_sensors = st.multiselect(
        "Capteurs",
        options=sensor_options,
        default=sensor_options,
    )


if not isinstance(selected_period, (tuple, list)) or len(selected_period) != 2:
    st.info("Choisis une date de début et une date de fin.")
    st.stop()

start_date, end_date = selected_period

if start_date > end_date:
    st.error("La date de début doit être avant la date de fin.")
    st.stop()

if not selected_sensors:
    st.info("Sélectionne au moins un capteur.")
    st.stop()


st.caption(
    f"Période sélectionnée : {start_date:%d/%m/%Y} – {end_date:%d/%m/%Y} "
    f"· {len(selected_sensors)} capteur(s) sélectionné(s)"
)

try:
    measurements = load_measurements(
        start_date,
        end_date + timedelta(days=1),
        tuple(selected_sensors),
    )
except Exception as exc:
    st.error("La lecture des mesures a échoué.")
    st.caption(f"Détail technique : {exc}")
    st.stop()


metric_cols = st.columns(5)

metric_cols[0].metric(
    "Capteurs recensés",
    len(sensor_options),
    border=True,
)

metric_cols[1].metric(
    "PM2.5 moyen (µg/m³)",
    format_mean(measurements, "pm2_5"),
    border=True,
)

metric_cols[2].metric(
    "Température moyenne (°C)",
    format_mean(measurements, "temperature"),
    border=True,
)

metric_cols[3].metric(
    "Humidité moyenne (%)",
    format_mean(measurements, "humidity"),
    border=True,
)

metric_cols[4].metric(
    "Mesures affichées",
    len(measurements),
    border=True,
)

if measurements.empty:
    st.info("Aucune mesure pour cette période et ces capteurs.")
    st.stop()


st.subheader("Évolution moyenne du PM2.5")

trend = (
    measurements.dropna(subset=["pm2_5"])
    .groupby("measured_at", as_index=False)["pm2_5"]
    .mean()
    .sort_values("measured_at")
    .set_index("measured_at")
    .rename(columns={"pm2_5": "PM2.5"})
)

if trend.empty:
    st.info("Aucune valeur PM2.5 disponible pour le graphique.")
else:
    st.line_chart(
        trend,
        y_label="Concentration (µg/m³)",
        height=300,
        alt="Évolution moyenne du PM2.5 sur la période sélectionnée",
    )


latest = (
    measurements.sort_values("measured_at")
    .groupby("sensor_id")
    .tail(1)
    .sort_values("sensor_id")
)

st.subheader("Capteurs")

sensor_cols = st.columns(3)

for index, (_, row) in enumerate(latest.iterrows()):
    with sensor_cols[index % 3]:
        with st.container(border=True):
            st.markdown(f"**{row['sensor_id']}**")

            pm25 = row["pm2_5"]
            pm25_text = "—" if pd.isna(pm25) else f"{pm25:.1f} µg/m³"
            st.markdown(f"**Dernier PM2.5 :** {pm25_text}")

            measured_at = row["measured_at"]
            st.caption(f"{measured_at:%d/%m/%Y %H:%M:%S} UTC")


st.subheader("Dernières mesures")

recent = measurements.sort_values(
    "measured_at",
    ascending=False,
).head(10).copy()

recent["measured_at"] = recent["measured_at"].dt.strftime(
    "%d/%m/%Y %H:%M:%S UTC"
)

recent_view = recent[
    [
        "sensor_id",
        "measured_at",
        "pm2_5",
        "pm10",
        "no2",
        "o3",
        "temperature",
        "humidity",
    ]
].rename(
    columns={
        "sensor_id": "Capteur",
        "measured_at": "Date de mesure",
        "pm2_5": "PM2.5 (µg/m³)",
        "pm10": "PM10 (µg/m³)",
        "no2": "NO₂ (µg/m³)",
        "o3": "O₃ (µg/m³)",
        "temperature": "Température (°C)",
        "humidity": "Humidité (%)",
    }
)

st.dataframe(
    recent_view,
    width="stretch",
    hide_index=True,
    alt="Dix mesures les plus récentes de la période sélectionnée",
)

st.caption(
    f"{len(measurements)} mesure(s) trouvée(s). "
    "Le tableau affiche les dix plus récentes."
)