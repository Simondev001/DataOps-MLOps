from datetime import date, timedelta

import pandas as pd
import streamlit as st

from src.dashboard.db import connect_read_only


st.set_page_config(page_title="Qualité de l'air", page_icon="🌫️", layout="wide")
st.title("Qualité de l'air")
st.caption("Mesures IoT enregistrées dans PostgreSQL")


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
    f"· {len(selected_sensors)} capteur(s)"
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


if measurements.empty:
    st.info("Aucune mesure pour cette période et ces capteurs.")
    st.stop()


st.subheader("Tendances de pollution")

pollutants = ["pm2_5", "pm10", "no2", "o3"]
chart_names = {
    "pm2_5": "PM2.5",
    "pm10": "PM10",
    "no2": "NO₂",
    "o3": "O₃",
}

for sensor_id in selected_sensors:
    sensor_data = (
        measurements[measurements["sensor_id"] == sensor_id]
        .set_index("measured_at")
    )
    chart_data = sensor_data[pollutants].rename(columns=chart_names)

    with st.expander(f"Capteur {sensor_id}", expanded=len(selected_sensors) == 1):
        st.line_chart(chart_data, y_label="Concentration (µg/m³)")


st.subheader("Dernière mesure par capteur")
latest = (
    measurements.sort_values("measured_at")
    .groupby("sensor_id")
    .tail(1)
    .sort_values("sensor_id")
)

latest_view = latest[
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

st.dataframe(latest_view, use_container_width=True, hide_index=True)
st.caption(
    f"{len(measurements)} mesure(s) trouvée(s) pour la période sélectionnée. "
    "Le tableau affiche la dernière mesure par capteur."
)