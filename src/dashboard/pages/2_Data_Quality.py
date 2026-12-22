import pandas as pd
import streamlit as st

from src.dashboard.db import connect_read_only
from src.dashboard.governance import query_frame, show_event_rates


st.set_page_config(page_title="Data Quality", layout="wide")
st.title("Data Quality")
st.caption("Derniers résultats des contrôles de qualité enregistrés dans PostgreSQL.")
show_event_rates()


@st.cache_data(ttl=20)
def load_latest_results() -> pd.DataFrame:
    query = """
        SELECT DISTINCT ON (check_name)
            check_name,
            table_name,
            executed_at,
            rows_checked,
            problem_count,
            details::text AS details
        FROM data_quality_results
        ORDER BY check_name, executed_at DESC, result_id DESC
    """

    with connect_read_only() as connection:
        with connection.cursor() as cursor:
            cursor.execute(query)
            rows = cursor.fetchall()
            columns = [column.name for column in cursor.description]

    return pd.DataFrame(rows, columns=columns)


try:
    results = load_latest_results()
except Exception as exc:
    st.error("Impossible de lire les résultats Data Quality dans PostgreSQL.")
    st.caption(f"Détail technique : {exc}")
    st.stop()

if results.empty:
    st.info("Aucun contrôle qualité n'a encore été exécuté.")
    st.stop()

results["problem_count"] = pd.to_numeric(results["problem_count"])
results["rows_checked"] = pd.to_numeric(results["rows_checked"])
results["status"] = results["problem_count"].apply(
    lambda count: "À vérifier" if count > 0 else "OK"
)

last_run = pd.to_datetime(results["executed_at"], utc=True).max()
total_problems = int(results["problem_count"].sum())

col1, col2, col3 = st.columns(3)
col1.metric("Contrôles affichés", len(results))
col2.metric("Problèmes détectés", total_problems)
col3.metric("Dernière exécution", last_run.strftime("%d/%m/%Y %H:%M UTC"))

table = results[
    [
        "check_name",
        "table_name",
        "executed_at",
        "rows_checked",
        "problem_count",
        "status",
        "details",
    ]
].rename(
    columns={
        "check_name": "Contrôle",
        "table_name": "Table",
        "executed_at": "Date d'exécution",
        "rows_checked": "Lignes vérifiées",
        "problem_count": "Problèmes",
        "status": "Statut",
        "details": "Détails",
    }
)

st.dataframe(table, width="stretch", hide_index=True)
completeness = results[results["check_name"] == "completeness"]
if not completeness.empty:
    import json
    missing = json.loads(completeness.iloc[0]["details"])
    st.subheader("Valeurs manquantes au dernier contrôle")
    st.bar_chart(pd.Series(missing, name="Nombre"))

st.subheader("Historique des contrôles")
try:
    history = query_frame("""SELECT executed_at, check_name, rows_checked, problem_count
        FROM data_quality_results ORDER BY executed_at DESC LIMIT 200""")
    if history.empty:
        st.info("Aucun historique disponible.")
    else:
        history["taux de lignes sans problème"] = (
            1 - history["problem_count"] / history["rows_checked"].where(history["rows_checked"] > 0)
        )
        st.dataframe(history, hide_index=True)
except Exception:
    st.info("Historique qualité indisponible.")

if st.button("Actualiser les résultats"):
    load_latest_results.clear()
    st.rerun()
