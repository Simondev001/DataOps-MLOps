"""Cached DATA-12 views for the existing Streamlit pages."""

import os

import pandas as pd
import streamlit as st
from mlflow import MlflowClient
from kafka import KafkaConsumer

from src.dashboard.db import connect_read_only
from src.mlops.model_registry import MODEL_NAME
from src.streaming.config import KAFKA_BOOTSTRAP_SERVERS, TOPICS, TOPIC_PROCESSED, TOPIC_INVALID


@st.cache_data(ttl=60)
def query_frame(query, params=()):
    with connect_read_only() as connection:
        cursor = connection.execute(query, params)
        return pd.DataFrame(cursor.fetchall(), columns=[c.name for c in cursor.description])


@st.cache_data(ttl=60)
def kafka_offsets():
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, enable_auto_commit=False,
                             api_version_auto_timeout_ms=5000)
    try:
        from kafka.structs import TopicPartition
        rows = []
        for topic in TOPICS:
            partitions = consumer.partitions_for_topic(topic)
            if not partitions:
                continue
            keys = [TopicPartition(topic, p) for p in partitions]
            starts, ends = consumer.beginning_offsets(keys), consumer.end_offsets(keys)
            rows.append({"topic": topic, "partitions": len(keys),
                         "offsets retenus": sum(ends[k] - starts[k] for k in keys)})
        return pd.DataFrame(rows)
    finally:
        consumer.close()


def show_event_rates():
    try:
        offsets = kafka_offsets().set_index("topic")["offsets retenus"]
        valid, invalid = int(offsets[TOPIC_PROCESSED]), int(offsets[TOPIC_INVALID])
        if valid + invalid:
            a, b = st.columns(2)
            a.metric("Part valide estimée", f"{valid / (valid + invalid):.1%}")
            b.metric("Part invalide estimée", f"{invalid / (valid + invalid):.1%}")
            st.caption("Rapport des plages d’offsets retenues sur processed_data et invalid_events. "
                       "La rétention et les rejouages peuvent modifier ce rapport.")
        else:
            st.info("Aucun événement retenu pour calculer les proportions.")
    except Exception:
        st.info("Proportions Kafka indisponibles.")


@st.cache_data(ttl=60)
def registry_versions():
    uri = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
    client = MlflowClient(tracking_uri=uri, registry_uri=uri)
    models = client.search_registered_models(filter_string=f"name = '{MODEL_NAME}'")
    if not models:
        return pd.DataFrame()
    aliases = models[0].aliases
    rows, token = [], None
    while True:
        page = client.search_model_versions(f"name = '{MODEL_NAME}'", page_token=token)
        for v in page:
            run = client.get_run(v.run_id) if v.run_id else None
            rows.append({"Modèle": v.name, "Version": v.version, "Run ID": v.run_id,
                         "Alias": ", ".join(a for a, n in aliases.items() if str(n) == str(v.version)),
                         "Algorithme": v.tags.get("algorithm"),
                         "RMSE": run.data.metrics.get("rmse") if run else None,
                         "MAE": run.data.metrics.get("mae") if run else None,
                         "R²": run.data.metrics.get("r2") if run else None,
                         "Création": pd.to_datetime(v.creation_timestamp, unit="ms", utc=True)})
        token = page.token
        if not token:
            break
    return pd.DataFrame(rows)


def show_lineage():
    st.subheader("Lineage observé")
    try:
        edges = query_frame("""SELECT source, target, process, execution_id, details, observed_at
            FROM data_lineage_edges ORDER BY observed_at DESC LIMIT 500""")
        if edges.empty:
            st.info("Aucune relation enregistrée pour le moment.")
        else:
            st.dataframe(edges, hide_index=True, width="stretch")
    except Exception:
        st.info("Lineage indisponible. Vérifier la migration DATA-12 et la synchronisation.")


def show_registry_monitoring():
    st.subheader("Versions du Model Registry")
    try:
        versions = registry_versions()
        if versions.empty:
            st.info("Aucune version enregistrée.")
        else:
            st.dataframe(versions, hide_index=True, width="stretch")
    except Exception:
        st.info("Registry indisponible.")
    st.subheader("Model Monitoring")
    try:
        results = query_frame("""SELECT model_version, window_end, status, results
            FROM model_monitoring_results ORDER BY window_end DESC LIMIT 200""")
        if results.empty:
            st.info("Aucun résultat de monitoring enregistré.")
            return
        st.dataframe(results[["model_version", "window_end", "status"]], hide_index=True)
        valid = results[results["status"].isin(["ok", "alert"])].copy()
        if valid.empty:
            st.info("Données insuffisantes pour calculer la dérive.")
            return
        metrics = pd.DataFrame([r for r in valid["results"]])
        metrics["date"] = valid["window_end"].reset_index(drop=True)
        st.line_chart(metrics.set_index("date")[["recent_rmse", "baseline_rmse"]])
        latest = valid.iloc[0]["results"]
        variables = latest.get("variables", {})
        st.write("Alertes", latest.get("alerts", []))
        st.dataframe(pd.DataFrame([{"Variable": k, "KS": v["ks"]} for k, v in variables.items()]))
        if variables:
            variable = st.selectbox("Distribution", list(variables))
            bins = variables[variable]
            st.bar_chart(pd.DataFrame({"Référence": bins["reference_counts"],
                                       "Récent": bins["recent_counts"]}))
    except Exception:
        st.info("Monitoring indisponible. Vérifier la migration et le DAG DATA-12.")
