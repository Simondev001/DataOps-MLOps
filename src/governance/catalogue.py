"""Synchronize project metadata and observed lineage into PostgreSQL."""

import logging
import json
import os
from urllib.request import Request, urlopen

from kafka import KafkaAdminClient
from mlflow import MlflowClient
from psycopg.types.json import Jsonb

from src.governance.storage import connect, record_edge
from src.mlops.model_registry import MODEL_NAME
from src.streaming.config import KAFKA_BOOTSTRAP_SERVERS, TOPICS

LOGGER = logging.getLogger(__name__)
TABLES = ("sensors", "air_quality_measurements", "anomalies", "model_predictions",
          "daily_air_quality_aggregates", "data_quality_results", "data_catalogue_objects",
          "data_catalogue_fields", "data_lineage_edges", "model_monitoring_results")


def upsert_object(cursor, kind, name, source, metadata):
    cursor.execute("""
        INSERT INTO data_catalogue_objects
          (object_type, object_name, source_name, description, owner_name,
           update_frequency, metadata, synced_at)
        VALUES (%s, %s, %s, %s, 'DataOps', 'Synchronisation quotidienne', %s, NOW())
        ON CONFLICT (object_type, object_name) DO UPDATE SET
          source_name = EXCLUDED.source_name, metadata = EXCLUDED.metadata,
          synced_at = NOW()
    """, (kind, name, source, f"{kind} {name}", Jsonb(metadata)))


def sync_postgres():
    with connect() as connection:
        with connection.cursor() as cursor:
            for table in TABLES:
                cursor.execute("""
                    SELECT column_name, data_type, is_nullable FROM information_schema.columns
                    WHERE table_schema = current_schema() AND table_name = %s ORDER BY ordinal_position
                """, (table,))
                columns = cursor.fetchall()
                if not columns:
                    LOGGER.warning("Table unavailable: %s", table)
                    continue
                metadata = {}
                cursor.execute("SELECT n_live_tup FROM pg_stat_user_tables WHERE schemaname=current_schema() AND relname=%s", (table,))
                estimate = cursor.fetchone()
                if estimate:
                    metadata["estimated_rows"] = estimate[0]
                cursor.execute("SELECT to_regclass('data_quality_results')")
                if cursor.fetchone()[0]:
                    cursor.execute("""
                        SELECT check_name, rows_checked, problem_count, executed_at
                        FROM data_quality_results WHERE table_name=%s
                        ORDER BY executed_at DESC, result_id DESC LIMIT 4
                    """, (table,))
                    metadata["quality"] = [dict(check=r[0], rows=r[1], problems=r[2], at=r[3].isoformat()) for r in cursor.fetchall()]
                upsert_object(cursor, "postgres_table", table, "PostgreSQL", metadata)
                names = []
                for name, dtype, nullable in columns:
                    names.append(name)
                    cursor.execute("""
                        INSERT INTO data_catalogue_fields
                          (object_type, object_name, field_name, data_type, description, is_nullable)
                        VALUES ('postgres_table', %s, %s, %s, %s, %s)
                        ON CONFLICT (object_type, object_name, field_name) DO UPDATE SET
                          data_type=EXCLUDED.data_type, is_nullable=EXCLUDED.is_nullable
                    """, (table, name, dtype, f"Champ {name}", nullable == "YES"))
                cursor.execute("""DELETE FROM data_catalogue_fields WHERE object_type='postgres_table'
                    AND object_name=%s AND NOT (field_name = ANY(%s))""", (table, names))
            cursor.execute("""SELECT EXISTS (SELECT 1 FROM information_schema.columns
                WHERE table_schema=current_schema() AND table_name='air_quality_measurements'
                AND column_name='source_topic')""")
            if not cursor.fetchone()[0]:
                return
            cursor.execute("""SELECT DISTINCT source_topic, sensor_id FROM air_quality_measurements
                WHERE source_topic IS NOT NULL""")
            for topic, sensor in cursor.fetchall():
                record_edge(cursor, f"iot:sensor/{sensor}", f"kafka:{topic}", "observed_source", "catalogue")
                record_edge(cursor, f"kafka:{topic}", "postgres:air_quality_measurements",
                            "streaming", "catalogue")


def sync_kafka():
    client = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    try:
        topics = client.describe_topics(list(TOPICS))
    finally:
        client.close()
    with connect() as connection:
        with connection.cursor() as cursor:
            for topic in topics:
                if topic["error_code"]:
                    LOGGER.warning("Kafka topic unavailable: %s", topic["topic"])
                    continue
                upsert_object(cursor, "kafka_topic", topic["topic"], "Kafka",
                              {"partitions": len(topic["partitions"])})


def sync_airflow():
    """Read DAG metadata through Airflow's API without initializing Airflow ORM.

    Task subprocesses run under Airflow 3's task SDK and need not inherit the
    scheduler's SQLAlchemy configuration. Importing DagBag here would initialize
    a second Airflow runtime in the BashOperator process.
    """
    base_url = os.getenv("AIRFLOW_API_URL", "http://airflow-apiserver:8080").rstrip("/")
    username = os.getenv("AIRFLOW_API_USERNAME")
    password = os.getenv("AIRFLOW_API_PASSWORD")
    if not username or not password:
        raise RuntimeError("AIRFLOW_API_USERNAME and AIRFLOW_API_PASSWORD are required")

    token_request = Request(
        f"{base_url}/auth/token",
        data=json.dumps({"username": username, "password": password}).encode(),
        headers={"Content-Type": "application/json"}, method="POST",
    )
    with urlopen(token_request, timeout=15) as response:
        token = json.loads(response.read())["access_token"]

    dags, offset, limit = [], 0, 100
    while True:
        request = Request(f"{base_url}/api/v2/dags?limit={limit}&offset={offset}",
                          headers={"Authorization": f"Bearer {token}"})
        with urlopen(request, timeout=15) as response:
            batch = json.loads(response.read()).get("dags", [])
        dags.extend(batch)
        if len(batch) < limit:
            break
        offset += limit

    with connect() as connection:
        with connection.cursor() as cursor:
            for dag in dags:
                dag_id = dag["dag_id"]
                tasks_request = Request(f"{base_url}/api/v2/dags/{dag_id}/tasks?limit=1000",
                                        headers={"Authorization": f"Bearer {token}"})
                with urlopen(tasks_request, timeout=15) as response:
                    tasks = json.loads(response.read()).get("tasks", [])
                upsert_object(cursor, "airflow_dag", dag_id, "Airflow",
                              {"description": dag.get("description"),
                               "schedule": dag.get("timetable_summary") or dag.get("schedule_interval"),
                               "tasks": [task["task_id"] for task in tasks]})


def sync_mlflow():
    uri = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
    client = MlflowClient(tracking_uri=uri, registry_uri=uri)
    experiment = client.get_experiment_by_name("air-quality-pm25-airflow")
    runs, versions = [], []
    if experiment:
        token = None
        while True:
            page = client.search_runs([experiment.experiment_id], max_results=1000, page_token=token)
            runs.extend(page)
            token = page.token
            if not token:
                break
    registered = None
    for model in client.search_registered_models(filter_string=f"name = '{MODEL_NAME}'"):
        registered = model
    if registered:
        token = None
        while True:
            page = client.search_model_versions(f"name = '{MODEL_NAME}'", page_token=token)
            versions.extend(page)
            token = page.token
            if not token:
                break
    with connect() as connection:
        with connection.cursor() as cursor:
            for run in runs:
                rid, tags = run.info.run_id, run.data.tags
                upsert_object(cursor, "mlflow_run", rid, "MLflow", {
                    "status": run.info.status, "metrics": run.data.metrics, "params": run.data.params,
                })
                if tags.get("data_source") == "postgres_table:air_quality_measurements":
                    record_edge(cursor, "postgres:air_quality_measurements", f"mlflow_run:{rid}", "training", rid,
                                {"reference_sha256": tags.get("training_reference_sha256")})
                if tags.get("airflow_dag_id") and tags.get("airflow_run_id"):
                    record_edge(cursor, f"airflow:{tags['airflow_dag_id']}", f"mlflow_run:{rid}",
                                "training", tags["airflow_run_id"])
            for version in versions:
                name = f"{MODEL_NAME}/{version.version}"
                aliases = [a for a, v in registered.aliases.items() if str(v) == str(version.version)]
                upsert_object(cursor, "mlflow_version", name, "MLflow Registry", {
                    "run_id": version.run_id, "aliases": aliases, "tags": dict(version.tags),
                    "created_at_ms": version.creation_timestamp,
                })
                if version.run_id:
                    record_edge(cursor, f"mlflow_run:{version.run_id}", f"mlflow:{name}",
                                "registration", str(version.version))


def main():
    logging.basicConfig(level=logging.INFO)
    failures = []
    for name, sync in (("postgres", sync_postgres), ("kafka", sync_kafka),
                       ("airflow", sync_airflow), ("mlflow", sync_mlflow)):
        try:
            sync()
            LOGGER.info("Catalogue synchronized: %s", name)
        except Exception:
            LOGGER.exception("Catalogue source unavailable: %s", name)
            failures.append(name)
    if failures:
        raise RuntimeError(f"Catalogue sources failed: {', '.join(failures)}")


if __name__ == "__main__":
    main()
