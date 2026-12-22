"""Shared PostgreSQL persistence for governance records."""

from psycopg.types.json import Jsonb
import uuid

from src.streaming.postgres_writer import PostgresSettings, _connect


def connect():
    return _connect(PostgresSettings())


def record_edge(cursor, source, target, process, execution_id, details=None):
    cursor.execute("""
        INSERT INTO data_lineage_edges (source, target, process, execution_id, details)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (source, target, process, execution_id)
        DO UPDATE SET details = EXCLUDED.details, observed_at = NOW()
    """, (source, target, process, execution_id, Jsonb(details or {})))


def record_prediction(model_name, version, run_id):
    prediction_id = uuid.uuid4().hex
    with connect() as connection:
        with connection.cursor() as cursor:
            record_edge(cursor, f"mlflow:{model_name}/{version}",
                        f"api:predict/{prediction_id}", "prediction", prediction_id,
                        {"run_id": run_id, "model_version": version})
    return prediction_id
