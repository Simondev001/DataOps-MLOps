"""Daily Airflow orchestration for the PM2.5 ML workflow."""

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG


with DAG(
    dag_id="mlops_training_pipeline",
    description="Prepare data, compare PM2.5 models, and track runs in MLflow.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["mlops", "machine-learning"],
) as dag:
    train_compare_track = BashOperator(
        task_id="train_compare_and_track",
        bash_command="python -m src.mlops.pipeline",
        cwd="/opt/airflow",
        append_env=True,
        env={
            "MLFLOW_TRACKING_URI": "http://mlflow:5000",
            "POSTGRES_HOST": "{{ conn.air_quality_postgres.host }}",
            "POSTGRES_PORT": "{{ conn.air_quality_postgres.port or 5432 }}",
            "POSTGRES_CONNECT_PORT": "{{ conn.air_quality_postgres.port or 5432 }}",
            "POSTGRES_DB": "{{ conn.air_quality_postgres.schema }}",
            "POSTGRES_USER": "{{ conn.air_quality_postgres.login }}",
            "POSTGRES_PASSWORD": "{{ conn.air_quality_postgres.password }}",
        },
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
