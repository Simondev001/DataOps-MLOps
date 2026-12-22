"""Daily catalogue synchronization and Production model monitoring."""

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

ENV = {
    "POSTGRES_HOST": "{{ conn.air_quality_postgres.host }}",
    "POSTGRES_CONNECT_PORT": "{{ conn.air_quality_postgres.port or 5432 }}",
    "POSTGRES_DB": "{{ conn.air_quality_postgres.schema }}",
    "POSTGRES_USER": "{{ conn.air_quality_postgres.login }}",
    "POSTGRES_PASSWORD": "{{ conn.air_quality_postgres.password }}",
    "KAFKA_BOOTSTRAP_SERVERS": "{{ conn.air_quality_kafka.extra_dejson['bootstrap.servers'] }}",
    "MLFLOW_TRACKING_URI": "http://mlflow:5000",
    "AIRFLOW_API_URL": "http://airflow-apiserver:8080",
}

with DAG(dag_id="data12_governance", start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
         schedule="@daily", catchup=False, max_active_runs=1, tags=["data-12", "governance"]) as dag:
    sync = BashOperator(task_id="sync_catalogue", bash_command="python -m src.governance.catalogue",
                        cwd="/opt/airflow", env=ENV, append_env=True, retries=2,
                        retry_delay=timedelta(minutes=5))
    monitor = BashOperator(task_id="monitor_production", bash_command="python -m src.governance.monitoring",
                           cwd="/opt/airflow", env=ENV, append_env=True, retries=2,
                           retry_delay=timedelta(minutes=5))
