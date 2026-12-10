from datetime import datetime, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


with DAG(
    dag_id="data06_streaming_pipeline",
    description="Run one bounded DATA-05 batch from Kafka.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["data-05", "data-06"],
) as dag:
    process_batch = BashOperator(
        task_id="process_one_batch",
        bash_command=(
            "python -m src.streaming.pipeline "
            "--max-batches 1 "
            "--max-idle-polls 5"
        ),
        cwd="/opt/airflow",
        append_env=True,
        env={
            "POSTGRES_HOST": "{{ conn.air_quality_postgres.host }}",
            "POSTGRES_PORT": "{{ conn.air_quality_postgres.port or 5432 }}",
            "POSTGRES_CONNECT_PORT": "{{ conn.air_quality_postgres.port or 5432 }}",
            "POSTGRES_DB": "{{ conn.air_quality_postgres.schema }}",
            "POSTGRES_USER": "{{ conn.air_quality_postgres.login }}",
            "POSTGRES_PASSWORD": "{{ conn.air_quality_postgres.password }}",
            "KAFKA_BOOTSTRAP_SERVERS": (
                "{{ conn.air_quality_kafka.extra_dejson['bootstrap.servers'] }}"
            ),
            "KAFKA_CONSUMER_GROUP_ID": "air-quality-data06-airflow",
            "DATAOPS_KAFKA_STARTING_OFFSETS": "earliest",
        },
    )
