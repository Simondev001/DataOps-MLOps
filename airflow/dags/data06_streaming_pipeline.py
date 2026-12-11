import logging
from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
logger = logging.getLogger(__name__)


def alert_on_retry(context):
    ti = context["task_instance"]
    logger.warning(
        "ALERT: %s.%s is retrying; run_id=%s; attempt=%s",
        ti.dag_id,
        ti.task_id,
        ti.run_id,
        ti.try_number,
    )


def alert_on_failure(context):
    ti = context["task_instance"]
    logger.error(
        "ALERT: %s.%s failed; run_id=%s; error=%s",
        ti.dag_id,
        ti.task_id,
        ti.run_id,
        context.get("exception"),
    )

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

        on_retry_callback=alert_on_retry,
        on_failure_callback=alert_on_failure,
        cwd="/opt/airflow",
        retries=2,
        retry_delay=timedelta(minutes=1),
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
