"""Daily UTC aggregation of persisted air-quality measurements."""

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable


def capture_snapshot():
    from src.batch.airflow_tasks import capture_stream_snapshot

    return capture_stream_snapshot()


def stream_ready(ti, **_):
    from src.batch.airflow_tasks import wait_for_stream

    return wait_for_stream(ti.xcom_pull(task_ids="capture_stream_snapshot"))


def data_ready(day, **_):
    from src.batch.airflow_tasks import measurements_available

    return measurements_available(day)


with DAG(
    dag_id="data11_daily_air_quality",
    description="Recompute daily air-quality aggregates, including late readings.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["data-11", "batch"],
) as dag:
    snapshot = PythonOperator(
        task_id="capture_stream_snapshot",
        python_callable=capture_snapshot,
        retries=2,
        retry_delay=timedelta(minutes=1),
    )
    stream = PythonSensor(
        task_id="wait_for_stream",
        python_callable=stream_ready,
        mode="reschedule",
        poke_interval=60,
        timeout=3600,
    )
    data = PythonSensor(
        task_id="wait_for_measurements",
        python_callable=data_ready,
        op_kwargs={"day": "{{ data_interval_start | ds }}"},
        mode="reschedule",
        poke_interval=60,
        timeout=3600,
    )
    aggregate = BashOperator(
        task_id="aggregate_daily_measurements",
        bash_command=(
            "python -m src.batch.daily_air_quality "
            "--date {{ data_interval_start | ds }} --lookback-days 7"
        ),
        cwd="/opt/airflow",
        append_env=True,
        env={
            "POSTGRES_HOST": "{{ conn.air_quality_postgres.host }}",
            "POSTGRES_CONNECT_PORT": "{{ conn.air_quality_postgres.port or 5432 }}",
            "POSTGRES_DB": "{{ conn.air_quality_postgres.schema }}",
            "POSTGRES_USER": "{{ conn.air_quality_postgres.login }}",
            "POSTGRES_PASSWORD": "{{ conn.air_quality_postgres.password }}",
        },
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    snapshot >> stream >> data >> aggregate
