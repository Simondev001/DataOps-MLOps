"""Manual historical recomputation of daily air-quality aggregates."""

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def list_days(**context):
    from src.batch.airflow_tasks import backfill_dates

    return backfill_dates(context["dag_run"].conf or {})


def process_day(day, **context):
    from src.batch.airflow_tasks import aggregate_backfill_day

    run = context.get("dag_run")
    return aggregate_backfill_day(day, {
        "dag_id": "data11_air_quality_backfill", "run_id": run.run_id if run else "",
    })


with DAG(
    dag_id="data11_air_quality_backfill",
    description="Recompute historical UTC days using the DATA-11 batch.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["data-11", "backfill"],
) as dag:
    days = PythonOperator(task_id="list_days", python_callable=list_days)
    aggregates = PythonOperator.partial(
        task_id="aggregate_day",
        python_callable=process_day,
        retries=2,
        retry_delay=timedelta(minutes=5),
    ).expand(op_kwargs=days.output)
