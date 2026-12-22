"""Runtime helpers for DATA-11 Airflow tasks."""

from datetime import date, timedelta

from src.batch.daily_air_quality import aggregate_day
from src.batch.streaming_readiness import (
    snapshot_offsets, streaming_complete, streaming_group,
)
from src.streaming.postgres_writer import PostgresSettings, _connect


def _connection(name):
    from airflow.sdk.bases.hook import BaseHook

    return BaseHook.get_connection(name)


def _postgres_settings():
    conn = _connection("air_quality_postgres")
    return PostgresSettings(host=conn.host, port=conn.port or 5432,
                            database=conn.schema, user=conn.login, password=conn.password)


def _bootstrap():
    return _connection("air_quality_kafka").extra_dejson["bootstrap.servers"]


def capture_stream_snapshot():
    return snapshot_offsets(_bootstrap())


def wait_for_stream(snapshot):
    return streaming_complete(_bootstrap(), snapshot, streaming_group())


def measurements_available(day: str, lookback_days: int = 7) -> bool:
    """Check for newly ingested measurements in the batch's UTC date window."""
    target = date.fromisoformat(day)
    start = target - timedelta(days=lookback_days - 1)
    end = target + timedelta(days=1)
    with _connect(_postgres_settings()) as connection:
        with connection.cursor() as cursor:
            cursor.execute("""
                SELECT EXISTS (
                    SELECT 1 FROM air_quality_measurements
                    WHERE measured_at >= (%s::date::timestamp AT TIME ZONE 'UTC')
                      AND measured_at < (%s::date::timestamp AT TIME ZONE 'UTC')
                      AND ingested_at >= (%s::date::timestamp AT TIME ZONE 'UTC')
                )
            """, (start, end, target))
            return cursor.fetchone()[0]


def backfill_dates(conf: dict) -> list[dict]:
    """Build inclusive daily task arguments for an explicit historical range."""
    try:
        start = date.fromisoformat(conf["start_date"])
        end = date.fromisoformat(conf["end_date"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("Provide start_date and end_date in YYYY-MM-DD format") from exc
    count = (end - start).days + 1
    if not 1 <= count <= 1000:
        raise ValueError("Backfill must contain between 1 and 1000 days")
    return [{"day": (start + timedelta(days=i)).isoformat()} for i in range(count)]


def aggregate_backfill_day(day: str, lineage_context=None) -> int:
    import logging

    rows = aggregate_day(date.fromisoformat(day), _postgres_settings(), lineage_context=lineage_context)
    logging.getLogger(__name__).info("Backfill UTC day=%s aggregate rows=%s", day, rows)
    return rows
