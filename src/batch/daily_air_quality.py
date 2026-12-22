"""Recompute daily air-quality aggregates from PostgreSQL measurements."""

from __future__ import annotations

import argparse
import logging
import os
from datetime import date, datetime, timedelta, timezone

from src.streaming.postgres_writer import PostgresSettings, _connect
from src.governance.storage import record_edge

LOGGER = logging.getLogger(__name__)

AGGREGATE_SQL = """
    INSERT INTO daily_air_quality_aggregates (
        aggregate_date, sensor_id, pm2_5_avg, pm2_5_min, pm2_5_max,
        pm10_avg, pm10_min, pm10_max, no2_avg, o3_avg,
        temperature_avg, humidity_avg, measurement_count, anomaly_count
    )
    SELECT %s::date, m.sensor_id,
           AVG(m.pm2_5), MIN(m.pm2_5), MAX(m.pm2_5),
           AVG(m.pm10), MIN(m.pm10), MAX(m.pm10),
           AVG(m.no2), AVG(m.o3), AVG(m.temperature), AVG(m.humidity),
           COUNT(*), SUM(a.anomaly_count)
    FROM air_quality_measurements AS m
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS anomaly_count FROM anomalies AS a
        WHERE a.measurement_id = m.measurement_id
    ) AS a
    WHERE m.measured_at >= (%s::date::timestamp AT TIME ZONE 'UTC')
      AND m.measured_at < ((%s::date + 1)::timestamp AT TIME ZONE 'UTC')
    GROUP BY m.sensor_id
"""


def aggregate_day(day: date, settings: PostgresSettings | None = None, *, lineage_context=None) -> int:
    """Replace one UTC day's aggregates atomically and return sensor row count."""
    if type(day) is not date:
        raise TypeError("day must be a date")
    with _connect(settings or PostgresSettings()) as connection:
        with connection.cursor() as cursor:
            # Serialize concurrent reruns for this date, including empty days.
            cursor.execute(
                "SELECT pg_advisory_xact_lock(%s, %s)",
                (110011, (day - date(1970, 1, 1)).days),
            )
            cursor.execute(
                "DELETE FROM daily_air_quality_aggregates WHERE aggregate_date = %s",
                (day,),
            )
            cursor.execute(AGGREGATE_SQL, (day, day, day))
            rows = cursor.rowcount
            if rows:
                context = lineage_context or {
                    "dag_id": os.getenv("AIRFLOW_CTX_DAG_ID", ""),
                    "run_id": os.getenv("AIRFLOW_CTX_DAG_RUN_ID", ""),
                }
                execution = f"{context.get('run_id') or 'manual'}:{day}"
                record_edge(cursor, "postgres:air_quality_measurements",
                            "postgres:daily_air_quality_aggregates", "daily_aggregation",
                            execution, {**context, "utc_date": str(day), "sensor_rows": rows})
    return rows


def run_batch(day: date, lookback_days: int = 1) -> int:
    """Process day and the preceding days, each in its own transaction."""
    if lookback_days < 1:
        raise ValueError("lookback_days must be positive")
    total = 0
    for offset in range(lookback_days):
        target = day - timedelta(days=offset)
        rows = aggregate_day(target)
        LOGGER.info("UTC day=%s aggregate rows=%s", target, rows)
        total += rows
    return total


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat,
                        default=datetime.now(timezone.utc).date() - timedelta(days=1))
    parser.add_argument("--lookback-days", type=int, default=1)
    args = parser.parse_args(argv)
    if args.lookback_days < 1:
        parser.error("--lookback-days must be positive")
    logging.basicConfig(level=logging.INFO)
    run_batch(args.date, args.lookback_days)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
