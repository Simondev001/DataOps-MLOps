"""Transactional, idempotent PostgreSQL persistence for Pandas batches."""

from __future__ import annotations

from dataclasses import dataclass, field
from numbers import Integral

import pandas as pd

from src.streaming.config import (
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_CONNECT_PORT,
    POSTGRES_USER,
)
from src.streaming.event_schema import MEASUREMENT_FIELDS


MEASUREMENT_COLUMNS = (
    "sensor_id",
    "timestamp",
    "latitude",
    "longitude",
    *MEASUREMENT_FIELDS,
    "status",
    "topic",
    "partition",
    "offset",
)
ANOMALY_COLUMNS = (
    "sensor_id",
    "timestamp",
    "measurement",
    "value",
    "anomaly_type",
    "severity",
    "rule_code",
    "description",
    "source_topic",
    "source_partition",
    "source_offset",
)


@dataclass(frozen=True)
class PostgresSettings:
    """PostgreSQL connection parameters."""

    host: str = POSTGRES_HOST
    port: int = POSTGRES_CONNECT_PORT
    database: str = POSTGRES_DB
    user: str = POSTGRES_USER
    password: str = field(default=POSTGRES_PASSWORD, repr=False)


def _connect(settings: PostgresSettings):
    """Open a Psycopg connection lazily so unit tests can mock the database."""
    import psycopg

    return psycopg.connect(
        host=settings.host,
        port=settings.port,
        dbname=settings.database,
        user=settings.user,
        password=settings.password,
        connect_timeout=10,
    )


def _require_columns(
    dataframe: pd.DataFrame,
    required: tuple[str, ...],
    name: str,
) -> None:
    if not isinstance(dataframe, pd.DataFrame):
        raise TypeError(f"{name} must be a Pandas DataFrame")
    missing = set(required) - set(dataframe.columns)
    if missing:
        raise ValueError(f"{name} is missing required columns: {sorted(missing)}")


def _source_identity(row, *, anomaly: bool = False) -> tuple[str, int, int]:
    names = (
        ("source_topic", "source_partition", "source_offset")
        if anomaly
        else ("topic", "partition", "offset")
    )
    topic, partition, offset = (row[name] for name in names)
    if not isinstance(topic, str) or not topic:
        raise ValueError("Kafka source topic must be a non-empty string")
    if (
        isinstance(partition, bool)
        or not isinstance(partition, Integral)
        or partition < 0
    ):
        raise ValueError("Kafka source partition must be a non-negative integer")
    if isinstance(offset, bool) or not isinstance(offset, Integral) or offset < 0:
        raise ValueError("Kafka source offset must be a non-negative integer")
    return topic, int(partition), int(offset)


def _database_value(value):
    if value is None or pd.isna(value):
        return None
    if hasattr(value, "item"):
        return value.item()
    return value


def _upsert_sensor(cursor, row) -> None:
    cursor.execute(
        """
        INSERT INTO sensors (
            sensor_id, latitude, longitude, status, last_observed_at
        ) VALUES (%s, %s, %s, %s, %s::timestamptz)
        ON CONFLICT (sensor_id) DO UPDATE SET
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            status = EXCLUDED.status,
            last_observed_at = EXCLUDED.last_observed_at
        WHERE sensors.last_observed_at IS NULL
           OR EXCLUDED.last_observed_at >= sensors.last_observed_at
        """,
        (
            _database_value(row["sensor_id"]),
            _database_value(row["latitude"]),
            _database_value(row["longitude"]),
            _database_value(row["status"]),
            _database_value(row["timestamp"]),
        ),
    )


def _upsert_measurement(
    cursor,
    row,
    source_identity: tuple[str, int, int],
) -> int:
    cursor.execute(
        """
        INSERT INTO air_quality_measurements (
            sensor_id, measured_at, source_topic, source_partition, source_offset,
            pm2_5, pm10, no2, o3, temperature, humidity
        ) VALUES (%s, %s::timestamptz, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_topic, source_partition, source_offset) DO UPDATE SET
            sensor_id = EXCLUDED.sensor_id,
            measured_at = EXCLUDED.measured_at,
            pm2_5 = EXCLUDED.pm2_5,
            pm10 = EXCLUDED.pm10,
            no2 = EXCLUDED.no2,
            o3 = EXCLUDED.o3,
            temperature = EXCLUDED.temperature,
            humidity = EXCLUDED.humidity
        RETURNING measurement_id
        """,
        (
            _database_value(row["sensor_id"]),
            _database_value(row["timestamp"]),
            *source_identity,
            *(_database_value(row[field]) for field in MEASUREMENT_FIELDS),
        ),
    )
    result = cursor.fetchone()
    if result is None:
        raise RuntimeError("PostgreSQL did not return measurement_id after upsert")
    return int(result[0])


def _upsert_anomaly(cursor, row) -> None:
    identity = _source_identity(row, anomaly=True)
    cursor.execute(
        """
        SELECT measurement_id, sensor_id
        FROM air_quality_measurements
        WHERE source_topic = %s
          AND source_partition = %s
          AND source_offset = %s
        """,
        identity,
    )
    measurement = cursor.fetchone()
    if measurement is None:
        raise RuntimeError(
            "No measurement found for anomaly Kafka identity "
            f"{identity!r}"
        )
    measurement_sensor_id = measurement[1]
    anomaly_sensor_id = _database_value(row["sensor_id"])
    if anomaly_sensor_id != measurement_sensor_id:
        raise ValueError(
            "Anomaly sensor_id does not match the sensor for its "
            f"Kafka measurement {identity!r}: "
            f"{anomaly_sensor_id!r} != {measurement_sensor_id!r}"
        )

    cursor.execute(
        """
        INSERT INTO anomalies (
            sensor_id, measurement_id, rule_code, description, severity
        ) VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (measurement_id, rule_code) DO UPDATE SET
            sensor_id = EXCLUDED.sensor_id,
            description = EXCLUDED.description,
            severity = EXCLUDED.severity
        """,
        (
            anomaly_sensor_id,
            int(measurement[0]),
            _database_value(row["rule_code"]),
            _database_value(row["description"]),
            _database_value(row["severity"]),
        ),
    )


def write_postgres_batch(
    cleaned_events: pd.DataFrame,
    anomalies: pd.DataFrame,
    *,
    settings: PostgresSettings | None = None,
) -> None:
    """Write all measurements and anomalies in one transaction per batch."""
    _require_columns(cleaned_events, MEASUREMENT_COLUMNS, "cleaned_events")
    _require_columns(anomalies, ANOMALY_COLUMNS, "anomalies")
    if cleaned_events.empty and anomalies.empty:
        return

    connection_settings = settings or PostgresSettings()
    with _connect(connection_settings) as connection:
        with connection.cursor() as cursor:
            for row in cleaned_events.to_dict(orient="records"):
                identity = _source_identity(row)
                _upsert_sensor(cursor, row)
                _upsert_measurement(cursor, row, identity)
            for row in anomalies.to_dict(orient="records"):
                _upsert_anomaly(cursor, row)
