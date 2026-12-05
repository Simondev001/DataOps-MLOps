"""Idempotent PostgreSQL writers for real-time and batch Spark DataFrames."""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import partial
from itertools import chain
from typing import Iterator, Mapping

from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery

from src.streaming.config import (
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_MAX_CONNECTIONS,
    POSTGRES_PASSWORD,
    POSTGRES_CONNECT_PORT,
    POSTGRES_USER,
)
from src.streaming.event_anomaly import (
    MeasurementThreshold,
    detect_event_anomalies,
)


MEASUREMENT_FIELDS = (
    "pm2_5",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity",
)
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
    """Connection parameters copied into each Spark partition task."""

    host: str = POSTGRES_HOST
    port: int = POSTGRES_CONNECT_PORT
    database: str = POSTGRES_DB
    user: str = POSTGRES_USER
    password: str = field(default=POSTGRES_PASSWORD, repr=False)


def _connect(settings: PostgresSettings):
    """Open a Psycopg connection lazily so unit tests need no DB driver."""
    import psycopg

    return psycopg.connect(
        host=settings.host,
        port=settings.port,
        dbname=settings.database,
        user=settings.user,
        password=settings.password,
        connect_timeout=10,
    )


def _require_batch_dataframe(dataframe: DataFrame, name: str) -> None:
    if not isinstance(dataframe, DataFrame):
        raise TypeError(f"{name} must be a PySpark DataFrame")
    if dataframe.isStreaming:
        raise ValueError(f"{name} must be a foreachBatch or batch DataFrame")


def _require_columns(
    dataframe: DataFrame,
    required: tuple[str, ...],
    name: str,
) -> None:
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
    if isinstance(partition, bool) or not isinstance(partition, int) or partition < 0:
        raise ValueError("Kafka source partition must be a non-negative integer")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise ValueError("Kafka source offset must be a non-negative integer")
    return topic, partition, offset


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
            row["sensor_id"],
            row["latitude"],
            row["longitude"],
            row["status"],
            row["timestamp"],
        ),
    )


def _upsert_measurement(cursor, row, source_identity: tuple[str, int, int]) -> int:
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
            row["sensor_id"],
            row["timestamp"],
            *source_identity,
            *(row[field] for field in MEASUREMENT_FIELDS),
        ),
    )
    result = cursor.fetchone()
    if result is None:
        raise RuntimeError("PostgreSQL did not return measurement_id after upsert")
    return int(result[0])


def _write_measurement_partition(
    rows: Iterator,
    *,
    settings: PostgresSettings,
) -> None:
    iterator = iter(rows)
    first_row = next(iterator, None)
    if first_row is None:
        return

    with _connect(settings) as connection:
        with connection.cursor() as cursor:
            for row in chain((first_row,), iterator):
                identity = _source_identity(row)
                _upsert_sensor(cursor, row)
                _upsert_measurement(cursor, row, identity)


def _write_anomaly_partition(
    rows: Iterator,
    *,
    settings: PostgresSettings,
) -> None:
    iterator = iter(rows)
    first_row = next(iterator, None)
    if first_row is None:
        return

    with _connect(settings) as connection:
        with connection.cursor() as cursor:
            for row in chain((first_row,), iterator):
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
                anomaly_sensor_id = row["sensor_id"]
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
                        row["sensor_id"],
                        int(measurement[0]),
                        row["rule_code"],
                        row["description"],
                        row["severity"],
                    ),
                )


def write_postgres_batch(
    cleaned_events: DataFrame,
    anomalies: DataFrame,
    *,
    settings: PostgresSettings | None = None,
    max_connections: int = POSTGRES_MAX_CONNECTIONS,
) -> None:
    """Idempotently write one Spark batch to sensors, measurements, anomalies.

    Data is streamed partition by partition to Psycopg; no full DataFrame is
    collected on the driver. Each partition is transactional. If an anomaly
    write fails after measurements committed, retrying the batch is safe due
    to the Kafka identity and anomaly uniqueness constraints.
    """
    _require_batch_dataframe(cleaned_events, "cleaned_events")
    _require_batch_dataframe(anomalies, "anomalies")
    _require_columns(cleaned_events, MEASUREMENT_COLUMNS, "cleaned_events")
    _require_columns(anomalies, ANOMALY_COLUMNS, "anomalies")
    if isinstance(max_connections, bool) or not isinstance(max_connections, int):
        raise TypeError("max_connections must be a positive integer")
    if max_connections < 1:
        raise ValueError("max_connections must be a positive integer")

    connection_settings = settings or PostgresSettings()
    cleaned_events.coalesce(max_connections).foreachPartition(
        partial(_write_measurement_partition, settings=connection_settings)
    )
    anomalies.coalesce(max_connections).foreachPartition(
        partial(_write_anomaly_partition, settings=connection_settings)
    )


def start_postgres_stream(
    cleaned_events: DataFrame,
    rules: Mapping[str, MeasurementThreshold],
    checkpoint_location: str,
    *,
    settings: PostgresSettings | None = None,
    max_connections: int = POSTGRES_MAX_CONNECTIONS,
) -> StreamingQuery:
    """Start the PostgreSQL sink; calculate anomalies inside each microbatch."""
    if not isinstance(cleaned_events, DataFrame):
        raise TypeError("cleaned_events must be a PySpark DataFrame")
    if not cleaned_events.isStreaming:
        raise ValueError("cleaned_events must be a streaming DataFrame")
    if not isinstance(checkpoint_location, str) or not checkpoint_location.strip():
        raise ValueError("checkpoint_location must be a non-empty string")
    if isinstance(max_connections, bool) or not isinstance(max_connections, int):
        raise TypeError("max_connections must be a positive integer")
    if max_connections < 1:
        raise ValueError("max_connections must be a positive integer")

    connection_settings = settings or PostgresSettings()

    def write_microbatch(batch_df: DataFrame, _batch_id: int) -> None:
        batch_anomalies = detect_event_anomalies(batch_df, rules)
        write_postgres_batch(
            batch_df,
            batch_anomalies,
            settings=connection_settings,
            max_connections=max_connections,
        )

    return (
        cleaned_events.writeStream.option("checkpointLocation", checkpoint_location)
        .foreachBatch(write_microbatch)
        .start()
    )
