from unittest.mock import patch

import pandas as pd
import pytest

import src.streaming.postgres_writer as postgres_writer
from src.streaming.postgres_writer import (
    ANOMALY_COLUMNS,
    MEASUREMENT_COLUMNS,
    PostgresSettings,
    ensure_database_schema,
    _source_identity,
    write_postgres_batch,
)


def _measurement_row(**updates):
    row = {
        "sensor_id": "CAP_001",
        "timestamp": "2026-01-01T12:00:00Z",
        "latitude": 30.4,
        "longitude": -9.6,
        "pm2_5": 51.0,
        "pm10": 24.5,
        "no2": 18.2,
        "o3": 35.1,
        "temperature": 22.4,
        "humidity": None,
        "status": "active",
        "topic": "raw_data",
        "partition": 2,
        "offset": 41,
    }
    row.update(updates)
    return row


def _anomaly_row(**updates):
    row = {
        "sensor_id": "CAP_001",
        "timestamp": "2026-01-01T12:00:00Z",
        "measurement": "pm2_5",
        "value": 51.0,
        "anomaly_type": "above_upper_bound",
        "severity": "high",
        "rule_code": "pm2_5_above_upper_bound",
        "description": "pm2_5 above configured upper bound 50.0",
        "source_topic": "raw_data",
        "source_partition": 2,
        "source_offset": 41,
    }
    row.update(updates)
    return row


class _Cursor:
    def __init__(self, *, fail=False, measurement_sensor_id="CAP_001"):
        self.calls = []
        self.fail = fail
        self.measurement_sensor_id = measurement_sensor_id
        self.last_query = ""

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        return False

    def execute(self, query, params=None):
        self.calls.append((query, params))
        self.last_query = query
        if self.fail:
            raise RuntimeError("database write failed")

    def fetchone(self):
        if "SELECT measurement_id" in self.last_query:
            return (73, self.measurement_sensor_id)
        if "RETURNING measurement_id" in self.last_query:
            return (73,)
        return None


class _Connection:
    def __init__(self, **kwargs):
        self.cursor_instance = _Cursor(**kwargs)
        self.exit_error = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.exit_error = exc
        return False

    def cursor(self):
        return self.cursor_instance


def _frames(measurement_rows=(), anomaly_rows=()):
    return (
        pd.DataFrame(list(measurement_rows), columns=MEASUREMENT_COLUMNS),
        pd.DataFrame(list(anomaly_rows), columns=ANOMALY_COLUMNS),
    )


def test_postgres_settings_repr_does_not_expose_password():
    settings = PostgresSettings(password="unit-test-secret")

    assert "unit-test-secret" not in repr(settings)


def test_ensure_database_schema_adds_missing_sensor_columns_idempotently():
    connection = _Connection()

    with patch.object(postgres_writer, "_connect", return_value=connection) as connect:
        ensure_database_schema(PostgresSettings(host="db-test"))

    connect.assert_called_once_with(PostgresSettings(host="db-test"))
    query = connection.cursor_instance.calls[0][0]
    assert "ADD COLUMN IF NOT EXISTS latitude" in query
    assert "ADD COLUMN IF NOT EXISTS longitude" in query
    assert "ADD COLUMN IF NOT EXISTS last_observed_at" in query
    legacy_column_migration = connection.cursor_instance.calls[1][0]
    assert "column_name = 'location'" in legacy_column_migration
    assert "ALTER COLUMN location DROP NOT NULL" in legacy_column_migration
    measurement_migration = connection.cursor_instance.calls[2][0]
    assert "ADD COLUMN IF NOT EXISTS source_topic" in measurement_migration
    assert "ADD COLUMN IF NOT EXISTS source_offset" in measurement_migration
    assert "ADD COLUMN IF NOT EXISTS pm2_5" in measurement_migration
    assert "ADD COLUMN IF NOT EXISTS humidity" in measurement_migration
    measurement_location_migration = connection.cursor_instance.calls[3][0]
    assert "table_name = 'air_quality_measurements'" in measurement_location_migration
    assert "ALTER TABLE air_quality_measurements ALTER COLUMN location DROP NOT NULL" in (
        measurement_location_migration
    )
    assert "uq_measurements_source_identity" in connection.cursor_instance.calls[4][0]
    assert connection.exit_error is None


def test_write_batch_upserts_measurement_and_links_anomaly_in_one_transaction():
    connection = _Connection()
    measurements, anomalies = _frames(
        [_measurement_row()],
        [_anomaly_row()],
    )

    with patch.object(postgres_writer, "_connect", return_value=connection) as connect:
        write_postgres_batch(
            measurements,
            anomalies,
            settings=PostgresSettings(host="db-test"),
        )

    connect.assert_called_once_with(PostgresSettings(host="db-test"))
    calls = connection.cursor_instance.calls
    assert len(calls) == 4
    assert "ON CONFLICT (sensor_id) DO UPDATE" in calls[0][0]
    assert "EXCLUDED.last_observed_at >= sensors.last_observed_at" in calls[0][0]
    assert "ON CONFLICT (source_topic, source_partition, source_offset)" in calls[1][0]
    assert calls[1][1][2:5] == ("raw_data", 2, 41)
    assert calls[1][1][-1] is None
    assert "SELECT measurement_id, sensor_id" in calls[2][0]
    assert calls[2][1] == ("raw_data", 2, 41)
    assert "ON CONFLICT (measurement_id, rule_code) DO UPDATE" in calls[3][0]
    assert calls[3][1][1:] == (
        73,
        "pm2_5_above_upper_bound",
        "pm2_5 above configured upper bound 50.0",
        "high",
    )
    assert connection.exit_error is None


def test_write_batch_propagates_database_failure_for_transaction_rollback():
    connection = _Connection(fail=True)
    measurements, anomalies = _frames([_measurement_row()])

    with patch.object(postgres_writer, "_connect", return_value=connection):
        with pytest.raises(RuntimeError, match="database write failed"):
            write_postgres_batch(measurements, anomalies)

    assert isinstance(connection.exit_error, RuntimeError)


def test_write_batch_rejects_missing_measurement_and_anomaly_lineage():
    measurements, anomalies = _frames()
    with pytest.raises(ValueError, match="missing required columns"):
        write_postgres_batch(pd.DataFrame([{"sensor_id": "CAP_001"}]), anomalies)

    valid_measurements, _ = _frames([_measurement_row()])
    with pytest.raises(ValueError, match="missing required columns"):
        write_postgres_batch(valid_measurements, pd.DataFrame([{"sensor_id": "CAP_001"}]))


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("topic", "", "topic"),
        ("partition", -1, "partition"),
        ("offset", -1, "offset"),
        ("partition", True, "partition"),
    ],
)
def test_source_identity_rejects_invalid_values(field, value, message):
    with pytest.raises(ValueError, match=message):
        _source_identity(_measurement_row(**{field: value}))


def test_anomaly_with_missing_measurement_or_mismatched_sensor_rolls_back():
    connection = _Connection(measurement_sensor_id="CAP_002")
    measurements, anomalies = _frames(
        [_measurement_row()],
        [_anomaly_row()],
    )
    with patch.object(postgres_writer, "_connect", return_value=connection):
        with pytest.raises(ValueError, match="sensor_id does not match"):
            write_postgres_batch(measurements, anomalies)
    assert isinstance(connection.exit_error, ValueError)

    connection = _Connection()
    connection.cursor_instance.fetchone = lambda: None
    with patch.object(postgres_writer, "_connect", return_value=connection):
        with pytest.raises(RuntimeError, match="No measurement found"):
            write_postgres_batch(
                *_frames(anomaly_rows=[_anomaly_row()])
            )
    assert isinstance(connection.exit_error, RuntimeError)


def test_empty_batch_does_not_open_database_connection():
    measurements, anomalies = _frames()
    with patch.object(postgres_writer, "_connect") as connect:
        write_postgres_batch(measurements, anomalies)
    connect.assert_not_called()
