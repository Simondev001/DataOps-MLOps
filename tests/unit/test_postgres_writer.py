from unittest.mock import MagicMock, patch

import pytest
from pyspark.sql import DataFrame

import src.streaming.postgres_writer as postgres_writer
from src.streaming.postgres_writer import (
    PostgresSettings,
    _write_anomaly_partition,
    _write_measurement_partition,
    start_postgres_stream,
    write_postgres_batch,
)


class FakeCursor:
    def __init__(self, *, fail=False, measurement_sensor_id="CAP_001"):
        self.calls = []
        self.fail = fail
        self.measurement_sensor_id = measurement_sensor_id
        self.last_query = ""

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        return False

    def execute(self, query, params):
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


class FakeConnection:
    def __init__(self, *, fail=False, measurement_sensor_id="CAP_001"):
        self.cursor_instance = FakeCursor(
            fail=fail,
            measurement_sensor_id=measurement_sensor_id,
        )
        self.exit_error = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.exit_error = exc
        return False

    def cursor(self):
        return self.cursor_instance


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


def _anomaly_row():
    return {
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


def _dataframe(columns, rows):
    dataframe = MagicMock(spec=DataFrame)
    dataframe.columns = columns
    dataframe.isStreaming = False
    dataframe.coalesce.return_value = dataframe
    dataframe.foreachPartition.side_effect = lambda writer: writer(iter(rows))
    return dataframe


def test_postgres_settings_repr_does_not_expose_password():
    settings = PostgresSettings(password="unit-test-secret")

    assert "unit-test-secret" not in repr(settings)


def test_measurement_partition_upserts_sensor_and_returns_measurement_id():
    connection = FakeConnection()
    row = _measurement_row()

    with patch.object(postgres_writer, "_connect", return_value=connection):
        _write_measurement_partition(
            iter([row]), settings=PostgresSettings()
        )

    sensor_sql, sensor_params = connection.cursor_instance.calls[0]
    measurement_sql, measurement_params = connection.cursor_instance.calls[1]
    assert "ON CONFLICT (sensor_id) DO UPDATE" in sensor_sql
    assert "EXCLUDED.last_observed_at >= sensors.last_observed_at" in sensor_sql
    assert (
        "ON CONFLICT (source_topic, source_partition, source_offset)"
        in measurement_sql
    )
    assert "RETURNING measurement_id" in measurement_sql
    assert sensor_params[-1] == row["timestamp"]
    assert measurement_params[2:5] == ("raw_data", 2, 41)
    assert measurement_params[-1] is None
    assert connection.exit_error is None


def test_anomaly_partition_looks_up_measurement_and_upserts_anomaly():
    connection = FakeConnection()

    with patch.object(postgres_writer, "_connect", return_value=connection):
        _write_anomaly_partition(iter([_anomaly_row()]), settings=PostgresSettings())

    lookup_sql, lookup_params = connection.cursor_instance.calls[0]
    anomaly_sql, anomaly_params = connection.cursor_instance.calls[1]
    assert "SELECT measurement_id, sensor_id" in lookup_sql
    assert "WHERE source_topic = %s" in lookup_sql
    assert lookup_params == ("raw_data", 2, 41)
    assert "ON CONFLICT (measurement_id, rule_code) DO UPDATE" in anomaly_sql
    assert anomaly_params[1] == 73
    assert anomaly_params[2:] == (
        "pm2_5_above_upper_bound",
        "pm2_5 above configured upper bound 50.0",
        "high",
    )


def test_anomaly_with_different_sensor_id_is_rejected_before_insert():
    connection = FakeConnection(measurement_sensor_id="CAP_002")

    with patch.object(postgres_writer, "_connect", return_value=connection):
        with pytest.raises(ValueError, match="sensor_id does not match"):
            _write_anomaly_partition(
                iter([_anomaly_row()]), settings=PostgresSettings()
            )

    assert len(connection.cursor_instance.calls) == 1
    assert "INSERT INTO anomalies" not in connection.cursor_instance.calls[0][0]
    assert isinstance(connection.exit_error, ValueError)


def test_partition_transaction_propagates_errors_for_rollback():
    connection = FakeConnection(fail=True)

    with patch.object(postgres_writer, "_connect", return_value=connection):
        with pytest.raises(RuntimeError, match="database write failed"):
            _write_measurement_partition(
                iter([_measurement_row()]), settings=PostgresSettings()
            )

    assert isinstance(connection.exit_error, RuntimeError)


def test_anomaly_without_matching_measurement_rolls_back_partition():
    connection = FakeConnection()
    connection.cursor_instance.fetchone = lambda: None

    with patch.object(postgres_writer, "_connect", return_value=connection):
        with pytest.raises(RuntimeError, match="No measurement found"):
            _write_anomaly_partition(
                iter([_anomaly_row()]), settings=PostgresSettings()
            )

    assert isinstance(connection.exit_error, RuntimeError)


def test_source_identity_rejects_invalid_offsets():
    with pytest.raises(ValueError, match="offset"):
        postgres_writer._source_identity(_measurement_row(offset=-1))


def test_empty_partition_does_not_open_a_database_connection():
    with patch.object(postgres_writer, "_connect") as connect:
        _write_measurement_partition(iter([]), settings=PostgresSettings())

    connect.assert_not_called()


def test_write_batch_bounds_connections_and_uses_partition_writers():
    measurements = _dataframe(
        postgres_writer.MEASUREMENT_COLUMNS, [_measurement_row()]
    )
    anomalies = _dataframe(postgres_writer.ANOMALY_COLUMNS, [_anomaly_row()])
    with patch.object(
        postgres_writer, "_write_measurement_partition"
    ) as write_measurements:
        with patch.object(
            postgres_writer, "_write_anomaly_partition"
        ) as write_anomalies:
            write_postgres_batch(
                measurements,
                anomalies,
                settings=PostgresSettings(host="db-test"),
                max_connections=2,
            )

    measurements.coalesce.assert_called_once_with(2)
    anomalies.coalesce.assert_called_once_with(2)
    assert write_measurements.call_count == 1
    assert write_anomalies.call_count == 1
    measurements.collect.assert_not_called()
    anomalies.collect.assert_not_called()


def test_write_batch_rejects_missing_lineage_and_invalid_connection_limit():
    measurements = _dataframe(["sensor_id", "timestamp"], [])
    anomalies = _dataframe(postgres_writer.ANOMALY_COLUMNS, [])

    with pytest.raises(ValueError, match="missing required columns"):
        write_postgres_batch(measurements, anomalies)

    measurements.columns = postgres_writer.MEASUREMENT_COLUMNS
    with pytest.raises(ValueError, match="positive integer"):
        write_postgres_batch(measurements, anomalies, max_connections=0)


def test_start_postgres_stream_uses_foreach_batch_and_returns_query():
    cleaned_events = MagicMock(spec=DataFrame)
    cleaned_events.isStreaming = True
    writer = MagicMock()
    writer.option.return_value = writer
    writer.foreachBatch.return_value = writer
    expected_query = object()
    writer.start.return_value = expected_query
    cleaned_events.writeStream = writer
    rules = {"pm2_5": object()}

    result = start_postgres_stream(
        cleaned_events,
        rules,
        "/checkpoints/postgres",
        max_connections=3,
    )

    writer.option.assert_called_once_with(
        "checkpointLocation", "/checkpoints/postgres"
    )
    callback = writer.foreachBatch.call_args.args[0]
    assert callable(callback)
    batch_df = MagicMock(spec=DataFrame)
    anomalies = MagicMock(spec=DataFrame)
    with patch.object(
        postgres_writer, "detect_event_anomalies", return_value=anomalies
    ) as detect:
        with patch.object(postgres_writer, "write_postgres_batch") as write_batch:
            callback(batch_df, 12)

    detect.assert_called_once_with(batch_df, rules)
    write_batch.assert_called_once_with(
        batch_df,
        anomalies,
        settings=PostgresSettings(),
        max_connections=3,
    )
    writer.start.assert_called_once_with()
    assert result is expected_query


def test_stream_requires_streaming_input_and_checkpoint():
    batch_events = MagicMock(spec=DataFrame)
    batch_events.isStreaming = False
    with pytest.raises(ValueError, match="streaming DataFrame"):
        start_postgres_stream(batch_events, {}, "/checkpoint")

    stream_events = MagicMock(spec=DataFrame)
    stream_events.isStreaming = True
    with pytest.raises(ValueError, match="checkpoint_location"):
        start_postgres_stream(stream_events, {}, " ")
