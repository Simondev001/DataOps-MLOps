"""PostgreSQL integration tests for DATA-05 Pandas batch persistence.

Set DATAOPS_TEST_POSTGRES_HOST and DATAOPS_TEST_POSTGRES_PASSWORD to opt in.
The target database is restricted to ``dataops_test``.
"""

from __future__ import annotations

import os
import uuid

import pytest


if not os.getenv("DATAOPS_TEST_POSTGRES_HOST") or not os.getenv(
    "DATAOPS_TEST_POSTGRES_PASSWORD"
):
    pytest.skip(
        "Set DATAOPS_TEST_POSTGRES_HOST to enable PostgreSQL integration tests",
        allow_module_level=True,
    )

psycopg = pytest.importorskip("psycopg")
pd = pytest.importorskip("pandas")

from src.streaming.postgres_writer import (
    ANOMALY_COLUMNS,
    MEASUREMENT_COLUMNS,
    PostgresSettings,
    write_postgres_batch,
)


def _settings() -> PostgresSettings:
    return PostgresSettings(
        host=os.environ["DATAOPS_TEST_POSTGRES_HOST"],
        port=int(os.getenv("DATAOPS_TEST_POSTGRES_PORT", "5433")),
        database=os.getenv("DATAOPS_TEST_POSTGRES_DB", "dataops_test"),
        user=os.getenv("DATAOPS_TEST_POSTGRES_USER", "dataops"),
        password=os.environ["DATAOPS_TEST_POSTGRES_PASSWORD"],
    )


@pytest.fixture(scope="module")
def postgres_settings():
    settings = _settings()
    if settings.database != "dataops_test":
        pytest.fail(
            "Integration tests are restricted to database 'dataops_test'; "
            "refusing to connect to another database"
        )
    try:
        with psycopg.connect(
            host=settings.host,
            port=settings.port,
            dbname=settings.database,
            user=settings.user,
            password=settings.password,
            connect_timeout=5,
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT current_database(), current_setting('server_version_num')"
                )
                database_name, version_number = cursor.fetchone()
                assert database_name == "dataops_test"
                assert int(version_number) >= 160000
                cursor.execute(
                    """
                    SELECT conname
                    FROM pg_constraint
                    WHERE conrelid = 'air_quality_measurements'::regclass
                      AND conname IN (
                        'ck_measurements_source_identity_complete',
                        'uq_measurements_source_identity'
                      )
                    """
                )
                assert {row[0] for row in cursor.fetchall()} == {
                    "ck_measurements_source_identity_complete",
                    "uq_measurements_source_identity",
                }
    except psycopg.OperationalError as exc:
        if getattr(exc, "sqlstate", None):
            raise
        pytest.skip(f"Test PostgreSQL is unavailable: {exc}")
    return settings


@pytest.fixture
def scenario(postgres_settings):
    values = {
        "settings": postgres_settings,
        "sensor_id": f"DATA0510_{uuid.uuid4().hex}",
        "other_sensor_id": f"DATA0510_{uuid.uuid4().hex}",
        "topic": f"test_{uuid.uuid4().hex}",
        "partition": 0,
        "offset": uuid.uuid4().int % (2**62),
        "timestamp": "2026-01-01T12:00:00Z",
    }
    yield values
    with psycopg.connect(
        host=postgres_settings.host,
        port=postgres_settings.port,
        dbname=postgres_settings.database,
        user=postgres_settings.user,
        password=postgres_settings.password,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM anomalies WHERE measurement_id IN "
                "(SELECT measurement_id FROM air_quality_measurements "
                "WHERE source_topic = %s)",
                (values["topic"],),
            )
            cursor.execute(
                "DELETE FROM air_quality_measurements WHERE source_topic = %s",
                (values["topic"],),
            )
            cursor.execute(
                "DELETE FROM sensors WHERE sensor_id IN (%s, %s)",
                (values["sensor_id"], values["other_sensor_id"]),
            )


def _measurement(scenario, **updates):
    row = {
        "sensor_id": scenario["sensor_id"],
        "timestamp": scenario["timestamp"],
        "latitude": 30.4,
        "longitude": -9.6,
        "pm2_5": 51.0,
        "pm10": 24.5,
        "no2": 18.2,
        "o3": 35.1,
        "temperature": 22.4,
        "humidity": None,
        "status": "active",
        "topic": scenario["topic"],
        "partition": scenario["partition"],
        "offset": scenario["offset"],
    }
    row.update(updates)
    return row


def _anomaly(scenario, **updates):
    row = {
        "sensor_id": scenario["sensor_id"],
        "timestamp": scenario["timestamp"],
        "measurement": "pm2_5",
        "value": 51.0,
        "anomaly_type": "above_upper_bound",
        "severity": "high",
        "rule_code": "pm2_5_above_upper_bound",
        "description": "integration test anomaly",
        "source_topic": scenario["topic"],
        "source_partition": scenario["partition"],
        "source_offset": scenario["offset"],
    }
    row.update(updates)
    return row


def _frames(measurements=(), anomalies=()):
    return (
        pd.DataFrame(list(measurements), columns=MEASUREMENT_COLUMNS),
        pd.DataFrame(list(anomalies), columns=ANOMALY_COLUMNS),
    )


def _query(settings, statement, params):
    with psycopg.connect(
        host=settings.host,
        port=settings.port,
        dbname=settings.database,
        user=settings.user,
        password=settings.password,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(statement, params)
            return cursor.fetchall()


def test_postgres_batch_retry_is_idempotent_and_links_anomalies(scenario):
    settings = scenario["settings"]
    measurements, anomalies = _frames(
        [_measurement(scenario)],
        [_anomaly(scenario)],
    )

    write_postgres_batch(measurements, anomalies, settings=settings)
    write_postgres_batch(measurements, anomalies, settings=settings)

    rows = _query(
        settings,
        """
        SELECT m.measurement_id, m.pm2_5, count(a.anomaly_id)
        FROM air_quality_measurements AS m
        LEFT JOIN anomalies AS a USING (measurement_id)
        WHERE m.source_topic = %s
          AND m.source_partition = %s
          AND m.source_offset = %s
        GROUP BY m.measurement_id
        """,
        (scenario["topic"], scenario["partition"], scenario["offset"]),
    )
    assert len(rows) == 1
    assert rows[0][2] == 1


def test_measurement_batch_rolls_back_all_rows_on_constraint_failure(scenario):
    settings = scenario["settings"]
    measurements, anomalies = _frames(
        [
            _measurement(scenario),
            _measurement(
                scenario,
                sensor_id=scenario["other_sensor_id"],
                offset=scenario["offset"] + 1,
                pm2_5=-1.0,
            ),
        ]
    )

    with pytest.raises(psycopg.errors.CheckViolation):
        write_postgres_batch(measurements, anomalies, settings=settings)

    assert _query(
        settings,
        "SELECT count(*) FROM air_quality_measurements WHERE source_topic = %s",
        (scenario["topic"],),
    )[0][0] == 0
    assert _query(
        settings,
        "SELECT count(*) FROM sensors WHERE sensor_id IN (%s, %s)",
        (scenario["sensor_id"], scenario["other_sensor_id"]),
    )[0][0] == 0


def test_older_measurement_does_not_overwrite_sensor_current_state(scenario):
    settings = scenario["settings"]
    newer, anomalies = _frames(
        [
            _measurement(
                scenario,
                timestamp="2026-02-01T12:00:00Z",
                latitude=31.0,
                longitude=-8.0,
                status="inactive",
            )
        ]
    )
    older, empty_anomalies = _frames(
        [
            _measurement(
                scenario,
                offset=scenario["offset"] + 1,
                timestamp="2026-01-01T12:00:00Z",
                latitude=30.0,
                longitude=-9.0,
                status="active",
            )
        ]
    )
    write_postgres_batch(newer, anomalies, settings=settings)
    write_postgres_batch(older, empty_anomalies, settings=settings)

    rows = _query(
        settings,
        "SELECT latitude, longitude, status FROM sensors WHERE sensor_id = %s",
        (scenario["sensor_id"],),
    )
    assert rows == [(31.0, -8.0, "inactive")]
