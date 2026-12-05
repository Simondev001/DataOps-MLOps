"""PostgreSQL tests for the dedicated dataops_test database on port 5433.

Set DATAOPS_TEST_POSTGRES_HOST and DATAOPS_TEST_POSTGRES_PASSWORD to opt in.
The database must already have sql/init.sql and the DATA-05-10 migration applied.
"""

import os
import sys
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
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src.streaming.postgres_writer import PostgresSettings, write_postgres_batch
from src.streaming.postgres_writer import (
    _write_anomaly_partition,
    _write_measurement_partition,
)


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .appName("postgres-writer-integration-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def _settings():
    return PostgresSettings(
        host=os.getenv("DATAOPS_TEST_POSTGRES_HOST", "localhost"),
        port=int(os.getenv("DATAOPS_TEST_POSTGRES_PORT", "5433")),
        database=os.getenv("DATAOPS_TEST_POSTGRES_DB", "dataops_test"),
        user=os.getenv("DATAOPS_TEST_POSTGRES_USER", "dataops"),
        password=os.environ["DATAOPS_TEST_POSTGRES_PASSWORD"],
    )


@pytest.fixture(scope="session")
def postgres_settings():
    settings = _settings()
    if settings.database != "dataops_test":
        pytest.fail(
            "Integration tests are restricted to database 'dataops_test'; "
            "refusing to connect to another database"
        )
    return settings


@pytest.fixture(scope="session")
def postgres(postgres_settings):
    with psycopg.connect(
        host=postgres_settings.host,
        port=postgres_settings.port,
        dbname=postgres_settings.database,
        user=postgres_settings.user,
        password=postgres_settings.password,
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
            cursor.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = 'sensors'
                  AND column_name = 'last_observed_at'
                """
            )
            assert cursor.fetchone() == ("last_observed_at",)
    return postgres_settings


@pytest.fixture
def scenario(postgres):
    source_topic = f"test_{uuid.uuid4().hex}"
    values = {
        "settings": postgres,
        "sensor_id": f"DATA0510_{uuid.uuid4().hex}",
        "other_sensor_id": f"DATA0510_{uuid.uuid4().hex}",
        "topic": source_topic,
        "partition": 0,
        "offset": uuid.uuid4().int % (2**62),
        "timestamp": "2026-01-01T12:00:00Z",
    }
    yield values
    with psycopg.connect(
        host=postgres.host,
        port=postgres.port,
        dbname=postgres.database,
        user=postgres.user,
        password=postgres.password,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM anomalies WHERE measurement_id IN "
                "(SELECT measurement_id FROM air_quality_measurements "
                "WHERE source_topic = %s)",
                (source_topic,),
            )
            cursor.execute(
                "DELETE FROM air_quality_measurements "
                "WHERE source_topic = %s OR sensor_id IN (%s, %s)",
                (source_topic, values["sensor_id"], values["other_sensor_id"]),
            )
            cursor.execute(
                "DELETE FROM sensors WHERE sensor_id IN (%s, %s)",
                (values["sensor_id"], values["other_sensor_id"]),
            )


def _measurement_row(scenario, *, offset=None, sensor_id=None, timestamp=None, **updates):
    row = {
        "sensor_id": sensor_id or scenario["sensor_id"],
        "timestamp": timestamp or scenario["timestamp"],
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
        "offset": scenario["offset"] if offset is None else offset,
    }
    row.update(updates)
    return row


def _anomaly_row(scenario, *, sensor_id=None, offset=None):
    return {
        "sensor_id": sensor_id or scenario["sensor_id"],
        "timestamp": scenario["timestamp"],
        "measurement": "pm2_5",
        "value": 51.0,
        "anomaly_type": "above_upper_bound",
        "severity": "high",
        "rule_code": "pm2_5_above_upper_bound",
        "description": "integration test anomaly",
        "source_topic": scenario["topic"],
        "source_partition": scenario["partition"],
        "source_offset": scenario["offset"] if offset is None else offset,
    }


def _read_rows(settings, query, params):
    with psycopg.connect(
        host=settings.host,
        port=settings.port,
        dbname=settings.database,
        user=settings.user,
        password=settings.password,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(query, params)
            return cursor.fetchall()


def test_postgres_batch_retry_is_idempotent_and_links_anomalies(
    spark,
    scenario,
):
    settings = scenario["settings"]
    measurement_row = _measurement_row(scenario)
    anomaly_row = _anomaly_row(scenario)
    timestamp = scenario["timestamp"]

    measurement_schema = StructType(
        [
            StructField("sensor_id", StringType(), False),
            StructField("timestamp", StringType(), False),
            StructField("latitude", DoubleType(), False),
            StructField("longitude", DoubleType(), False),
            *[
                StructField(name, DoubleType(), True)
                for name in ("pm2_5", "pm10", "no2", "o3", "temperature", "humidity")
            ],
            StructField("status", StringType(), False),
            StructField("topic", StringType(), False),
            StructField("partition", IntegerType(), False),
            StructField("offset", LongType(), False),
        ]
    )
    measurement = spark.createDataFrame(
        [
            (
                measurement_row["sensor_id"],
                timestamp,
                measurement_row["latitude"],
                measurement_row["longitude"],
                measurement_row["pm2_5"],
                measurement_row["pm10"],
                measurement_row["no2"],
                measurement_row["o3"],
                measurement_row["temperature"],
                measurement_row["humidity"],
                measurement_row["status"],
                measurement_row["topic"],
                measurement_row["partition"],
                measurement_row["offset"],
            )
        ],
        measurement_schema,
    )
    anomaly_schema = StructType(
        [
            StructField("sensor_id", StringType(), False),
            StructField("timestamp", StringType(), False),
            StructField("measurement", StringType(), False),
            StructField("value", DoubleType(), False),
            StructField("anomaly_type", StringType(), False),
            StructField("severity", StringType(), False),
            StructField("rule_code", StringType(), False),
            StructField("description", StringType(), False),
            StructField("source_topic", StringType(), False),
            StructField("source_partition", IntegerType(), False),
            StructField("source_offset", LongType(), False),
        ]
    )
    anomaly = spark.createDataFrame(
        [
            (
                anomaly_row["sensor_id"],
                timestamp,
                anomaly_row["measurement"],
                anomaly_row["value"],
                anomaly_row["anomaly_type"],
                anomaly_row["severity"],
                anomaly_row["rule_code"],
                anomaly_row["description"],
                anomaly_row["source_topic"],
                anomaly_row["source_partition"],
                anomaly_row["source_offset"],
            )
        ],
        anomaly_schema,
    )
    write_postgres_batch(measurement, anomaly, settings=settings)
    write_postgres_batch(measurement, anomaly, settings=settings)

    rows = _read_rows(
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


def test_measurement_upsert_updates_values_and_stays_unique(scenario):
    settings = scenario["settings"]
    _write_measurement_partition(
        iter([_measurement_row(scenario)]), settings=settings
    )
    _write_measurement_partition(
        iter([_measurement_row(scenario, pm2_5=17.5)]), settings=settings
    )

    rows = _read_rows(
        settings,
        """
        SELECT measurement_id, pm2_5
        FROM air_quality_measurements
        WHERE source_topic = %s AND source_partition = %s AND source_offset = %s
        """,
        (scenario["topic"], scenario["partition"], scenario["offset"]),
    )
    assert len(rows) == 1
    assert rows[0][1] == 17.5


@pytest.mark.parametrize(
    ("topic", "partition", "offset", "message"),
    [
        ("", 0, 1, "topic"),
        ("raw_data", -1, 1, "partition"),
        ("raw_data", 0, -1, "offset"),
    ],
)
def test_invalid_kafka_identity_is_rejected_without_writing(
    scenario, topic, partition, offset, message
):
    row = _measurement_row(
        scenario,
        topic=topic,
        partition=partition,
        offset=offset,
    )
    with pytest.raises(ValueError, match=message):
        _write_measurement_partition(iter([row]), settings=scenario["settings"])

    assert _read_rows(
        scenario["settings"],
        "SELECT count(*) FROM sensors WHERE sensor_id = %s",
        (scenario["sensor_id"],),
    )[0][0] == 0


def test_anomaly_without_matching_measurement_is_rejected(scenario):
    with pytest.raises(RuntimeError, match="No measurement found"):
        _write_anomaly_partition(
            iter([_anomaly_row(scenario)]), settings=scenario["settings"]
        )

    assert _read_rows(
        scenario["settings"],
        "SELECT count(*) FROM anomalies WHERE sensor_id = %s",
        (scenario["sensor_id"],),
    )[0][0] == 0


def test_anomaly_with_mismatched_sensor_is_rejected(scenario):
    settings = scenario["settings"]
    _write_measurement_partition(
        iter([_measurement_row(scenario)]), settings=settings
    )
    _write_measurement_partition(
        iter(
            [
                _measurement_row(
                    scenario,
                    offset=scenario["offset"] + 1,
                    sensor_id=scenario["other_sensor_id"],
                )
            ]
        ),
        settings=settings,
    )

    with pytest.raises(ValueError, match="sensor_id does not match"):
        _write_anomaly_partition(
            iter(
                [
                    _anomaly_row(
                        scenario,
                        sensor_id=scenario["other_sensor_id"],
                    )
                ]
            ),
            settings=settings,
        )

    assert _read_rows(
        settings,
        """
        SELECT count(*)
        FROM anomalies AS a
        JOIN air_quality_measurements AS m USING (measurement_id)
        WHERE m.source_topic = %s
        """,
        (scenario["topic"],),
    )[0][0] == 0


def test_measurement_partition_rolls_back_when_a_later_row_violates_sql(scenario):
    settings = scenario["settings"]
    good_row = _measurement_row(scenario)
    bad_row = _measurement_row(
        scenario,
        offset=scenario["offset"] + 1,
        pm2_5=-1.0,
    )

    with pytest.raises(psycopg.errors.CheckViolation):
        _write_measurement_partition(iter([good_row, bad_row]), settings=settings)

    assert _read_rows(
        settings,
        "SELECT count(*) FROM air_quality_measurements WHERE source_topic = %s",
        (scenario["topic"],),
    )[0][0] == 0
    assert _read_rows(
        settings,
        "SELECT count(*) FROM sensors WHERE sensor_id = %s",
        (scenario["sensor_id"],),
    )[0][0] == 0


def test_older_event_does_not_overwrite_sensor_state(scenario):
    settings = scenario["settings"]
    _write_measurement_partition(
        iter(
            [
                _measurement_row(
                    scenario,
                    timestamp="2026-02-01T12:00:00Z",
                    latitude=31.0,
                    longitude=-8.0,
                    status="inactive",
                )
            ]
        ),
        settings=settings,
    )
    _write_measurement_partition(
        iter(
            [
                _measurement_row(
                    scenario,
                    offset=scenario["offset"] + 1,
                    timestamp="2026-01-01T12:00:00Z",
                    latitude=30.0,
                    longitude=-9.0,
                    status="active",
                )
            ]
        ),
        settings=settings,
    )

    rows = _read_rows(
        settings,
        "SELECT latitude, longitude, status, last_observed_at "
        "FROM sensors WHERE sensor_id = %s",
        (scenario["sensor_id"],),
    )
    assert rows[0][:3] == (31.0, -8.0, "inactive")
    assert rows[0][3].isoformat().startswith("2026-02-01T12:00:00")


def test_source_identity_constraint_allows_legacy_null_and_rejects_partial(scenario):
    settings = scenario["settings"]
    _write_measurement_partition(
        iter([_measurement_row(scenario)]), settings=settings
    )
    with psycopg.connect(
        host=settings.host,
        port=settings.port,
        dbname=settings.database,
        user=settings.user,
        password=settings.password,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO air_quality_measurements (
                    sensor_id, measured_at, source_topic, source_partition,
                    source_offset
                ) VALUES (%s, %s::timestamptz, NULL, NULL, NULL)
                RETURNING measurement_id
                """,
                (scenario["sensor_id"], scenario["timestamp"]),
            )
            assert cursor.fetchone()[0] is not None

    with pytest.raises(psycopg.errors.CheckViolation):
        with psycopg.connect(
            host=settings.host,
            port=settings.port,
            dbname=settings.database,
            user=settings.user,
            password=settings.password,
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO air_quality_measurements (
                        sensor_id, measured_at, source_topic, source_partition,
                        source_offset
                    ) VALUES (%s, %s::timestamptz, %s, NULL, %s)
                    """,
                    (
                        scenario["sensor_id"],
                        scenario["timestamp"],
                        scenario["topic"],
                        scenario["offset"] + 1,
                    ),
                )
