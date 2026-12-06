"""Opt-in Kafka -> Spark -> Kafka/PostgreSQL single-query integration test.

The test writes only to a dedicated ``dataops_test`` database and topics with
the ``dataops_test_`` prefix. It never deletes Kafka topics.
"""

from __future__ import annotations

import ipaddress
import json
import os
import sys
from pathlib import Path
import time
import uuid
from datetime import datetime, timezone

import pytest


if os.getenv("DATAOPS_E2E_ENABLE") != "1":
    pytest.skip(
        "Set DATAOPS_E2E_ENABLE=1 to run the full Kafka E2E test",
        allow_module_level=True,
    )

_REQUIRED_E2E_ENV = (
    "DATAOPS_E2E_KAFKA_BOOTSTRAP_SERVERS",
    "DATAOPS_E2E_RAW_TOPIC",
    "DATAOPS_E2E_PROCESSED_TOPIC",
    "DATAOPS_E2E_ANOMALIES_TOPIC",
    "DATAOPS_E2E_POSTGRES_HOST",
    "DATAOPS_E2E_POSTGRES_PORT",
    "DATAOPS_E2E_POSTGRES_DB",
    "DATAOPS_E2E_POSTGRES_USER",
    "DATAOPS_E2E_POSTGRES_PASSWORD",
)
_MISSING_E2E_ENV = [name for name in _REQUIRED_E2E_ENV if not os.getenv(name)]
if _MISSING_E2E_ENV:
    pytest.skip(
        "E2E services are not configured; missing " + ", ".join(_MISSING_E2E_ENV),
        allow_module_level=True,
    )

if os.environ["DATAOPS_E2E_POSTGRES_DB"] != "dataops_test":
    pytest.fail(
        "E2E tests are restricted to the dataops_test database",
    )

_E2E_TOPICS = (
    os.environ["DATAOPS_E2E_RAW_TOPIC"],
    os.environ["DATAOPS_E2E_PROCESSED_TOPIC"],
    os.environ["DATAOPS_E2E_ANOMALIES_TOPIC"],
)
if len(set(_E2E_TOPICS)) != 3 or any(
    not topic.startswith("dataops_test_") for topic in _E2E_TOPICS
):
    pytest.fail(
        "E2E topics must be distinct and each start with 'dataops_test_'",
    )


def _is_local_host(host: str) -> bool:
    normalized = host.strip().strip("[]").lower()
    if normalized == "localhost":
        return True
    try:
        return ipaddress.ip_address(normalized).is_loopback
    except ValueError:
        return False


def _kafka_hosts(bootstrap_servers: str) -> list[str]:
    hosts = []
    for endpoint in bootstrap_servers.split(","):
        endpoint = endpoint.strip()
        if endpoint.startswith("[") and "]" in endpoint:
            host = endpoint[1 : endpoint.index("]")]
        elif ":" in endpoint:
            host = endpoint.rsplit(":", 1)[0]
        else:
            host = endpoint
        hosts.append(host)
    return hosts


_REMOTE_ENDPOINTS = [
    host
    for host in [
        *_kafka_hosts(os.environ["DATAOPS_E2E_KAFKA_BOOTSTRAP_SERVERS"]),
        os.environ["DATAOPS_E2E_POSTGRES_HOST"],
    ]
    if not _is_local_host(host)
]
if _REMOTE_ENDPOINTS and os.getenv("DATAOPS_E2E_ALLOW_REMOTE_ENDPOINTS") != "1":
    pytest.fail(
        "Remote E2E endpoints require DATAOPS_E2E_ALLOW_REMOTE_ENDPOINTS=1: "
        + ", ".join(_REMOTE_ENDPOINTS),
        allow_module_level=True,
    )

psycopg = pytest.importorskip("psycopg")
kafka = pytest.importorskip("kafka")
from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient
from kafka.errors import KafkaError
from pyspark.sql import SparkSession

from src.streaming import anomaly_publisher, event_publisher, spark_streaming
from src.streaming.event_anomaly import MeasurementThreshold
from src.streaming.kafka_producer import ensure_topics
from src.streaming.pipeline import PipelineCheckpoint, start_pipeline
from src.streaming.postgres_writer import PostgresSettings
from src.streaming.config import SPARK_IVY_CACHE_DIR


@pytest.fixture(scope="module")
def e2e_services():
    bootstrap = os.environ["DATAOPS_E2E_KAFKA_BOOTSTRAP_SERVERS"]
    postgres_settings = PostgresSettings(
        host=os.environ["DATAOPS_E2E_POSTGRES_HOST"],
        port=int(os.environ["DATAOPS_E2E_POSTGRES_PORT"]),
        database=os.environ["DATAOPS_E2E_POSTGRES_DB"],
        user=os.environ["DATAOPS_E2E_POSTGRES_USER"],
        password=os.environ["DATAOPS_E2E_POSTGRES_PASSWORD"],
    )

    try:
        with psycopg.connect(
            host=postgres_settings.host,
            port=postgres_settings.port,
            dbname=postgres_settings.database,
            user=postgres_settings.user,
            password=postgres_settings.password,
            connect_timeout=5,
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT current_database()")
                assert cursor.fetchone()[0] == "dataops_test"
                cursor.execute(
                    "SELECT to_regclass('sensors'), "
                    "to_regclass('air_quality_measurements'), "
                    "to_regclass('anomalies')"
                )
                assert cursor.fetchone() == (
                    "sensors",
                    "air_quality_measurements",
                    "anomalies",
                )
    except psycopg.OperationalError as exc:
        if getattr(exc, "sqlstate", None):
            raise
        pytest.skip(f"Test PostgreSQL is unavailable: {exc}")

    admin = None
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=bootstrap,
            request_timeout_ms=5000,
        )
        admin.list_topics()
    except KafkaError as exc:
        pytest.skip(f"Test Kafka broker is unavailable: {exc}")
    finally:
        if admin is not None:
            admin.close()

    ensure_topics(bootstrap, _E2E_TOPICS)
    return bootstrap, postgres_settings


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    ivy_dir = Path(SPARK_IVY_CACHE_DIR)
    (ivy_dir / "cache").mkdir(parents=True, exist_ok=True)
    (ivy_dir / "jars").mkdir(parents=True, exist_ok=True)
    session = (
        SparkSession.builder.master("local[2]")
        .appName("air-quality-dataops-e2e")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.jars.ivy", SPARK_IVY_CACHE_DIR)
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10",
        )
        .getOrCreate()
    )
    yield session
    session.stop()


def _event(sensor_id: str, pm2_5: float, *, humidity: float | None) -> dict:
    return {
        "sensor_id": sensor_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "location": {"lat": 30.4, "lon": -9.6},
        "measurements": {
            "pm2_5": pm2_5,
            "pm10": 20.0,
            "no2": 10.0,
            "o3": 15.0,
            "temperature": 22.0,
            "humidity": humidity,
        },
        "status": "active",
    }


def _consume_until(consumer, wanted_sensor_ids: set[str], timeout_seconds: int):
    messages = {}
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline and wanted_sensor_ids - messages.keys():
        for records in consumer.poll(timeout_ms=500).values():
            for record in records:
                try:
                    decoded = json.loads(record.value.decode("utf-8"))
                except (AttributeError, UnicodeDecodeError, json.JSONDecodeError):
                    continue
                sensor_id = decoded.get("sensor_id")
                if sensor_id in wanted_sensor_ids:
                    messages.setdefault(sensor_id, []).append(decoded)
    return messages


def _prepare_consumer(consumer):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline and not consumer.assignment():
        consumer.poll(timeout_ms=250)
    assert consumer.assignment(), "Kafka consumer did not receive a partition assignment"
    consumer.seek_to_end()
    consumer.poll(timeout_ms=0)


def _consume_for(consumer, duration_seconds: int):
    messages = {}
    deadline = time.monotonic() + duration_seconds
    while time.monotonic() < deadline:
        for records in consumer.poll(timeout_ms=250).values():
            for record in records:
                try:
                    decoded = json.loads(record.value.decode("utf-8"))
                except (AttributeError, UnicodeDecodeError, json.JSONDecodeError):
                    continue
                sensor_id = decoded.get("sensor_id")
                if sensor_id:
                    messages.setdefault(sensor_id, []).append(decoded)
    return messages


def _wait_for_measurements(settings, sensor_ids: list[str], expected_count: int):
    deadline = time.monotonic() + 90
    rows = []
    while time.monotonic() < deadline:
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
                    "SELECT sensor_id, source_topic, source_partition, source_offset, "
                    "humidity FROM air_quality_measurements "
                    "WHERE sensor_id = ANY(%s)",
                    (sensor_ids,),
                )
                rows = cursor.fetchall()
        if len(rows) >= expected_count:
            return rows
        time.sleep(0.5)
    raise AssertionError(
        f"Expected {expected_count} PostgreSQL measurements; found {len(rows)}"
    )


def _cleanup_test_rows(settings, sensor_ids: list[str]) -> None:
    with psycopg.connect(
        host=settings.host,
        port=settings.port,
        dbname="dataops_test",
        user=settings.user,
        password=settings.password,
        connect_timeout=5,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "DELETE FROM anomalies WHERE sensor_id = ANY(%s)",
                (sensor_ids,),
            )
            cursor.execute(
                "DELETE FROM air_quality_measurements WHERE sensor_id = ANY(%s)",
                (sensor_ids,),
            )
            cursor.execute(
                "DELETE FROM sensors WHERE sensor_id = ANY(%s)",
                (sensor_ids,),
            )


def test_raw_event_flows_through_kafka_spark_and_postgres(
    e2e_services,
    spark,
    tmp_path,
    monkeypatch,
):
    bootstrap, postgres_settings = e2e_services
    raw_topic, processed_topic, anomalies_topic = _E2E_TOPICS
    monkeypatch.setattr(spark_streaming, "KAFKA_BOOTSTRAP_SERVERS", bootstrap)
    monkeypatch.setattr(spark_streaming, "TOPIC_RAW", raw_topic)
    monkeypatch.setattr(event_publisher, "KAFKA_BOOTSTRAP_SERVERS", bootstrap)
    monkeypatch.setattr(event_publisher, "TOPIC_PROCESSED", processed_topic)
    monkeypatch.setattr(event_publisher, "TOPIC_RAW", raw_topic)
    monkeypatch.setattr(event_publisher, "TOPIC_ANOMALIES", anomalies_topic)
    monkeypatch.setattr(anomaly_publisher, "KAFKA_BOOTSTRAP_SERVERS", bootstrap)
    monkeypatch.setattr(anomaly_publisher, "TOPIC_ANOMALIES", anomalies_topic)

    run_id = uuid.uuid4().hex
    normal_sensor = f"DATA0511_{run_id}_normal"
    anomaly_sensor = f"DATA0511_{run_id}_anomaly"
    invalid_sensor = f"DATA0511_{run_id}_invalid"
    restart_sensor = f"DATA0511_{run_id}_restart"
    test_sensor_ids = [normal_sensor, anomaly_sensor, invalid_sensor, restart_sensor]
    checkpoint = PipelineCheckpoint(str(tmp_path / "checkpoint"))
    metric_batches = []
    rules = {
        "pm2_5": MeasurementThreshold(upper_bound=50.0, upper_severity="high")
    }

    producer = processed_consumer = anomalies_consumer = run = None
    cleanup_errors = []
    try:
        producer = KafkaProducer(bootstrap_servers=bootstrap)
        processed_consumer = KafkaConsumer(
            bootstrap_servers=bootstrap,
            group_id=f"dataops-e2e-processed-{run_id}",
            enable_auto_commit=False,
            auto_offset_reset="latest",
            consumer_timeout_ms=500,
        )
        anomalies_consumer = KafkaConsumer(
            bootstrap_servers=bootstrap,
            group_id=f"dataops-e2e-anomalies-{uuid.uuid4().hex}",
            enable_auto_commit=False,
            auto_offset_reset="latest",
            consumer_timeout_ms=500,
        )
        processed_consumer.subscribe([processed_topic])
        anomalies_consumer.subscribe([anomalies_topic])
        _prepare_consumer(processed_consumer)
        _prepare_consumer(anomalies_consumer)

        run = start_pipeline(
            spark=spark,
            rules=rules,
            checkpoint=checkpoint,
            postgres_settings=postgres_settings,
            metrics_callback=lambda metrics, batch_id: metric_batches.append(
                (metrics, batch_id)
            ),
        )
        assert run.query.isActive
        time.sleep(2)

        sent_offsets = {}
        sent_offsets[normal_sensor] = producer.send(
            raw_topic,
            key=normal_sensor.encode("utf-8"),
            value=json.dumps(_event(normal_sensor, 12.0, humidity=None)).encode(
                "utf-8"
            ),
        ).get(timeout=15)
        sent_offsets[anomaly_sensor] = producer.send(
            raw_topic,
            key=anomaly_sensor.encode("utf-8"),
            value=json.dumps(_event(anomaly_sensor, 75.0, humidity=61.0)).encode(
                "utf-8"
            ),
        ).get(timeout=15)
        producer.send(
            raw_topic,
            key=invalid_sensor.encode("utf-8"),
            value=json.dumps(
                {**_event(invalid_sensor, 8.0, humidity=50.0), "status": "inactive"}
            ).encode("utf-8"),
        ).get(timeout=15)

        processed_messages = _consume_until(
            processed_consumer, {normal_sensor, anomaly_sensor}, timeout_seconds=90
        )
        anomaly_messages = _consume_until(
            anomalies_consumer, {anomaly_sensor}, timeout_seconds=90
        )
        processed_messages.update(_consume_for(processed_consumer, 2))
        assert set(processed_messages) == {normal_sensor, anomaly_sensor}
        assert processed_messages[normal_sensor][0]["humidity"] is None
        assert set(processed_messages[normal_sensor][0]) == {
            "sensor_id",
            "timestamp",
            "latitude",
            "longitude",
            "pm2_5",
            "pm10",
            "no2",
            "o3",
            "temperature",
            "humidity",
            "status",
        }
        assert anomaly_messages[anomaly_sensor][0]["rule_code"] == (
            "pm2_5_above_upper_bound"
        )

        rows = _wait_for_measurements(
            postgres_settings, test_sensor_ids, expected_count=2
        )
        assert {row[0] for row in rows} == {normal_sensor, anomaly_sensor}
        assert next(row for row in rows if row[0] == normal_sensor)[4] is None
        rows_by_sensor = {row[0]: row for row in rows}
        for sensor_id, metadata in sent_offsets.items():
            assert rows_by_sensor[sensor_id][1:4] == (
                raw_topic,
                metadata.partition,
                metadata.offset,
            )

        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and sum(
            item[0].valid_event_count + item[0].invalid_event_count
            for item in metric_batches
        ) < 3:
            time.sleep(0.2)
        assert sum(item[0].valid_event_count for item in metric_batches) == 2
        assert sum(item[0].invalid_event_count for item in metric_batches) == 1
        assert sum(
            count
            for item in metric_batches
            for reason, count in item[0].invalid_events_by_reason.items()
            if reason and reason.startswith("Seuls les capteurs actifs")
        ) == 1

        with psycopg.connect(
            host=postgres_settings.host,
            port=postgres_settings.port,
            dbname="dataops_test",
            user=postgres_settings.user,
            password=postgres_settings.password,
            connect_timeout=5,
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SELECT a.sensor_id, a.measurement_id, m.sensor_id, "
                    "count(*) OVER () "
                    "FROM anomalies AS a JOIN air_quality_measurements AS m "
                    "USING (measurement_id) WHERE a.sensor_id = %s",
                    (anomaly_sensor,),
                )
                anomaly_row = cursor.fetchone()
        assert anomaly_row is not None
        assert anomaly_row[0] == anomaly_row[2] == anomaly_sensor
        assert anomaly_row[3] == 1

        run.stop()
        run = start_pipeline(
            spark=spark,
            rules=rules,
            checkpoint=checkpoint,
            postgres_settings=postgres_settings,
            metrics_callback=lambda metrics, batch_id: metric_batches.append(
                (metrics, batch_id)
            ),
        )
        assert run.query.isActive
        time.sleep(2)
        producer.send(
            raw_topic,
            key=restart_sensor.encode("utf-8"),
            value=json.dumps(_event(restart_sensor, 8.0, humidity=50.0)).encode(
                "utf-8"
            ),
        ).get(timeout=15)

        restart_messages = _consume_until(
            processed_consumer, {restart_sensor}, timeout_seconds=90
        )
        assert restart_sensor in restart_messages
        restarted_rows = _wait_for_measurements(
            postgres_settings, test_sensor_ids, expected_count=3
        )
        assert {row[0] for row in restarted_rows} == {
            normal_sensor,
            anomaly_sensor,
            restart_sensor,
        }
        identities = {(row[1], row[2], row[3]) for row in restarted_rows}
        assert len(identities) == 3
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and sum(
            item[0].valid_event_count for item in metric_batches
        ) < 3:
            time.sleep(0.2)
        assert sum(item[0].valid_event_count for item in metric_batches) == 3
        assert sum(item[0].invalid_event_count for item in metric_batches) == 1
    finally:
        active_exception = sys.exc_info()[0] is not None
        cleanup_actions = []
        if run is not None:
            cleanup_actions.append(run.stop)
        for client in (producer, processed_consumer, anomalies_consumer):
            if client is not None:
                cleanup_actions.append(client.close)
        for action in cleanup_actions:
            try:
                action()
            except Exception as exc:
                cleanup_errors.append(exc)

        try:
            _cleanup_test_rows(postgres_settings, test_sensor_ids)
        except Exception as exc:
            cleanup_errors.append(exc)

        if cleanup_errors and not active_exception:
            raise RuntimeError(
                "E2E cleanup failed: "
                + "; ".join(str(error) for error in cleanup_errors)
            ) from cleanup_errors[0]