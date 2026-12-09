"""Opt-in Kafka -> Python/Pandas -> PostgreSQL and Kafka integration test."""

from __future__ import annotations

import json
import os
import time
import uuid

import pytest


if os.getenv("DATAOPS_E2E_ENABLE") != "1":
    pytest.skip(
        "Set DATAOPS_E2E_ENABLE=1 to run the full Kafka/PostgreSQL test",
        allow_module_level=True,
    )

_REQUIRED_ENV = (
    "DATAOPS_E2E_KAFKA_BOOTSTRAP_SERVERS",
    "DATAOPS_E2E_POSTGRES_HOST",
    "DATAOPS_E2E_POSTGRES_PORT",
    "DATAOPS_E2E_POSTGRES_DB",
    "DATAOPS_E2E_POSTGRES_USER",
    "DATAOPS_E2E_POSTGRES_PASSWORD",
)
_MISSING_ENV = [name for name in _REQUIRED_ENV if not os.getenv(name)]
if _MISSING_ENV:
    pytest.skip(
        "E2E services are not configured; missing " + ", ".join(_MISSING_ENV),
        allow_module_level=True,
    )
if os.environ["DATAOPS_E2E_POSTGRES_DB"] != "dataops_test":
    pytest.fail("E2E tests are restricted to the dataops_test database")

pytest.importorskip("pandas")
psycopg = pytest.importorskip("psycopg")
pytest.importorskip("kafka")
from kafka import KafkaConsumer, KafkaProducer

import src.streaming.anomaly_publisher as anomaly_publisher
import src.streaming.event_publisher as event_publisher
import src.streaming.kafka_consumer as worker_consumer
from src.streaming.event_anomaly import MeasurementThreshold
from src.streaming.kafka_producer import ensure_topics
from src.streaming.pipeline import run_worker
from src.streaming.postgres_writer import PostgresSettings


def _event(sensor_id: str, pm2_5: float, humidity: float | None) -> dict:
    return {
        "sensor_id": sensor_id,
        "timestamp": "2026-01-01T12:00:00Z",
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


def _consume_until(consumer, expected_sensor_ids: set[str], timeout_seconds=30):
    messages = {}
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline and expected_sensor_ids - messages.keys():
        for records in consumer.poll(timeout_ms=500).values():
            for record in records:
                try:
                    event = (
                        record.value
                        if isinstance(record.value, dict)
                        else json.loads(record.value.decode("utf-8"))
                    )
                except (AttributeError, UnicodeDecodeError, json.JSONDecodeError):
                    continue
                sensor_id = event.get("sensor_id")
                if sensor_id in expected_sensor_ids:
                    messages.setdefault(sensor_id, []).append((event, record.headers))
    return messages


def test_raw_batch_flows_through_worker_to_postgres_and_both_output_topics(
    monkeypatch,
):
    from kafka import KafkaAdminClient

    bootstrap = os.environ["DATAOPS_E2E_KAFKA_BOOTSTRAP_SERVERS"]
    settings = PostgresSettings(
        host=os.environ["DATAOPS_E2E_POSTGRES_HOST"],
        port=int(os.environ["DATAOPS_E2E_POSTGRES_PORT"]),
        database=os.environ["DATAOPS_E2E_POSTGRES_DB"],
        user=os.environ["DATAOPS_E2E_POSTGRES_USER"],
        password=os.environ["DATAOPS_E2E_POSTGRES_PASSWORD"],
    )
    run_id = uuid.uuid4().hex
    raw_topic = f"dataops_test_raw_{run_id}"
    processed_topic = f"dataops_test_processed_{run_id}"
    anomalies_topic = f"dataops_test_anomalies_{run_id}"
    topics = (raw_topic, processed_topic, anomalies_topic)
    normal_sensor = f"DATA05_{run_id}_normal"
    anomaly_sensor = f"DATA05_{run_id}_anomaly"
    inactive_sensor = f"DATA05_{run_id}_inactive"
    malformed_key = f"DATA05_{run_id}_malformed"
    sensor_ids = [normal_sensor, anomaly_sensor, inactive_sensor]
    metrics = []
    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap,
        request_timeout_ms=5000,
    )
    try:
        admin.list_topics()
    finally:
        admin.close()
    ensure_topics(bootstrap, topics)

    for topic, attribute in (
        (processed_topic, "TOPIC_PROCESSED"),
        (raw_topic, "TOPIC_RAW"),
        (anomalies_topic, "TOPIC_ANOMALIES"),
    ):
        monkeypatch.setattr(event_publisher, attribute, topic)
    monkeypatch.setattr(anomaly_publisher, "TOPIC_ANOMALIES", anomalies_topic)
    monkeypatch.setattr(worker_consumer, "KAFKA_STARTING_OFFSETS", "earliest")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda value: (
            value if isinstance(value, bytes) else json.dumps(value).encode("utf-8")
        ),
        key_serializer=lambda value: value.encode("utf-8") if value else None,
        acks="all",
    )
    processed_reader = anomalies_reader = consumer = None
    try:
        processed_reader = KafkaConsumer(
            processed_topic,
            bootstrap_servers=bootstrap,
            group_id=f"dataops-e2e-processed-{run_id}",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        )
        anomalies_reader = KafkaConsumer(
            anomalies_topic,
            bootstrap_servers=bootstrap,
            group_id=f"dataops-e2e-anomalies-{run_id}",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        )

        sent = {}
        sent[normal_sensor] = producer.send(
            raw_topic,
            key=normal_sensor,
            value=_event(normal_sensor, 12.0, None),
        ).get(timeout=15)
        sent[anomaly_sensor] = producer.send(
            raw_topic,
            key=anomaly_sensor,
            value=_event(anomaly_sensor, 75.0, 61.0),
        ).get(timeout=15)
        producer.send(
            raw_topic,
            key=inactive_sensor,
            value={
                **_event(inactive_sensor, 8.0, 50.0),
                "status": "inactive",
            },
        ).get(timeout=15)
        producer.send(raw_topic, key=malformed_key, value=b"{").get(timeout=15)

        consumer = worker_consumer.create_worker_consumer(
            bootstrap_servers=bootstrap,
            topic=raw_topic,
            group_id=f"dataops-e2e-worker-{run_id}",
            batch_size=10,
        )
        processed_batches = run_worker(
            consumer,
            producer,
            batch_size=10,
            poll_timeout_ms=5000,
            rules={
                "pm2_5": MeasurementThreshold(
                    upper_bound=50.0,
                    upper_severity="high",
                )
            },
            postgres_settings=settings,
            metrics_callback=lambda result, batch_id: metrics.append(
                (result, batch_id)
            ),
            max_batches=1,
        )
        assert processed_batches == 1
        assert metrics[0][0].valid_event_count == 2
        assert metrics[0][0].invalid_event_count == 2

        processed_messages = _consume_until(
            processed_reader,
            {normal_sensor, anomaly_sensor},
        )
        anomaly_messages = _consume_until(anomalies_reader, {anomaly_sensor})
        assert set(processed_messages) == {normal_sensor, anomaly_sensor}
        assert processed_messages[normal_sensor][0][0]["humidity"] is None
        assert set(processed_messages[normal_sensor][0][0]) == {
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
        assert anomaly_messages[anomaly_sensor][0][0]["rule_code"] == (
            "pm2_5_above_upper_bound"
        )
        assert ("source_topic", raw_topic.encode()) in (
            processed_messages[normal_sensor][0][1]
        )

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
                assert {row[0] for row in rows} == {normal_sensor, anomaly_sensor}
                for sensor_id, metadata in sent.items():
                    stored = next(row for row in rows if row[0] == sensor_id)
                    assert stored[1:4] == (
                        raw_topic,
                        metadata.partition,
                        metadata.offset,
                    )
                assert next(row for row in rows if row[0] == normal_sensor)[4] is None
                cursor.execute(
                    "SELECT count(*) FROM anomalies WHERE sensor_id = %s",
                    (anomaly_sensor,),
                )
                assert cursor.fetchone()[0] == 1
    finally:
        if consumer is not None:
            consumer.close()
        if processed_reader is not None:
            processed_reader.close()
        if anomalies_reader is not None:
            anomalies_reader.close()
        producer.close()
        with psycopg.connect(
            host=settings.host,
            port=settings.port,
            dbname=settings.database,
            user=settings.user,
            password=settings.password,
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "DELETE FROM anomalies WHERE sensor_id = ANY(%s)",
                    (sensor_ids,),
                )
                cursor.execute(
                    "DELETE FROM air_quality_measurements WHERE source_topic = %s",
                    (raw_topic,),
                )
                cursor.execute(
                    "DELETE FROM sensors WHERE sensor_id = ANY(%s)",
                    (sensor_ids,),
                )
