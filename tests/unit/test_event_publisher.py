import json
from unittest.mock import MagicMock, call, patch

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    BinaryType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

import src.streaming.event_publisher as event_publisher
from src.streaming.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_ANOMALIES,
    TOPIC_PROCESSED,
    TOPIC_RAW,
)
from src.streaming.event_publisher import (
    PROCESSED_EVENT_FIELDS,
    _serialize_processed_events,
    publish_processed_stream,
    write_processed_batch,
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("event-publisher-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def _schema():
    return StructType(
        [
            StructField("sensor_id", StringType(), nullable=False),
            StructField("timestamp", StringType(), nullable=False),
            StructField("latitude", DoubleType(), nullable=False),
            StructField("longitude", DoubleType(), nullable=False),
            StructField("pm2_5", DoubleType(), nullable=True),
            StructField("pm10", DoubleType(), nullable=True),
            StructField("no2", DoubleType(), nullable=True),
            StructField("o3", DoubleType(), nullable=True),
            StructField("temperature", DoubleType(), nullable=True),
            StructField("humidity", DoubleType(), nullable=True),
            StructField("status", StringType(), nullable=False),
            StructField("topic", StringType(), nullable=True),
            StructField("partition", IntegerType(), nullable=True),
            StructField("offset", LongType(), nullable=True),
            StructField("key", BinaryType(), nullable=True),
            StructField("value", BinaryType(), nullable=True),
            StructField("kafka_timestamp", TimestampType(), nullable=True),
        ]
    )


def _event(*, pm2_5=12.5, humidity=51.0):
    return (
        "CAP_001",
        "2026-01-01T12:00:00Z",
        30.4,
        -9.6,
        pm2_5,
        24.5,
        18.2,
        35.1,
        22.4,
        humidity,
        "active",
        "raw_data",
        2,
        41,
        b"CAP_001",
        b'{"raw":"payload"}',
        None,
    )


def test_serialization_uses_business_fields_only_and_sensor_id_key(spark):
    source = spark.createDataFrame([_event()], schema=_schema())

    message = _serialize_processed_events(source).first()

    assert message.key == "CAP_001"
    payload = json.loads(message.value)
    assert tuple(payload) == PROCESSED_EVENT_FIELDS
    assert payload == {
        "sensor_id": "CAP_001",
        "timestamp": "2026-01-01T12:00:00Z",
        "latitude": 30.4,
        "longitude": -9.6,
        "pm2_5": 12.5,
        "pm10": 24.5,
        "no2": 18.2,
        "o3": 35.1,
        "temperature": 22.4,
        "humidity": 51.0,
        "status": "active",
    }
    assert "topic" not in payload
    assert "partition" not in payload
    assert "offset" not in payload


def test_serialization_preserves_null_measurements_as_json_null(spark):
    source = spark.createDataFrame(
        [_event(pm2_5=None, humidity=None)], schema=_schema()
    )

    payload = json.loads(_serialize_processed_events(source).first().value)

    assert "pm2_5" in payload and payload["pm2_5"] is None
    assert "humidity" in payload and payload["humidity"] is None


def test_serialization_rejects_missing_business_fields(spark):
    source = spark.createDataFrame(
        [("CAP_001", "2026-01-01T12:00:00Z")],
        ["sensor_id", "timestamp"],
    )

    with pytest.raises(ValueError, match="missing fields"):
        _serialize_processed_events(source)


def test_publish_processed_stream_configures_spark_kafka_sink():
    cleaned_events = MagicMock(spec=DataFrame)
    cleaned_events.isStreaming = True
    messages = MagicMock(spec=DataFrame)
    writer = MagicMock()
    writer.format.return_value = writer
    writer.option.return_value = writer
    messages.writeStream = writer
    expected_query = object()
    writer.start.return_value = expected_query

    with patch.object(
        event_publisher,
        "_serialize_processed_events",
        return_value=messages,
    ) as serialize:
        result = publish_processed_stream(cleaned_events, "/var/lib/spark/checkpoints/processed")

    serialize.assert_called_once_with(cleaned_events)
    writer.format.assert_called_once_with("kafka")
    assert writer.option.call_args_list == [
        call("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS),
        call("topic", TOPIC_PROCESSED),
        call("checkpointLocation", "/var/lib/spark/checkpoints/processed"),
    ]
    assert TOPIC_PROCESSED not in {TOPIC_RAW, TOPIC_ANOMALIES}
    writer.start.assert_called_once_with()
    assert result is expected_query


@pytest.mark.parametrize("unsafe_topic", [TOPIC_RAW, TOPIC_ANOMALIES])
def test_publish_refuses_raw_or_anomalies_destination(unsafe_topic):
    cleaned_events = MagicMock(spec=DataFrame)
    cleaned_events.isStreaming = True

    with patch.object(event_publisher, "TOPIC_PROCESSED", unsafe_topic):
        with pytest.raises(ValueError, match="distinct"):
            publish_processed_stream(cleaned_events, "/tmp/checkpoint")


def test_publish_requires_streaming_input_and_checkpoint():
    batch_events = MagicMock(spec=DataFrame)
    batch_events.isStreaming = False
    with pytest.raises(ValueError, match="streaming DataFrame"):
        publish_processed_stream(batch_events, "/tmp/checkpoint")

    stream_events = MagicMock(spec=DataFrame)
    stream_events.isStreaming = True
    with pytest.raises(ValueError, match="checkpoint_location"):
        publish_processed_stream(stream_events, " ")


def test_write_processed_batch_uses_same_serializer_and_batch_kafka_sink():
    cleaned_events = MagicMock(spec=DataFrame)
    cleaned_events.isStreaming = False
    messages = MagicMock(spec=DataFrame)
    writer = MagicMock()
    writer.format.return_value = writer
    writer.option.return_value = writer
    messages.write = writer

    with patch.object(
        event_publisher, "_serialize_processed_events", return_value=messages
    ) as serialize:
        write_processed_batch(cleaned_events)

    serialize.assert_called_once_with(cleaned_events)
    writer.format.assert_called_once_with("kafka")
    assert writer.option.call_args_list == [
        call("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS),
        call("topic", TOPIC_PROCESSED),
    ]
    writer.save.assert_called_once_with()


def test_write_processed_batch_rejects_streaming_input_and_unsafe_topic():
    stream_events = MagicMock(spec=DataFrame)
    stream_events.isStreaming = True
    with pytest.raises(ValueError, match="batch DataFrame"):
        write_processed_batch(stream_events)

    batch_events = MagicMock(spec=DataFrame)
    batch_events.isStreaming = False
    with patch.object(event_publisher, "TOPIC_PROCESSED", TOPIC_RAW):
        with pytest.raises(ValueError, match="distinct"):
            write_processed_batch(batch_events)
