import json
from unittest.mock import MagicMock, call, patch

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

import src.streaming.anomaly_publisher as anomaly_publisher
from src.streaming.anomaly_publisher import (
    ANOMALY_EVENT_FIELDS,
    _serialize_anomalies,
    publish_anomaly_stream,
    write_anomaly_batch,
)
from src.streaming.config import KAFKA_BOOTSTRAP_SERVERS, TOPIC_ANOMALIES


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("anomaly-publisher-tests")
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
            StructField("measurement", StringType(), nullable=False),
            StructField("value", DoubleType(), nullable=False),
            StructField("anomaly_type", StringType(), nullable=False),
            StructField("severity", StringType(), nullable=False),
            StructField("rule_code", StringType(), nullable=False),
            StructField("description", StringType(), nullable=False),
        ]
    )


def _anomaly():
    return (
        "CAP_001",
        "2026-01-01T12:00:00Z",
        "pm2_5",
        51.0,
        "above_upper_bound",
        "high",
        "pm2_5_above_upper_bound",
        "pm2_5 above configured upper bound 50.0",
    )


def test_serialization_uses_sensor_id_key_and_eight_anomaly_fields(spark):
    source = spark.createDataFrame([_anomaly()], schema=_schema())

    message = _serialize_anomalies(source).first()

    assert message.key == "CAP_001"
    payload = json.loads(message.value)
    assert tuple(payload) == ANOMALY_EVENT_FIELDS
    assert payload == {
        "sensor_id": "CAP_001",
        "timestamp": "2026-01-01T12:00:00Z",
        "measurement": "pm2_5",
        "value": 51.0,
        "anomaly_type": "above_upper_bound",
        "severity": "high",
        "rule_code": "pm2_5_above_upper_bound",
        "description": "pm2_5 above configured upper bound 50.0",
    }
    assert "detected_at" not in payload
    assert "measurement_id" not in payload


def test_serialization_rejects_missing_anomaly_fields(spark):
    source = spark.createDataFrame(
        [("CAP_001", "2026-01-01T12:00:00Z")],
        ["sensor_id", "timestamp"],
    )

    with pytest.raises(ValueError, match="missing fields"):
        _serialize_anomalies(source)


def test_publish_anomaly_stream_configures_kafka_sink_and_returns_query():
    anomalies = MagicMock(spec=DataFrame)
    anomalies.isStreaming = True
    messages = MagicMock(spec=DataFrame)
    writer = MagicMock()
    writer.format.return_value = writer
    writer.option.return_value = writer
    messages.writeStream = writer
    expected_query = object()
    writer.start.return_value = expected_query

    with patch.object(
        anomaly_publisher,
        "_serialize_anomalies",
        return_value=messages,
    ) as serialize:
        result = publish_anomaly_stream(anomalies, "/var/lib/spark/checkpoints/anomalies")

    serialize.assert_called_once_with(anomalies)
    writer.format.assert_called_once_with("kafka")
    assert writer.option.call_args_list == [
        call("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS),
        call("topic", TOPIC_ANOMALIES),
        call("checkpointLocation", "/var/lib/spark/checkpoints/anomalies"),
    ]
    writer.start.assert_called_once_with()
    assert result is expected_query


def test_publish_requires_streaming_dataframe_and_checkpoint():
    batch_anomalies = MagicMock(spec=DataFrame)
    batch_anomalies.isStreaming = False
    with pytest.raises(ValueError, match="streaming DataFrame"):
        publish_anomaly_stream(batch_anomalies, "/tmp/checkpoint")

    streaming_anomalies = MagicMock(spec=DataFrame)
    streaming_anomalies.isStreaming = True
    with pytest.raises(ValueError, match="checkpoint_location"):
        publish_anomaly_stream(streaming_anomalies, " ")


def test_publish_rejects_non_dataframe_input():
    with pytest.raises(TypeError, match="PySpark DataFrame"):
        publish_anomaly_stream(object(), "/tmp/checkpoint")


def test_write_anomaly_batch_uses_same_serializer_and_batch_kafka_sink():
    anomalies = MagicMock(spec=DataFrame)
    anomalies.isStreaming = False
    messages = MagicMock(spec=DataFrame)
    writer = MagicMock()
    writer.format.return_value = writer
    writer.option.return_value = writer
    messages.write = writer

    with patch.object(
        anomaly_publisher, "_serialize_anomalies", return_value=messages
    ) as serialize:
        write_anomaly_batch(anomalies)

    serialize.assert_called_once_with(anomalies)
    writer.format.assert_called_once_with("kafka")
    assert writer.option.call_args_list == [
        call("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS),
        call("topic", TOPIC_ANOMALIES),
    ]
    writer.save.assert_called_once_with()


def test_write_anomaly_batch_requires_batch_dataframe():
    anomalies = MagicMock(spec=DataFrame)
    anomalies.isStreaming = True
    with pytest.raises(ValueError, match="batch DataFrame"):
        write_anomaly_batch(anomalies)
