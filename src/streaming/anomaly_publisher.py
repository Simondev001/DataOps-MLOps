"""Publish detected sensor anomalies to the Kafka anomalies topic."""

from __future__ import annotations

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.streaming import StreamingQuery

from src.streaming.config import KAFKA_BOOTSTRAP_SERVERS, TOPIC_ANOMALIES


ANOMALY_EVENT_FIELDS = (
    "sensor_id",
    "timestamp",
    "measurement",
    "value",
    "anomaly_type",
    "severity",
    "rule_code",
    "description",
)


def _serialize_anomalies(anomalies: DataFrame) -> DataFrame:
    """Select the anomaly contract and serialize it as Kafka key/value."""
    missing_fields = set(ANOMALY_EVENT_FIELDS) - set(anomalies.columns)
    if missing_fields:
        raise ValueError(
            "anomalies is missing fields required for the anomalies topic: "
            f"{sorted(missing_fields)}"
        )

    anomaly_json = F.to_json(
        F.struct(*(F.col(field) for field in ANOMALY_EVENT_FIELDS)),
        options={"ignoreNullFields": "false"},
    )
    return anomalies.select(
        F.col("sensor_id").cast("string").alias("key"),
        anomaly_json.alias("value"),
    )


def write_anomaly_batch(anomalies: DataFrame) -> None:
    """Write one anomaly microbatch using the public eight-field contract."""
    if not isinstance(anomalies, DataFrame):
        raise TypeError("anomalies must be a PySpark DataFrame")
    if anomalies.isStreaming:
        raise ValueError("anomalies must be a batch DataFrame")

    (
        _serialize_anomalies(anomalies).write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", TOPIC_ANOMALIES)
        .save()
    )


def publish_anomaly_stream(
    anomalies: DataFrame,
    checkpoint_location: str,
) -> StreamingQuery:
    """Start a Spark Structured Streaming Kafka sink for detected anomalies."""
    if not isinstance(anomalies, DataFrame):
        raise TypeError("anomalies must be a PySpark DataFrame")
    if not anomalies.isStreaming:
        raise ValueError("anomalies must be a streaming DataFrame")
    if not isinstance(checkpoint_location, str) or not checkpoint_location.strip():
        raise ValueError("checkpoint_location must be a non-empty string")

    kafka_messages = _serialize_anomalies(anomalies)
    return (
        kafka_messages.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", TOPIC_ANOMALIES)
        .option("checkpointLocation", checkpoint_location)
        .start()
    )
