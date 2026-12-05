"""Publish cleaned sensor events to the processed Kafka topic."""

from __future__ import annotations

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.streaming import StreamingQuery

from src.streaming.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_ANOMALIES,
    TOPIC_PROCESSED,
    TOPIC_RAW,
)


PROCESSED_EVENT_FIELDS = (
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
)


def _serialize_processed_events(cleaned_events: DataFrame) -> DataFrame:
    """Select the public event contract and serialize it as Kafka key/value."""
    missing_fields = set(PROCESSED_EVENT_FIELDS) - set(cleaned_events.columns)
    if missing_fields:
        raise ValueError(
            "cleaned_events is missing fields required for processed_data: "
            f"{sorted(missing_fields)}"
        )

    event_json = F.to_json(
        F.struct(*(F.col(field) for field in PROCESSED_EVENT_FIELDS)),
        options={"ignoreNullFields": "false"},
    )
    return cleaned_events.select(
        F.col("sensor_id").cast("string").alias("key"),
        event_json.alias("value"),
    )


def write_processed_batch(cleaned_events: DataFrame) -> None:
    """Write one cleaned microbatch with the streaming publisher's contract."""
    if not isinstance(cleaned_events, DataFrame):
        raise TypeError("cleaned_events must be a PySpark DataFrame")
    if cleaned_events.isStreaming:
        raise ValueError("cleaned_events must be a batch DataFrame")
    if TOPIC_PROCESSED in {TOPIC_RAW, TOPIC_ANOMALIES}:
        raise ValueError(
            "TOPIC_PROCESSED must be distinct from TOPIC_RAW and TOPIC_ANOMALIES"
        )

    (
        _serialize_processed_events(cleaned_events).write.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", TOPIC_PROCESSED)
        .save()
    )


def publish_processed_stream(
    cleaned_events: DataFrame,
    checkpoint_location: str,
) -> StreamingQuery:
    """Start a Spark Structured Streaming Kafka sink for cleaned events.

    Only the eleven flattened business fields are serialized. Kafka source
    metadata is excluded, null measurements are emitted as JSON null, and
    ``sensor_id`` is used as the Kafka key.
    """
    if not isinstance(cleaned_events, DataFrame):
        raise TypeError("cleaned_events must be a PySpark DataFrame")
    if not cleaned_events.isStreaming:
        raise ValueError("cleaned_events must be a streaming DataFrame")
    if not isinstance(checkpoint_location, str) or not checkpoint_location.strip():
        raise ValueError("checkpoint_location must be a non-empty string")
    if TOPIC_PROCESSED in {TOPIC_RAW, TOPIC_ANOMALIES}:
        raise ValueError(
            "TOPIC_PROCESSED must be distinct from TOPIC_RAW and TOPIC_ANOMALIES"
        )

    kafka_messages = _serialize_processed_events(cleaned_events)
    return (
        kafka_messages.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", TOPIC_PROCESSED)
        .option("checkpointLocation", checkpoint_location)
        .start()
    )
