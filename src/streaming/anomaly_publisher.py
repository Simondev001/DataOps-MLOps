"""Publish detected anomalies to the Kafka anomalies topic."""

from __future__ import annotations

from numbers import Integral

import pandas as pd

from src.streaming.config import TOPIC_ANOMALIES
from src.streaming.event_schema import ANOMALY_EVENT_FIELDS


def _json_value(value):
    if value is None or pd.isna(value):
        return None
    if hasattr(value, "item"):
        return value.item()
    return value


def _serialize_anomalies(anomalies: pd.DataFrame) -> list[dict]:
    if not isinstance(anomalies, pd.DataFrame):
        raise TypeError("anomalies must be a Pandas DataFrame")
    if anomalies.empty:
        return []
    missing_fields = set(ANOMALY_EVENT_FIELDS) - set(anomalies.columns)
    if missing_fields:
        raise ValueError(
            "anomalies is missing fields required for the anomalies topic: "
            f"{sorted(missing_fields)}"
        )
    missing_identity = {
        "source_topic",
        "source_partition",
        "source_offset",
    } - set(anomalies.columns)
    if missing_identity:
        raise ValueError(
            "anomalies is missing Kafka source identity fields: "
            f"{sorted(missing_identity)}"
        )

    messages = []
    for row in anomalies.to_dict(orient="records"):
        payload = {field: _json_value(row[field]) for field in ANOMALY_EVENT_FIELDS}
        sensor_id = payload["sensor_id"]
        source_topic = row["source_topic"]
        partition = row["source_partition"]
        offset = row["source_offset"]
        if not isinstance(sensor_id, str) or not sensor_id:
            raise ValueError("anomaly requires a non-empty sensor_id")
        if not isinstance(source_topic, str) or not source_topic:
            raise ValueError("anomaly is missing its Kafka source topic")
        if (
            isinstance(partition, bool)
            or not isinstance(partition, Integral)
            or partition < 0
        ):
            raise ValueError("anomaly has an invalid Kafka source partition")
        if isinstance(offset, bool) or not isinstance(offset, Integral) or offset < 0:
            raise ValueError("anomaly has an invalid Kafka source offset")
        messages.append(
            {
                "key": sensor_id,
                "value": payload,
                "headers": [
                    ("source_topic", source_topic.encode("utf-8")),
                    ("source_partition", str(int(partition)).encode("ascii")),
                    ("source_offset", str(int(offset)).encode("ascii")),
                ],
            }
        )
    return messages


def write_anomaly_batch(anomalies: pd.DataFrame, producer) -> int:
    """Send one anomaly batch and propagate all Kafka delivery failures."""
    messages = _serialize_anomalies(anomalies)
    if not messages:
        return 0

    futures = [
        producer.send(
            TOPIC_ANOMALIES,
            key=message["key"],
            value=message["value"],
            headers=message["headers"],
        )
        for message in messages
    ]
    for future in futures:
        future.get(timeout=10)
    producer.flush()
    return len(futures)
