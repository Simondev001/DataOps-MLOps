"""Publish cleaned DATA-03 events to the processed Kafka topic."""

from __future__ import annotations

from numbers import Integral

import pandas as pd

from src.streaming.config import TOPIC_PROCESSED, TOPIC_RAW, TOPIC_ANOMALIES
from src.streaming.event_schema import PROCESSED_EVENT_FIELDS


def _json_value(value):
    if value is None or pd.isna(value):
        return None
    if hasattr(value, "item"):
        return value.item()
    return value


def _source_headers(row) -> list[tuple[str, bytes]]:
    source_topic = row.get("topic")
    partition = row.get("partition")
    offset = row.get("offset")
    if not isinstance(source_topic, str) or not source_topic:
        raise ValueError("processed event is missing its Kafka source topic")
    if isinstance(partition, bool) or not isinstance(partition, Integral) or partition < 0:
        raise ValueError("processed event has an invalid Kafka source partition")
    if isinstance(offset, bool) or not isinstance(offset, Integral) or offset < 0:
        raise ValueError("processed event has an invalid Kafka source offset")
    return [
        ("source_topic", source_topic.encode("utf-8")),
        ("source_partition", str(int(partition)).encode("ascii")),
        ("source_offset", str(int(offset)).encode("ascii")),
    ]


def _serialize_processed_events(cleaned_events: pd.DataFrame) -> list[dict]:
    if not isinstance(cleaned_events, pd.DataFrame):
        raise TypeError("cleaned_events must be a Pandas DataFrame")
    if cleaned_events.empty:
        return []
    missing_fields = set(PROCESSED_EVENT_FIELDS) - set(cleaned_events.columns)
    if missing_fields:
        raise ValueError(
            "cleaned_events is missing fields required for processed_data: "
            f"{sorted(missing_fields)}"
        )
    missing_identity = {"topic", "partition", "offset"} - set(cleaned_events.columns)
    if missing_identity:
        raise ValueError(
            "cleaned_events is missing Kafka source identity fields: "
            f"{sorted(missing_identity)}"
        )

    messages = []
    for row in cleaned_events.to_dict(orient="records"):
        payload = {
            field: _json_value(row[field]) for field in PROCESSED_EVENT_FIELDS
        }
        sensor_id = payload["sensor_id"]
        if not isinstance(sensor_id, str) or not sensor_id:
            raise ValueError("processed event requires a non-empty sensor_id")
        messages.append(
            {
                "key": sensor_id,
                "value": payload,
                "headers": _source_headers(row),
            }
        )
    return messages


def write_processed_batch(cleaned_events: pd.DataFrame, producer) -> int:
    """Send one cleaned batch and wait for every Kafka delivery result."""
    if TOPIC_PROCESSED in {TOPIC_RAW, TOPIC_ANOMALIES}:
        raise ValueError(
            "TOPIC_PROCESSED must be distinct from TOPIC_RAW and TOPIC_ANOMALIES"
        )
    messages = _serialize_processed_events(cleaned_events)
    if not messages:
        return 0

    futures = [
        producer.send(
            TOPIC_PROCESSED,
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
