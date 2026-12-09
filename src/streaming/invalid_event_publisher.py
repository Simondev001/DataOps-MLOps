"""Publish rejected records and their reasons to a Kafka dead-letter topic."""

from __future__ import annotations

import base64

import pandas as pd

from src.streaming.config import (
    TOPIC_ANOMALIES,
    TOPIC_INVALID,
    TOPIC_PROCESSED,
    TOPIC_RAW,
)


def _original_value(value):
    """Represent Kafka values as JSON-safe data without losing byte payloads."""
    if isinstance(value, (bytes, bytearray)):
        return {"encoding": "base64", "data": base64.b64encode(value).decode("ascii")}
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return {"encoding": "repr", "data": repr(value)}


def _serialize_invalid_events(invalid_events: pd.DataFrame) -> list[dict]:
    if not isinstance(invalid_events, pd.DataFrame):
        raise TypeError("invalid_events must be a Pandas DataFrame")
    if invalid_events.empty:
        return []
    required = {
        "value",
        "rejection_reason",
        "topic",
        "partition",
        "offset",
        "key",
        "kafka_timestamp",
    }
    missing = required - set(invalid_events.columns)
    if missing:
        raise ValueError(f"invalid_events is missing fields: {sorted(missing)}")

    messages = []
    for row in invalid_events.to_dict(orient="records"):
        source = {
            "topic": row["topic"],
            "partition": int(row["partition"]),
            "offset": int(row["offset"]),
            "key": _original_value(row["key"]),
            "timestamp": (
                None
                if pd.isna(row["kafka_timestamp"])
                else int(row["kafka_timestamp"])
            ),
        }
        messages.append(
            {
                "key": f"{source['topic']}:{source['partition']}:{source['offset']}",
                "value": {
                    "source": source,
                    "rejection_reason": row["rejection_reason"],
                    "value": _original_value(row["value"]),
                },
            }
        )
    return messages


def write_invalid_batch(invalid_events: pd.DataFrame, producer) -> int:
    """Publish every rejected record and wait for Kafka delivery confirmation."""
    if TOPIC_INVALID in {TOPIC_RAW, TOPIC_PROCESSED, TOPIC_ANOMALIES}:
        raise ValueError("TOPIC_INVALID must be distinct from the other Kafka topics")
    messages = _serialize_invalid_events(invalid_events)
    if not messages:
        return 0
    futures = [
        producer.send(TOPIC_INVALID, key=message["key"], value=message["value"])
        for message in messages
    ]
    for future in futures:
        future.get(timeout=10)
    producer.flush()
    return len(futures)
