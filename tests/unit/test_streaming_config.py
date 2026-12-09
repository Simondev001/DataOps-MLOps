from contextlib import contextmanager
import importlib

import pytest

import src.streaming.config as config


@contextmanager
def _load_config_with_env(monkeypatch, values):
    module = config
    original_state = module.__dict__.copy()
    try:
        with monkeypatch.context() as patch:
            for name, value in values.items():
                patch.setenv(name, value)
            yield importlib.reload(module)
    finally:
        module.__dict__.clear()
        module.__dict__.update(original_state)


def test_streaming_configuration_reads_worker_and_database_settings(monkeypatch):
    values = {
        "KAFKA_BOOTSTRAP_SERVERS": "broker.example:9092",
        "KAFKA_TOPIC_RAW": "incoming_events",
        "KAFKA_TOPIC_PROCESSED": "clean_events",
        "KAFKA_TOPIC_ANOMALIES": "detected_anomalies",
        "KAFKA_TOPIC_INVALID": "rejected_events",
        "KAFKA_CONSUMER_GROUP_ID": "air-quality-worker-test",
        "KAFKA_BATCH_SIZE": "125",
        "KAFKA_BATCH_POLL_TIMEOUT_MS": "250",
        "DATAOPS_KAFKA_STARTING_OFFSETS": "earliest",
        "POSTGRES_HOST": "database.example",
        "POSTGRES_CONNECT_PORT": "5433",
        "POSTGRES_DB": "air_quality_test",
        "POSTGRES_USER": "worker",
    }

    with _load_config_with_env(monkeypatch, values) as loaded_config:
        assert loaded_config.KAFKA_BOOTSTRAP_SERVERS == "broker.example:9092"
        assert loaded_config.TOPIC_RAW == "incoming_events"
        assert loaded_config.TOPIC_PROCESSED == "clean_events"
        assert loaded_config.TOPIC_ANOMALIES == "detected_anomalies"
        assert loaded_config.TOPIC_INVALID == "rejected_events"
        assert "rejected_events" in loaded_config.TOPICS
        assert loaded_config.KAFKA_CONSUMER_GROUP_ID == "air-quality-worker-test"
        assert loaded_config.KAFKA_BATCH_SIZE == 125
        assert loaded_config.KAFKA_BATCH_POLL_TIMEOUT_MS == 250
        assert loaded_config.KAFKA_STARTING_OFFSETS == "earliest"
        assert loaded_config.POSTGRES_HOST == "database.example"
        assert loaded_config.POSTGRES_CONNECT_PORT == 5433
        assert loaded_config.POSTGRES_DB == "air_quality_test"
        assert loaded_config.POSTGRES_USER == "worker"


@pytest.mark.parametrize(
    ("name", "value", "minimum"),
    [
        ("KAFKA_BATCH_SIZE", "0", 1),
        ("KAFKA_BATCH_SIZE", "not-an-integer", 1),
        ("KAFKA_BATCH_POLL_TIMEOUT_MS", "-1", 0),
        ("KAFKA_BATCH_POLL_TIMEOUT_MS", "not-an-integer", 0),
    ],
)
def test_streaming_configuration_rejects_invalid_worker_integer_settings(
    monkeypatch, name, value, minimum
):
    values = {
        "KAFKA_BATCH_SIZE": "500",
        "KAFKA_BATCH_POLL_TIMEOUT_MS": "1000",
        name: value,
    }

    with pytest.raises(ValueError, match=rf"{name} must be an integer >= {minimum}"):
        with _load_config_with_env(monkeypatch, values):
            pass


def test_streaming_configuration_rejects_empty_consumer_group(monkeypatch):
    values = {
        "KAFKA_CONSUMER_GROUP_ID": " ",
        "KAFKA_BATCH_SIZE": "500",
        "KAFKA_BATCH_POLL_TIMEOUT_MS": "1000",
    }

    with pytest.raises(ValueError, match="KAFKA_CONSUMER_GROUP_ID must not be empty"):
        with _load_config_with_env(monkeypatch, values):
            pass


def test_streaming_configuration_rejects_invalid_starting_offsets(monkeypatch):
    values = {
        "KAFKA_CONSUMER_GROUP_ID": "air-quality-worker-test",
        "KAFKA_BATCH_SIZE": "500",
        "KAFKA_BATCH_POLL_TIMEOUT_MS": "1000",
        "DATAOPS_KAFKA_STARTING_OFFSETS": "middle",
    }

    with pytest.raises(
        ValueError,
        match="DATAOPS_KAFKA_STARTING_OFFSETS must be 'earliest' or 'latest'",
    ):
        with _load_config_with_env(monkeypatch, values):
            pass


def test_streaming_configuration_rejects_duplicate_topics(monkeypatch):
    monkeypatch.setattr(config, "TOPIC_INVALID", config.TOPIC_RAW)

    with pytest.raises(ValueError, match="topic names must be distinct"):
        config.validate_topic_configuration()
