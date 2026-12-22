from datetime import date
from unittest.mock import MagicMock, patch

import pytest
from kafka.structs import OffsetAndMetadata, TopicPartition

from src.batch import airflow_tasks, streaming_readiness as readiness


def test_snapshot_and_committed_offsets():
    key = TopicPartition("raw_data", 0)
    consumer = MagicMock()
    consumer.partitions_for_topic.return_value = {0}
    consumer.end_offsets.return_value = {key: 12}
    consumer.beginning_offsets.return_value = {key: 0}
    with patch.object(readiness, "KafkaConsumer", return_value=consumer):
        snapshot = readiness.snapshot_offsets("broker")
    assert snapshot == [{"topic": "raw_data", "partition": 0, "end": 12, "empty": False}]
    consumer.close.assert_called_once()
    admin = MagicMock()
    with patch.object(readiness, "KafkaAdminClient", return_value=admin):
        admin.list_consumer_group_offsets.return_value = {key: OffsetAndMetadata(11, "", -1)}
        assert not readiness.streaming_complete("broker", snapshot, "group")
        admin.list_consumer_group_offsets.return_value = {key: OffsetAndMetadata(12, "", -1)}
        assert readiness.streaming_complete("broker", snapshot, "group")
        admin.list_consumer_group_offsets.return_value = {}
        assert not readiness.streaming_complete("broker", snapshot, "group")
        assert readiness.streaming_complete("broker", [dict(snapshot[0], end=0, empty=True)], "group")
    assert admin.close.call_count == 4


def test_kafka_errors_propagate_and_close():
    consumer = MagicMock()
    consumer.partitions_for_topic.return_value = None
    with patch.object(readiness, "KafkaConsumer", return_value=consumer):
        with pytest.raises(RuntimeError, match="unavailable"):
            readiness.snapshot_offsets("broker")
    consumer.close.assert_called_once()
    admin = MagicMock()
    admin.list_consumer_group_offsets.side_effect = RuntimeError("broker down")
    with patch.object(readiness, "KafkaAdminClient", return_value=admin):
        with pytest.raises(RuntimeError, match="broker down"):
            readiness.streaming_complete("broker", [{"topic": "t", "partition": 0, "end": 1, "empty": False}], "g")
    admin.close.assert_called_once()


@pytest.mark.parametrize("available", [True, False])
def test_postgres_availability_and_error(available):
    connection = MagicMock()
    cursor = connection.__enter__.return_value.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = (available,)
    with patch.object(airflow_tasks, "_postgres_settings"), patch.object(airflow_tasks, "_connect", return_value=connection):
        assert airflow_tasks.measurements_available("2026-01-07") is available
        assert cursor.execute.call_args.args[1] == (date(2026, 1, 1), date(2026, 1, 8), date(2026, 1, 7))
        cursor.execute.side_effect = RuntimeError("postgres down")
        with pytest.raises(RuntimeError, match="postgres down"):
            airflow_tasks.measurements_available("2026-01-07")


def test_backfill_range_and_retry_uses_same_batch():
    assert airflow_tasks.backfill_dates({"start_date": "2026-01-01", "end_date": "2026-01-01"}) == [{"day": "2026-01-01"}]
    assert len(airflow_tasks.backfill_dates({"start_date": "2026-01-01", "end_date": "2026-01-03"})) == 3
    for conf in ({}, {"start_date": "bad", "end_date": "2026-01-01"},
                 {"start_date": "2026-01-03", "end_date": "2026-01-01"}):
        with pytest.raises(ValueError):
            airflow_tasks.backfill_dates(conf)
    with patch.object(airflow_tasks, "_postgres_settings"), patch.object(airflow_tasks, "aggregate_day", side_effect=[RuntimeError("fail"), 2]) as aggregate:
        with pytest.raises(RuntimeError):
            airflow_tasks.aggregate_backfill_day("2026-01-01")
        assert airflow_tasks.aggregate_backfill_day("2026-01-01") == 2
        assert [call.args[0] for call in aggregate.call_args_list] == [date(2026, 1, 1)] * 2
