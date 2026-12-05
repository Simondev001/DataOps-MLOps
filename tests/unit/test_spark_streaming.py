from unittest.mock import MagicMock, call

from pyspark.sql import SparkSession

from src.streaming.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_STARTING_OFFSETS,
    TOPIC_RAW,
)
from src.streaming.spark_streaming import create_spark_session, read_raw_stream


def test_create_spark_session():
    session = create_spark_session()

    try:
        assert isinstance(session, SparkSession)
        assert session.sparkContext.appName == "air-quality-dataops-streaming"
    finally:
        session.stop()


def test_read_raw_stream_uses_kafka_source_configuration():
    expected_stream = object()
    reader = MagicMock()
    reader.format.return_value = reader
    reader.option.return_value = reader
    reader.load.return_value = expected_stream
    spark = MagicMock()
    spark.readStream = reader

    result = read_raw_stream(spark)

    reader.format.assert_called_once_with("kafka")
    assert reader.option.call_args_list == [
        call("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS),
        call("subscribe", TOPIC_RAW),
        call("startingOffsets", KAFKA_STARTING_OFFSETS),
    ]
    reader.load.assert_called_once_with()
    assert result is expected_stream
