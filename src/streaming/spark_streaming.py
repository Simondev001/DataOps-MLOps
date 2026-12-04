"""Spark Structured Streaming session setup."""

from pyspark.sql import DataFrame, SparkSession

from src.streaming.config import KAFKA_BOOTSTRAP_SERVERS, TOPIC_RAW

SPARK_KAFKA_CONNECTOR = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10"


def create_spark_session() -> SparkSession:
    """Create or retrieve the Spark session for the air quality pipeline."""
    return (
        SparkSession.builder.appName("air-quality-dataops-streaming")
        .config("spark.jars.packages", SPARK_KAFKA_CONNECTOR)
        .getOrCreate()
    )


def read_raw_stream(spark: SparkSession) -> DataFrame:
    """Create a streaming DataFrame for raw Kafka messages from ``raw_data``."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_RAW)
        .load()
    )
