"""Spark Structured Streaming session setup."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src.streaming.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_STARTING_OFFSETS,
    SPARK_IVY_CACHE_DIR,
    TOPIC_RAW,
)

SPARK_KAFKA_CONNECTOR = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10"


def create_spark_session() -> SparkSession:
    """Create or retrieve the Spark session for the air quality pipeline."""
    ivy_dir = Path(SPARK_IVY_CACHE_DIR)
    (ivy_dir / "cache").mkdir(parents=True, exist_ok=True)
    (ivy_dir / "jars").mkdir(parents=True, exist_ok=True)
    return (
        SparkSession.builder.appName("air-quality-dataops-streaming")
        .config("spark.jars.packages", SPARK_KAFKA_CONNECTOR)
        .config("spark.jars.ivy", SPARK_IVY_CACHE_DIR)
        .getOrCreate()
    )


def read_raw_stream(spark: SparkSession) -> DataFrame:
    """Create a raw Kafka stream starting at latest for a new checkpoint.

    Spark resumes from offsets recorded in an existing checkpoint; this source
    option applies only when a query is initialized without one.
    """
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", KAFKA_STARTING_OFFSETS)
        .load()
    )
