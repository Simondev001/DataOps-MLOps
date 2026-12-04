"""Spark schema for the IoT air quality events sent to Kafka."""

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)


EVENT_SCHEMA = StructType(
    [
        StructField("sensor_id", StringType(), nullable=False),
        StructField("timestamp", StringType(), nullable=False),
        StructField(
            "location",
            StructType(
                [
                    StructField("lat", DoubleType(), nullable=False),
                    StructField("lon", DoubleType(), nullable=False),
                ]
            ),
            nullable=False,
        ),
        StructField(
            "measurements",
            StructType(
                [
                    StructField("pm2_5", DoubleType(), nullable=True),
                    StructField("pm10", DoubleType(), nullable=True),
                    StructField("no2", DoubleType(), nullable=True),
                    StructField("o3", DoubleType(), nullable=True),
                    StructField("temperature", DoubleType(), nullable=True),
                    StructField("humidity", DoubleType(), nullable=True),
                ]
            ),
            nullable=False,
        ),
        StructField("status", StringType(), nullable=False),
    ]
)
