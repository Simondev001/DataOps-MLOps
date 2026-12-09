"""Python contracts for raw and derived IoT events."""

EVENT_FIELDS = (
    "sensor_id",
    "timestamp",
    "location",
    "measurements",
    "status",
)
LOCATION_FIELDS = ("lat", "lon")
MEASUREMENT_FIELDS = (
    "pm2_5",
    "pm10",
    "no2",
    "o3",
    "temperature",
    "humidity",
)
SOURCE_METADATA_FIELDS = (
    "topic",
    "partition",
    "offset",
    "key",
    "kafka_timestamp",
)
PROCESSED_EVENT_FIELDS = (
    "sensor_id",
    "timestamp",
    "latitude",
    "longitude",
    *MEASUREMENT_FIELDS,
    "status",
)
ANOMALY_EVENT_FIELDS = (
    "sensor_id",
    "timestamp",
    "measurement",
    "value",
    "anomaly_type",
    "severity",
    "rule_code",
    "description",
)
