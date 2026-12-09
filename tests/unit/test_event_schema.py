from src.streaming.event_schema import (
    ANOMALY_EVENT_FIELDS,
    EVENT_FIELDS,
    LOCATION_FIELDS,
    MEASUREMENT_FIELDS,
    PROCESSED_EVENT_FIELDS,
)


def test_data03_event_contract_fields_are_stable():
    assert EVENT_FIELDS == (
        "sensor_id",
        "timestamp",
        "location",
        "measurements",
        "status",
    )
    assert LOCATION_FIELDS == ("lat", "lon")
    assert MEASUREMENT_FIELDS == (
        "pm2_5",
        "pm10",
        "no2",
        "o3",
        "temperature",
        "humidity",
    )


def test_derived_kafka_contracts_are_stable():
    assert PROCESSED_EVENT_FIELDS == (
        "sensor_id",
        "timestamp",
        "latitude",
        "longitude",
        "pm2_5",
        "pm10",
        "no2",
        "o3",
        "temperature",
        "humidity",
        "status",
    )
    assert ANOMALY_EVENT_FIELDS == (
        "sensor_id",
        "timestamp",
        "measurement",
        "value",
        "anomaly_type",
        "severity",
        "rule_code",
        "description",
    )
