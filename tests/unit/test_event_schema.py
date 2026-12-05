from pyspark.sql.types import DoubleType, StringType, StructType

from src.streaming.event_schema import EVENT_SCHEMA


def test_event_schema_has_expected_top_level_fields():
    assert isinstance(EVENT_SCHEMA, StructType)
    assert EVENT_SCHEMA.fieldNames() == [
        "sensor_id",
        "timestamp",
        "location",
        "measurements",
        "status",
    ]
    assert all(not field.nullable for field in EVENT_SCHEMA.fields)
    assert isinstance(EVENT_SCHEMA["sensor_id"].dataType, StringType)
    assert isinstance(EVENT_SCHEMA["timestamp"].dataType, StringType)
    assert isinstance(EVENT_SCHEMA["status"].dataType, StringType)


def test_event_schema_has_expected_location_fields():
    location_schema = EVENT_SCHEMA["location"].dataType

    assert isinstance(location_schema, StructType)
    assert location_schema.fieldNames() == ["lat", "lon"]
    assert all(isinstance(field.dataType, DoubleType) for field in location_schema.fields)
    assert all(not field.nullable for field in location_schema.fields)


def test_event_schema_has_nullable_measurement_values():
    measurements_schema = EVENT_SCHEMA["measurements"].dataType

    assert isinstance(measurements_schema, StructType)
    assert measurements_schema.fieldNames() == [
        "pm2_5",
        "pm10",
        "no2",
        "o3",
        "temperature",
        "humidity",
    ]
    assert all(isinstance(field.dataType, DoubleType) for field in measurements_schema.fields)
    assert all(field.nullable for field in measurements_schema.fields)
