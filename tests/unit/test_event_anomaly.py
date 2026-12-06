import os
import sys

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src.streaming.event_anomaly import (
    MeasurementThreshold,
    detect_event_anomalies,
)


@pytest.fixture(scope="module")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .appName("event-anomaly-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def _schema():
    return StructType(
        [
            StructField("sensor_id", StringType(), nullable=False),
            StructField("timestamp", StringType(), nullable=False),
            StructField("pm2_5", DoubleType(), nullable=True),
            StructField("pm10", DoubleType(), nullable=True),
            StructField("no2", DoubleType(), nullable=True),
            StructField("o3", DoubleType(), nullable=True),
            StructField("temperature", DoubleType(), nullable=True),
            StructField("humidity", DoubleType(), nullable=True),
        ]
    )


def _event(
    *,
    sensor_id="CAP_001",
    timestamp="2026-01-01T12:00:00Z",
    pm2_5=25.0,
    temperature=20.0,
    humidity=50.0,
):
    return (
        sensor_id,
        timestamp,
        pm2_5,
        30.0,
        10.0,
        15.0,
        temperature,
        humidity,
    )


def _configured_rules():
    # Synthetic values for deterministic unit tests; these are not standards.
    return {
        "pm2_5": MeasurementThreshold(upper_bound=50.0, upper_severity="high"),
        "temperature": MeasurementThreshold(
            lower_bound=0.0,
            lower_severity="medium",
            upper_bound=40.0,
            upper_severity="critical",
        ),
    }


def test_detect_event_anomalies_returns_empty_for_normal_measurements(spark):
    events = spark.createDataFrame([_event()], schema=_schema())

    anomalies = detect_event_anomalies(events, _configured_rules())

    assert anomalies.collect() == []
    assert anomalies.columns == [
        "sensor_id",
        "timestamp",
        "measurement",
        "value",
        "anomaly_type",
        "severity",
        "rule_code",
        "description",
    ]


def test_detect_event_anomalies_reports_high_values_with_context(spark):
    events = spark.createDataFrame(
        [_event(sensor_id="CAP_007", pm2_5=51.0)], schema=_schema()
    )

    rows = detect_event_anomalies(events, _configured_rules()).collect()

    assert len(rows) == 1
    row = rows[0]
    assert row.sensor_id == "CAP_007"
    assert row.timestamp == "2026-01-01T12:00:00Z"
    assert row.measurement == "pm2_5"
    assert row.value == 51.0
    assert row.anomaly_type == "above_upper_bound"
    assert row.severity == "high"
    assert row.rule_code == "pm2_5_above_upper_bound"


def test_detect_event_anomalies_preserves_kafka_identity_for_postgres(spark):
    schema = StructType(
        [
            *_schema().fields,
            StructField("topic", StringType(), nullable=False),
            StructField("partition", IntegerType(), nullable=False),
            StructField("offset", LongType(), nullable=False),
        ]
    )
    event = (*_event(pm2_5=51.0), "raw_data", 2, 41)
    events = spark.createDataFrame([event], schema=schema)

    row = detect_event_anomalies(events, _configured_rules()).first()

    assert row.source_topic == "raw_data"
    assert row.source_partition == 2
    assert row.source_offset == 41
    assert row.rule_code == "pm2_5_above_upper_bound"


def test_detect_event_anomalies_reports_low_and_multiple_measurements(spark):
    events = spark.createDataFrame(
        [_event(pm2_5=51.0, temperature=-1.0)], schema=_schema()
    )

    rows = detect_event_anomalies(events, _configured_rules()).collect()

    assert {
        (row.measurement, row.anomaly_type, row.severity, row.value)
        for row in rows
    } == {
        ("pm2_5", "above_upper_bound", "high", 51.0),
        ("temperature", "below_lower_bound", "medium", -1.0),
    }


def test_detect_event_anomalies_skips_null_measurements(spark):
    events = spark.createDataFrame(
        [_event(pm2_5=None, temperature=None)], schema=_schema()
    )

    assert detect_event_anomalies(events, _configured_rules()).collect() == []


def test_detect_event_anomalies_bounds_are_exclusive(spark):
    events = spark.createDataFrame(
        [
            _event(pm2_5=50.0, temperature=0.0),
            _event(pm2_5=25.0, temperature=40.0),
        ],
        schema=_schema(),
    )

    assert detect_event_anomalies(events, _configured_rules()).collect() == []


def test_detect_event_anomalies_empty_rules_return_stable_empty_schema(spark):
    events = spark.createDataFrame([_event()], schema=_schema())

    anomalies = detect_event_anomalies(events, {})

    assert anomalies.collect() == []
    assert anomalies.schema.fieldNames() == [
        "sensor_id",
        "timestamp",
        "measurement",
        "value",
        "anomaly_type",
        "severity",
        "rule_code",
        "description",
    ]


def test_detect_event_anomalies_rejects_incomplete_or_incorrect_inputs(spark):
    incomplete = spark.createDataFrame(
        [("CAP_001", "2026-01-01T12:00:00Z")],
        ["sensor_id", "timestamp"],
    )
    incorrect_measurement_type = spark.createDataFrame(
        [("CAP_001", "2026-01-01T12:00:00Z", "20", 30.0, 10.0, 15.0, 20.0, 50.0)],
        StructType(
            [
                StructField("sensor_id", StringType()),
                StructField("timestamp", StringType()),
                StructField("pm2_5", StringType()),
                StructField("pm10", DoubleType()),
                StructField("no2", DoubleType()),
                StructField("o3", DoubleType()),
                StructField("temperature", DoubleType()),
                StructField("humidity", DoubleType()),
            ]
        ),
    )

    with pytest.raises(TypeError, match="DataFrame"):
        detect_event_anomalies(None, {})
    with pytest.raises(ValueError, match="missing columns"):
        detect_event_anomalies(incomplete, {})
    with pytest.raises(TypeError, match="must be numeric"):
        detect_event_anomalies(
            incorrect_measurement_type,
            {"pm2_5": MeasurementThreshold(upper_bound=50.0, upper_severity="high")},
        )
    with pytest.raises(TypeError, match="mapping"):
        detect_event_anomalies(
            spark.createDataFrame([_event()], schema=_schema()),
            None,
        )


def test_measurement_threshold_configuration_is_validated(spark):
    with pytest.raises(ValueError, match="less than"):
        MeasurementThreshold(lower_bound=10.0, upper_bound=10.0)
    with pytest.raises(ValueError, match="finite"):
        MeasurementThreshold(upper_bound=float("inf"), upper_severity="high")
    with pytest.raises(ValueError, match="severity"):
        MeasurementThreshold(upper_bound=50.0, upper_severity="urgent")
    events = spark.createDataFrame([_event()], schema=_schema())
    with pytest.raises(ValueError, match="unknown measurements"):
        detect_event_anomalies(events, {"pressure": MeasurementThreshold()})


def test_measurement_threshold_rejects_integer_overflow():
    for bound_name, severity_name in (
        ("lower_bound", "lower_severity"),
        ("upper_bound", "upper_severity"),
    ):
        with pytest.raises(ValueError, match=f"{bound_name} must be finite"):
            MeasurementThreshold(
                **{bound_name: 10**1000, severity_name: "high"}
            )


@pytest.mark.parametrize("upper_bound", [50, 50.5])
def test_measurement_threshold_accepts_normal_integer_and_float_bounds(upper_bound):
    MeasurementThreshold(upper_bound=upper_bound, upper_severity="high")
