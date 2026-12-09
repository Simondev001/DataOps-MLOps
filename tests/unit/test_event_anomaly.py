import pandas as pd
import pytest

from src.streaming.event_anomaly import (
    MeasurementThreshold,
    detect_event_anomalies,
)
from src.streaming.event_schema import MEASUREMENT_FIELDS


def _event(
    *,
    sensor_id="CAP_001",
    timestamp="2026-01-01T12:00:00Z",
    pm2_5=25.0,
    temperature=20.0,
    humidity=50.0,
    topic=None,
    partition=None,
    offset=None,
):
    row = {
        "sensor_id": sensor_id,
        "timestamp": timestamp,
        "pm2_5": pm2_5,
        "pm10": 30.0,
        "no2": 10.0,
        "o3": 15.0,
        "temperature": temperature,
        "humidity": humidity,
    }
    if topic is not None:
        row.update(topic=topic, partition=partition, offset=offset)
    return row


def _configured_rules():
    return {
        "pm2_5": MeasurementThreshold(upper_bound=50.0, upper_severity="high"),
        "temperature": MeasurementThreshold(
            lower_bound=0.0,
            lower_severity="medium",
            upper_bound=40.0,
            upper_severity="critical",
        ),
    }


def test_detect_event_anomalies_returns_empty_for_normal_measurements():
    events = pd.DataFrame([_event()])

    anomalies = detect_event_anomalies(events, _configured_rules())

    assert anomalies.empty
    assert list(anomalies.columns) == [
        "sensor_id",
        "timestamp",
        "measurement",
        "value",
        "anomaly_type",
        "severity",
        "rule_code",
        "description",
    ]


def test_detect_event_anomalies_reports_high_values_with_context():
    events = pd.DataFrame([_event(sensor_id="CAP_007", pm2_5=51.0)])

    rows = detect_event_anomalies(events, _configured_rules()).to_dict(
        orient="records"
    )

    assert rows == [
        {
            "sensor_id": "CAP_007",
            "timestamp": "2026-01-01T12:00:00Z",
            "measurement": "pm2_5",
            "value": 51.0,
            "anomaly_type": "above_upper_bound",
            "severity": "high",
            "rule_code": "pm2_5_above_upper_bound",
            "description": "pm2_5 above configured upper bound 50.0",
        }
    ]


def test_detect_event_anomalies_preserves_kafka_source_identity():
    events = pd.DataFrame(
        [_event(pm2_5=51.0, topic="raw_data", partition=2, offset=41)]
    )

    row = detect_event_anomalies(events, _configured_rules()).iloc[0]

    assert row["source_topic"] == "raw_data"
    assert row["source_partition"] == 2
    assert row["source_offset"] == 41


def test_detect_event_anomalies_reports_low_and_multiple_measurements():
    events = pd.DataFrame([_event(pm2_5=51.0, temperature=-1.0)])

    rows = detect_event_anomalies(events, _configured_rules()).to_dict(
        orient="records"
    )

    assert {
        (row["measurement"], row["anomaly_type"], row["severity"], row["value"])
        for row in rows
    } == {
        ("pm2_5", "above_upper_bound", "high", 51.0),
        ("temperature", "below_lower_bound", "medium", -1.0),
    }


def test_detect_event_anomalies_skips_null_measurements_and_uses_exclusive_bounds():
    events = pd.DataFrame(
        [
            _event(pm2_5=None, temperature=None),
            _event(pm2_5=50.0, temperature=0.0),
            _event(pm2_5=25.0, temperature=40.0),
        ]
    )

    assert detect_event_anomalies(events, _configured_rules()).empty


def test_detect_event_anomalies_empty_rules_returns_stable_schema():
    events = pd.DataFrame([_event()])

    anomalies = detect_event_anomalies(events, {})

    assert anomalies.empty
    assert list(anomalies.columns) == [
        "sensor_id",
        "timestamp",
        "measurement",
        "value",
        "anomaly_type",
        "severity",
        "rule_code",
        "description",
    ]


def test_detect_event_anomalies_rejects_incomplete_or_incorrect_inputs():
    with pytest.raises(TypeError, match="Pandas DataFrame"):
        detect_event_anomalies(None, {})
    with pytest.raises(ValueError, match="missing columns"):
        detect_event_anomalies(pd.DataFrame([{"sensor_id": "CAP_001"}]), {})
    with pytest.raises(TypeError, match="must be numeric"):
        detect_event_anomalies(
            pd.DataFrame([_event(pm2_5="20")]),
            {"pm2_5": MeasurementThreshold(upper_bound=50, upper_severity="high")},
        )
    with pytest.raises(TypeError, match="mapping"):
        detect_event_anomalies(pd.DataFrame([_event()]), None)
    with pytest.raises(ValueError, match="all Kafka source identity"):
        detect_event_anomalies(
            pd.DataFrame([{**_event(), "topic": "raw_data"}]),
            {},
        )


def test_measurement_threshold_configuration_is_validated():
    with pytest.raises(ValueError, match="less than"):
        MeasurementThreshold(lower_bound=10.0, upper_bound=10.0)
    with pytest.raises(ValueError, match="finite"):
        MeasurementThreshold(upper_bound=float("inf"), upper_severity="high")
    with pytest.raises(ValueError, match="severity"):
        MeasurementThreshold(upper_bound=50.0, upper_severity="urgent")
    with pytest.raises(ValueError, match="lower_bound must be finite"):
        MeasurementThreshold(lower_bound=10**1000, lower_severity="low")
    with pytest.raises(ValueError, match="upper_bound must be finite"):
        MeasurementThreshold(upper_bound=10**1000, upper_severity="high")
    MeasurementThreshold(upper_bound=50, upper_severity="high")
    MeasurementThreshold(upper_bound=50.5, upper_severity="high")
