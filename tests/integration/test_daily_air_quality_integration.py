"""Run against the opt-in dataops_test PostgreSQL database in an isolated schema."""

import os
import uuid
from datetime import date
from pathlib import Path

import pytest

if not os.getenv("DATAOPS_TEST_POSTGRES_HOST") or not os.getenv(
    "DATAOPS_TEST_POSTGRES_PASSWORD"
):
    pytest.skip("PostgreSQL integration database not configured", allow_module_level=True)

psycopg = pytest.importorskip("psycopg")
from psycopg import sql
from src.batch import daily_air_quality as batch


@pytest.fixture
def database(monkeypatch):
    dbname = os.getenv("DATAOPS_TEST_POSTGRES_DB", "dataops_test")
    if dbname != "dataops_test":
        pytest.fail("Integration tests require dataops_test")
    kwargs = dict(
        host=os.environ["DATAOPS_TEST_POSTGRES_HOST"],
        port=int(os.getenv("DATAOPS_TEST_POSTGRES_PORT", "5433")),
        dbname=dbname,
        user=os.getenv("DATAOPS_TEST_POSTGRES_USER", "dataops"),
        password=os.environ["DATAOPS_TEST_POSTGRES_PASSWORD"],
        connect_timeout=5,
    )
    schema = "daily_test_" + uuid.uuid4().hex
    with psycopg.connect(**kwargs, autocommit=True) as admin:
        assert admin.execute("SELECT current_database()").fetchone()[0] == "dataops_test"
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            def connect():
                return psycopg.connect(**kwargs, options=f"-c search_path={schema}")

            with connect() as connection:
                connection.execute("""
                    CREATE TABLE sensors (sensor_id TEXT PRIMARY KEY);
                    CREATE TABLE air_quality_measurements (
                        measurement_id BIGINT PRIMARY KEY, sensor_id TEXT REFERENCES sensors,
                        measured_at TIMESTAMPTZ NOT NULL, pm2_5 DOUBLE PRECISION,
                        pm10 DOUBLE PRECISION, no2 DOUBLE PRECISION, o3 DOUBLE PRECISION,
                        temperature DOUBLE PRECISION, humidity DOUBLE PRECISION,
                        ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    CREATE TABLE anomalies (
                        anomaly_id BIGINT PRIMARY KEY, measurement_id BIGINT
                        REFERENCES air_quality_measurements
                    );
                """)
                migration = Path("sql/daily_air_quality_aggregates.sql").read_text(encoding="utf-8")
                connection.execute(migration)
                connection.execute(Path("sql/data_catalogue.sql").read_text(encoding="utf-8"))
                connection.execute(Path("sql/data12_governance.sql").read_text(encoding="utf-8"))
                connection.execute("""
                    INSERT INTO sensors VALUES ('s1'), ('s2');
                    INSERT INTO air_quality_measurements VALUES
                      (1,'s1','2026-01-01 00:00:00+00',10,20,2,4,18,40),
                      (2,'s1','2026-01-01 23:59:59+00',30,40,4,8,22,60),
                      (3,'s2','2026-01-02 00:00:00+00',50,60,6,10,24,70);
                    INSERT INTO anomalies VALUES (1,1), (2,1);
                """)
            monkeypatch.setattr(batch, "_connect", lambda settings: connect())
            yield connect
        finally:
            admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_aggregation_rerun_late_data_and_raw_preservation(database):
    day = date(2026, 1, 1)
    assert batch.aggregate_day(day) == 1
    assert batch.aggregate_day(day) == 1
    assert batch.aggregate_day(date(2025, 12, 31)) == 0
    with database() as connection:
        row = connection.execute("""
            SELECT pm2_5_avg, pm2_5_min, pm2_5_max, pm10_avg, pm10_min,
                   pm10_max, no2_avg, o3_avg, temperature_avg, humidity_avg,
                   measurement_count, anomaly_count FROM daily_air_quality_aggregates
        """).fetchall()
        assert row == [(20, 10, 30, 30, 20, 40, 3, 6, 20, 50, 2, 2)]
        assert connection.execute("SELECT count(*) FROM air_quality_measurements").fetchone()[0] == 3
        assert connection.execute("SELECT count(*) FROM anomalies").fetchone()[0] == 2
        connection.execute("""
            INSERT INTO air_quality_measurements VALUES
              (4,'s1','2026-01-01 12:00:00+00',50,60,6,10,24,70)
        """)
    assert batch.aggregate_day(day) == 1
    with database() as connection:
        assert connection.execute("""
            SELECT pm2_5_avg, measurement_count, anomaly_count
            FROM daily_air_quality_aggregates
        """).fetchone() == (30, 3, 2)


def test_failed_insert_rolls_back_replacement(database):
    day = date(2026, 1, 1)
    batch.aggregate_day(day)
    with database() as connection:
        connection.execute("ALTER TABLE daily_air_quality_aggregates ADD CHECK (pm2_5_avg < 0) NOT VALID")
    with pytest.raises(psycopg.errors.CheckViolation):
        batch.aggregate_day(day)
    with database() as connection:
        assert connection.execute("SELECT measurement_count FROM daily_air_quality_aggregates").fetchone() == (2,)


def test_readiness_and_backfill_share_daily_results(database, monkeypatch):
    from src.batch import airflow_tasks

    monkeypatch.setattr(airflow_tasks, "_postgres_settings", lambda: None)
    monkeypatch.setattr(airflow_tasks, "_connect", lambda settings: database())
    assert airflow_tasks.measurements_available("2026-01-01")
    assert not airflow_tasks.measurements_available("2025-12-01")
    batch.aggregate_day(date(2026, 1, 1))
    with database() as connection:
        expected = connection.execute("""
            SELECT aggregate_date, sensor_id, pm2_5_avg, measurement_count, anomaly_count
            FROM daily_air_quality_aggregates
        """).fetchall()
    assert airflow_tasks.aggregate_backfill_day("2026-01-01") == 1
    assert airflow_tasks.aggregate_backfill_day("2026-01-02") == 1
    with database() as connection:
        actual = connection.execute("""
            SELECT aggregate_date, sensor_id, pm2_5_avg, measurement_count, anomaly_count
            FROM daily_air_quality_aggregates WHERE aggregate_date = '2026-01-01'
        """).fetchall()
        assert actual == expected
        assert connection.execute("SELECT count(*) FROM daily_air_quality_aggregates").fetchone() == (2,)


def test_catalogue_lineage_and_monitoring_persist(database, monkeypatch):
    from datetime import datetime, timezone
    from src.governance import catalogue, monitoring

    monkeypatch.setattr(catalogue, "connect", database)
    monkeypatch.setattr(monitoring, "connect", database)
    with database() as connection:
        connection.execute("ALTER TABLE air_quality_measurements ADD COLUMN source_topic TEXT")
        connection.execute("UPDATE air_quality_measurements SET source_topic='raw_data'")
    catalogue.sync_postgres()
    catalogue.sync_postgres()
    batch.aggregate_day(date(2026, 1, 1), lineage_context={"dag_id": "test", "run_id": "run1"})
    end = datetime(2026, 1, 3, tzinfo=timezone.utc)
    monitoring.save_result("1", "model-run", end, "insufficient", {"reason": "test"})
    monitoring.save_result("1", "model-run", end, "insufficient", {"reason": "updated"})
    with database() as connection:
        assert connection.execute("SELECT count(*) FROM data_catalogue_objects WHERE object_name='air_quality_measurements'").fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM data_lineage_edges WHERE process='daily_aggregation'").fetchone()[0] == 1
        assert connection.execute("SELECT count(*) FROM data_lineage_edges WHERE process='streaming'").fetchone()[0] == 1
        assert connection.execute("SELECT results->>'reason' FROM model_monitoring_results").fetchone()[0] == 'updated'
