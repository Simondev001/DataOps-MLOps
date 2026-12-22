-- Migration additive. À appliquer à la base de qualité de l’air.
CREATE TABLE IF NOT EXISTS daily_air_quality_aggregates (
    aggregate_date DATE NOT NULL,
    sensor_id TEXT NOT NULL REFERENCES sensors(sensor_id),
    pm2_5_avg DOUBLE PRECISION,
    pm2_5_min DOUBLE PRECISION,
    pm2_5_max DOUBLE PRECISION,
    pm10_avg DOUBLE PRECISION,
    pm10_min DOUBLE PRECISION,
    pm10_max DOUBLE PRECISION,
    no2_avg DOUBLE PRECISION,
    o3_avg DOUBLE PRECISION,
    temperature_avg DOUBLE PRECISION,
    humidity_avg DOUBLE PRECISION,
    measurement_count BIGINT NOT NULL CHECK (measurement_count > 0),
    anomaly_count BIGINT NOT NULL CHECK (anomaly_count >= 0),
    calculated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (aggregate_date, sensor_id)
);
