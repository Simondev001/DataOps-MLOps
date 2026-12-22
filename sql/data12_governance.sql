-- Apply after data_catalogue.sql and daily_air_quality_aggregates.sql.
ALTER TABLE data_catalogue_objects
    DROP CONSTRAINT IF EXISTS data_catalogue_objects_object_type_check;
ALTER TABLE data_catalogue_objects
    ADD CONSTRAINT data_catalogue_objects_object_type_check CHECK (
        object_type IN ('postgres_table', 'kafka_topic', 'airflow_dag',
                        'mlflow_run', 'mlflow_version')
    );
ALTER TABLE data_catalogue_objects
    ADD COLUMN IF NOT EXISTS metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS synced_at TIMESTAMPTZ;

CREATE TABLE IF NOT EXISTS data_lineage_edges (
    source TEXT NOT NULL,
    target TEXT NOT NULL,
    process TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source, target, process, execution_id)
);

CREATE TABLE IF NOT EXISTS model_monitoring_results (
    model_name TEXT NOT NULL,
    model_version TEXT NOT NULL,
    run_id TEXT NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('ok', 'alert', 'insufficient')),
    results JSONB NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (model_name, model_version, window_end)
);
