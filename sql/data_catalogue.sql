CREATE TABLE IF NOT EXISTS data_catalogue_objects (
    object_type TEXT NOT NULL
        CHECK (object_type IN ('postgres_table', 'kafka_topic')),
    object_name TEXT NOT NULL,
    source_name TEXT NOT NULL,
    description TEXT NOT NULL,
    owner_name TEXT NOT NULL,
    update_frequency TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (object_type, object_name)
);

CREATE TABLE IF NOT EXISTS data_catalogue_fields (
    object_type TEXT NOT NULL,
    object_name TEXT NOT NULL,
    field_name TEXT NOT NULL,
    data_type TEXT NOT NULL,
    unit TEXT,
    description TEXT NOT NULL,
    is_nullable BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (object_type, object_name, field_name),
    FOREIGN KEY (object_type, object_name)
        REFERENCES data_catalogue_objects (object_type, object_name)
        ON DELETE CASCADE
);

CREATE OR REPLACE FUNCTION update_data_catalogue_timestamp()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER trg_data_catalogue_objects_updated_at
BEFORE UPDATE ON data_catalogue_objects
FOR EACH ROW
EXECUTE FUNCTION update_data_catalogue_timestamp();

CREATE OR REPLACE TRIGGER trg_data_catalogue_fields_updated_at
BEFORE UPDATE ON data_catalogue_fields
FOR EACH ROW
EXECUTE FUNCTION update_data_catalogue_timestamp();