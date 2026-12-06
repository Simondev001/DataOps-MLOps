-- Add Kafka source identity and sensor observation ordering to existing databases.
-- Existing measurements keep NULL source identity; new application writes must
-- provide all three Kafka identity columns.

ALTER TABLE sensors
    ADD COLUMN IF NOT EXISTS last_observed_at TIMESTAMPTZ;

ALTER TABLE air_quality_measurements
    ADD COLUMN IF NOT EXISTS source_topic TEXT,
    ADD COLUMN IF NOT EXISTS source_partition INTEGER,
    ADD COLUMN IF NOT EXISTS source_offset BIGINT;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'ck_measurements_source_identity_complete'
          AND conrelid = 'air_quality_measurements'::regclass
    ) THEN
        ALTER TABLE air_quality_measurements
            ADD CONSTRAINT ck_measurements_source_identity_complete CHECK (
                (source_topic IS NULL AND source_partition IS NULL AND source_offset IS NULL)
                OR
                (source_topic IS NOT NULL AND source_topic <> ''
                    AND source_partition IS NOT NULL AND source_partition >= 0
                    AND source_offset IS NOT NULL AND source_offset >= 0)
            ) NOT VALID;
    END IF;
END $$;

ALTER TABLE air_quality_measurements
    VALIDATE CONSTRAINT ck_measurements_source_identity_complete;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'uq_measurements_source_identity'
          AND conrelid = 'air_quality_measurements'::regclass
    ) THEN
        ALTER TABLE air_quality_measurements
            ADD CONSTRAINT uq_measurements_source_identity
            UNIQUE (source_topic, source_partition, source_offset);
    END IF;
END $$;
