CREATE TABLE IF NOT EXISTS metadata.source_files (
    source_file_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    file_name TEXT NOT NULL,
    file_format TEXT NOT NULL,
    file_size_bytes BIGINT NOT NULL,
    checksum TEXT NOT NULL UNIQUE,

    source_name TEXT NOT NULL,

    received_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT positive_file_size
        CHECK (file_size_bytes > 0)
);


CREATE TABLE IF NOT EXISTS metadata.ingestion_batches (
    batch_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    source_file_id BIGINT NOT NULL
        REFERENCES metadata.source_files(source_file_id),

    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,

    status TEXT NOT NULL DEFAULT 'running',

    records_extracted BIGINT NOT NULL DEFAULT 0,
    records_loaded_raw BIGINT NOT NULL DEFAULT 0,
    records_validated BIGINT NOT NULL DEFAULT 0,
    records_rejected BIGINT NOT NULL DEFAULT 0,
    records_loaded_processed BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT valid_batch_status
        CHECK (status IN ('running', 'completed', 'failed')),

    CONSTRAINT valid_batch_counts
        CHECK (
            records_extracted >= 0
            AND records_loaded_raw >= 0
            AND records_validated >= 0
            AND records_rejected >= 0
            AND records_loaded_processed >= 0
        )
);


CREATE TABLE IF NOT EXISTS metadata.pipeline_runs (
    run_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    batch_id BIGINT NOT NULL
        REFERENCES metadata.ingestion_batches(batch_id),

    pipeline_name TEXT NOT NULL,
    pipeline_version TEXT,

    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,

    status TEXT NOT NULL DEFAULT 'running',
    error_message TEXT,

    CONSTRAINT valid_run_status
        CHECK (status IN ('running', 'completed', 'failed'))
);
