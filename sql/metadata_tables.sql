CREATE TABLE IF NOT EXISTS aml.pipeline_runs (
    run_id UUID PRIMARY KEY,

    status VARCHAR(20) NOT NULL
        CHECK (status IN ('running', 'success', 'failed')),

    input_file TEXT NOT NULL,
    output_location TEXT,

    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,

    duration_seconds NUMERIC,

    records_extracted BIGINT NOT NULL DEFAULT 0,
    records_validated BIGINT NOT NULL DEFAULT 0,
    records_rejected BIGINT NOT NULL DEFAULT 0,
    records_loaded_processed BIGINT NOT NULL DEFAULT 0,
    records_loaded_rejected BIGINT NOT NULL DEFAULT 0,

    error_type TEXT,
    error_message TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_heartbeat_at TIMESTAMPTZ
);
