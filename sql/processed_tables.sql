CREATE TABLE IF NOT EXISTS processed.transactions (
    processed_transaction_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    raw_transaction_id BIGINT NOT NULL UNIQUE,

    source_file_id BIGINT NOT NULL,
    batch_id BIGINT NOT NULL,
    source_row_number BIGINT NOT NULL,

    timestamp TIMESTAMP NOT NULL,
    from_bank TEXT NOT NULL,
    from_account TEXT NOT NULL,
    to_bank TEXT NOT NULL,
    to_account TEXT NOT NULL,
    amount_received NUMERIC NOT NULL,
    receiving_currency TEXT NOT NULL,
    amount_paid NUMERIC NOT NULL,
    payment_currency TEXT NOT NULL,
    payment_format TEXT NOT NULL,
    is_laundering SMALLINT NOT NULL,

    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT valid_laundering_label
        CHECK (is_laundering IN (0, 1)),

    CONSTRAINT unique_processed_batch_source_row
        UNIQUE (batch_id, source_row_number)
);
