CREATE TABLE IF NOT EXISTS raw.transactions (
    raw_transaction_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    source_file_id BIGINT NOT NULL,
    batch_id BIGINT NOT NULL,
    source_row_number BIGINT NOT NULL,

    timestamp TEXT NOT NULL,
    from_bank TEXT NOT NULL,
    from_account TEXT NOT NULL,
    to_bank TEXT NOT NULL,
    to_account TEXT NOT NULL,
    amount_received TEXT NOT NULL,
    receiving_currency TEXT NOT NULL,
    amount_paid TEXT NOT NULL,
    payment_currency TEXT NOT NULL,
    payment_format TEXT NOT NULL,
    is_laundering TEXT NOT NULL,

    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT unique_batch_source_row
        UNIQUE (batch_id, source_row_number)
);
