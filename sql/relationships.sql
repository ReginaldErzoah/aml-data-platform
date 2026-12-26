-- Connect raw transactions to metadata

ALTER TABLE raw.transactions
ADD CONSTRAINT fk_raw_source_file
FOREIGN KEY (source_file_id)
REFERENCES metadata.source_files(source_file_id);

ALTER TABLE raw.transactions
ADD CONSTRAINT fk_raw_batch
FOREIGN KEY (batch_id)
REFERENCES metadata.ingestion_batches(batch_id);


-- Connect processed transactions to raw transactions

ALTER TABLE processed.transactions
ADD CONSTRAINT fk_processed_raw_transaction
FOREIGN KEY (raw_transaction_id)
REFERENCES raw.transactions(raw_transaction_id);


-- Connect processed transactions to metadata

ALTER TABLE processed.transactions
ADD CONSTRAINT fk_processed_source_file
FOREIGN KEY (source_file_id)
REFERENCES metadata.source_files(source_file_id);

ALTER TABLE processed.transactions
ADD CONSTRAINT fk_processed_batch
FOREIGN KEY (batch_id)
REFERENCES metadata.ingestion_batches(batch_id);
