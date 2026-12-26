from pathlib import Path
from collections.abc import Iterable

import pyarrow as pa
import pyarrow.parquet as pq


# Schema for successfully validated and transformed transactions.
TRANSACTION_SCHEMA = pa.schema([
    pa.field("source_row_number", pa.int64()),
    pa.field("timestamp", pa.timestamp("us")),
    pa.field("from_bank", pa.string()),
    pa.field("from_account", pa.string()),
    pa.field("to_bank", pa.string()),
    pa.field("to_account", pa.string()),
    pa.field("amount_received", pa.decimal128(18, 2)),
    pa.field("receiving_currency", pa.string()),
    pa.field("amount_paid", pa.decimal128(18, 2)),
    pa.field("payment_currency", pa.string()),
    pa.field("payment_format", pa.string()),
    pa.field("is_laundering", pa.int8()),
])


# Schema for rejected transactions.
# Original values remain strings so we preserve the source data.
REJECTED_SCHEMA = pa.schema([
    pa.field("source_row_number", pa.int64()),
    pa.field("timestamp", pa.string()),
    pa.field("from_bank", pa.string()),
    pa.field("from_account", pa.string()),
    pa.field("to_bank", pa.string()),
    pa.field("to_account", pa.string()),
    pa.field("amount_received", pa.string()),
    pa.field("receiving_currency", pa.string()),
    pa.field("amount_paid", pa.string()),
    pa.field("payment_currency", pa.string()),
    pa.field("payment_format", pa.string()),
    pa.field("is_laundering", pa.string()),
    pa.field("rejection_reason", pa.string()),
])


def write_parquet(
    records: Iterable[dict[str, object]],
    output_path: Path,
    schema: pa.Schema = TRANSACTION_SCHEMA,
    batch_size: int = 10_000,
) -> int:

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero.")

    output_path.parent.mkdir(parents=True, exist_ok=True)

    records_written = 0

    with pq.ParquetWriter(
        output_path,
        schema,
        compression="snappy",
    ) as writer:

        batch = []

        for record in records:
            batch.append(record)

            if len(batch) >= batch_size:
                table = pa.Table.from_pylist(
                    batch,
                    schema=schema,
                )

                writer.write_table(table)

                records_written += len(batch)
                batch.clear()

        if batch:
            table = pa.Table.from_pylist(
                batch,
                schema=schema,
            )

            writer.write_table(table)
            records_written += len(batch)

    return records_written
