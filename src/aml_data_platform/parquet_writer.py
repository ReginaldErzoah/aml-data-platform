from pathlib import Path
from collections.abc import Iterable

import pyarrow as pa
import pyarrow.parquet as pq

TRANSACTION_SCHEMA = pa.schema([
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


def write_parquet(
    records: Iterable[dict[str, object]],
    output_path: Path,
    batch_size: int = 10_000,
) -> int:

    records_written = 0

    with pq.ParquetWriter(
        output_path,
        TRANSACTION_SCHEMA,
        compression="snappy",
    ) as writer:

        batch = []

        for record in records:
            batch.append(record)

            if len(batch) >= batch_size:
                table = pa.Table.from_pylist(
                    batch,
                    schema=TRANSACTION_SCHEMA,
                )

                writer.write_table(table)

                records_written += len(batch)
                batch.clear()

        if batch:
            table = pa.Table.from_pylist(
                batch,
                schema=TRANSACTION_SCHEMA,
            )

            writer.write_table(table)
            records_written += len(batch)

    return records_written