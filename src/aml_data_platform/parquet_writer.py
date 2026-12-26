from pathlib import Path
from collections.abc import Iterable
import tempfile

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



def write_transaction_outputs(
    records: Iterable[
        tuple[
            dict[str, object] | None,
            dict[str, object] | None,
        ]
    ],
    processed_path: Path,
    rejected_path: Path,
    batch_size: int = 10_000,
) -> tuple[int, int]:

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero.")

    processed_path.parent.mkdir(parents=True, exist_ok=True)
    rejected_path.parent.mkdir(parents=True, exist_ok=True)

    processed_written = 0
    rejected_written = 0

    processed_batch = []
    rejected_batch = []

    # Create temporary files in the same directories as the outputs.
    temporary_paths = []

    try:
        for output_path in (processed_path, rejected_path):
            with tempfile.NamedTemporaryFile(
                dir=output_path.parent,
                suffix=".tmp",
                delete=False,
            ) as temporary_file:
                temporary_paths.append(Path(temporary_file.name))

        processed_temp, rejected_temp = temporary_paths

        with (
            pq.ParquetWriter(
                processed_temp,
                TRANSACTION_SCHEMA,
                compression="snappy",
            ) as processed_writer,
            pq.ParquetWriter(
                rejected_temp,
                REJECTED_SCHEMA,
                compression="snappy",
            ) as rejected_writer,
        ):

            for processed_record, rejected_record in records:

                if processed_record is not None:
                    processed_batch.append(processed_record)

                if rejected_record is not None:
                    rejected_batch.append(rejected_record)

                if len(processed_batch) >= batch_size:
                    table = pa.Table.from_pylist(
                        processed_batch,
                        schema=TRANSACTION_SCHEMA,
                    )

                    processed_writer.write_table(table)
                    processed_written += len(processed_batch)
                    processed_batch.clear()

                if len(rejected_batch) >= batch_size:
                    table = pa.Table.from_pylist(
                        rejected_batch,
                        schema=REJECTED_SCHEMA,
                    )

                    rejected_writer.write_table(table)
                    rejected_written += len(rejected_batch)
                    rejected_batch.clear()

            if processed_batch:
                table = pa.Table.from_pylist(
                    processed_batch,
                    schema=TRANSACTION_SCHEMA,
                )

                processed_writer.write_table(table)
                processed_written += len(processed_batch)

            if rejected_batch:
                table = pa.Table.from_pylist(
                    rejected_batch,
                    schema=REJECTED_SCHEMA,
                )

                rejected_writer.write_table(table)
                rejected_written += len(rejected_batch)

        # Both temporary files are now closed successfully.
        # Replace the final outputs.
        processed_temp.replace(processed_path)
        rejected_temp.replace(rejected_path)

    except Exception:
        # Remove temporary files if processing or writing fails.
        for temporary_path in temporary_paths:
            temporary_path.unlink(missing_ok=True)

        raise

    return processed_written, rejected_written
