from collections.abc import Iterable
from pathlib import Path
import json
import os
import shutil
import tempfile
import uuid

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
    output_root: Path,
    batch_size: int = 10_000,
) -> tuple[int, int, Path]:

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero.")

    output_root.mkdir(parents=True, exist_ok=True)

    processed_written = 0
    rejected_written = 0

    processed_batch = []
    rejected_batch = []

    run_id = uuid.uuid4().hex

    # Create a temporary directory inside output_root.
    # This keeps staging and final outputs on the same filesystem.
    staging_dir = Path(
        tempfile.mkdtemp(
            prefix=".staging-",
            dir=output_root,
        )
    )

    final_run_dir = output_root / run_id
    manifest_temp = None

    try:
        processed_temp = staging_dir / "transactions.parquet"
        rejected_temp = staging_dir / "rejected_transactions.parquet"

        # Write both Parquet files in the staging directory.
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

                # Write processed records in batches.
                if len(processed_batch) >= batch_size:
                    table = pa.Table.from_pylist(
                        processed_batch,
                        schema=TRANSACTION_SCHEMA,
                    )

                    processed_writer.write_table(table)
                    processed_written += len(processed_batch)
                    processed_batch.clear()

                # Write rejected records in batches.
                if len(rejected_batch) >= batch_size:
                    table = pa.Table.from_pylist(
                        rejected_batch,
                        schema=REJECTED_SCHEMA,
                    )

                    rejected_writer.write_table(table)
                    rejected_written += len(rejected_batch)
                    rejected_batch.clear()

            # Write remaining processed records.
            if processed_batch:
                table = pa.Table.from_pylist(
                    processed_batch,
                    schema=TRANSACTION_SCHEMA,
                )

                processed_writer.write_table(table)
                processed_written += len(processed_batch)

            # Write remaining rejected records.
            if rejected_batch:
                table = pa.Table.from_pylist(
                    rejected_batch,
                    schema=REJECTED_SCHEMA,
                )

                rejected_writer.write_table(table)
                rejected_written += len(rejected_batch)

        # Both writers have closed successfully.
        # Publish the complete run directory.
        staging_dir.replace(final_run_dir)

        # Prepare the manifest for this successful run.
        manifest = {
            "run_id": run_id,
            "processed_file": "transactions.parquet",
            "rejected_file": "rejected_transactions.parquet",
            "records_processed": processed_written,
            "records_rejected": rejected_written,
        }

        manifest_path = output_root / "current.json"

        # Write the manifest to a temporary file.
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=output_root,
            prefix=".manifest-",
            suffix=".tmp",
            delete=False,
        ) as manifest_file:

            manifest_temp = Path(manifest_file.name)

            json.dump(
                manifest,
                manifest_file,
                indent=4,
            )

            manifest_file.flush()
            os.fsync(manifest_file.fileno())

        # Atomically publish the new manifest.
        os.replace(
            manifest_temp,
            manifest_path,
        )

        return (
            processed_written,
            rejected_written,
            final_run_dir,
        )

    except Exception:

        # Remove incomplete staging output.
        if staging_dir.exists():
            shutil.rmtree(staging_dir)

        # Remove an unpublished temporary manifest.
        if manifest_temp is not None:
            manifest_temp.unlink(missing_ok=True)

        raise
