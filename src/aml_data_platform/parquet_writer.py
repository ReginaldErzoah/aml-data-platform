from collections.abc import Iterable
from pathlib import Path
import json
import os
import shutil
import tempfile
import time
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


# Only clean staging directories older than 24 hours.
STAGING_RETENTION_SECONDS = 24 * 60 * 60


def cleanup_abandoned_staging_dirs(
    output_root: Path,
    retention_seconds: int = STAGING_RETENTION_SECONDS,
) -> int:
    """
    Remove abandoned staging directories older than the retention period.

    Completed run directories and the current manifest are preserved.
    """

    if retention_seconds < 0:
        raise ValueError(
            "retention_seconds cannot be negative."
        )

    if not output_root.exists():
        return 0

    current_time = time.time()
    removed_count = 0

    for staging_dir in output_root.glob(".staging-*"):

        if not staging_dir.is_dir() or staging_dir.is_symlink():
            continue

        try:
            age_seconds = (
                current_time - staging_dir.stat().st_mtime
            )

            if age_seconds < retention_seconds:
                continue

            shutil.rmtree(staging_dir)
            removed_count += 1

        except FileNotFoundError:
            # Another process may have removed the directory.
            continue

    return removed_count




def verify_published_run(
    output_root: Path,
) -> dict[str, object]:
    """
    Verify that the currently published run is complete and readable.

    Checks:
    - The publication manifest exists and is valid.
    - Both Parquet files exist.
    - Both Parquet files can be read.
    - Their actual record counts match the manifest.
    """

    manifest_path = output_root / "current.json"

    if not manifest_path.is_file():
        raise FileNotFoundError(
            f"Publication manifest not found: {manifest_path}"
        )

    with manifest_path.open(
        "r",
        encoding="utf-8",
    ) as file:
        manifest = json.load(file)

    required_fields = {
        "run_id",
        "processed_file",
        "rejected_file",
        "records_processed",
        "records_rejected",
    }

    if not isinstance(manifest, dict) or not required_fields.issubset(manifest):
        raise ValueError("Publication manifest has an invalid structure.")

    run_id = manifest["run_id"]

    if (
        not isinstance(run_id, str)
        or not run_id
        or Path(run_id).name != run_id
        or run_id in {".", ".."}
    ):
        raise ValueError("Invalid run ID in publication manifest.")

    run_directory = output_root / run_id

    processed_path = run_directory / manifest["processed_file"]
    rejected_path = run_directory / manifest["rejected_file"]

    # Ensure manifest paths cannot escape the run directory.
    for path in (processed_path, rejected_path):
        if path.resolve().parent != run_directory.resolve():
            raise ValueError("Invalid Parquet file path in manifest.")

    for path in (processed_path, rejected_path):
        if not path.is_file():
            raise FileNotFoundError(
                f"Published Parquet file not found: {path}"
            )

    processed_table = pq.read_table(processed_path)
    rejected_table = pq.read_table(rejected_path)

    actual_processed = processed_table.num_rows
    actual_rejected = rejected_table.num_rows

    if actual_processed != manifest["records_processed"]:
        raise ValueError(
            "Processed record count does not match the manifest."
        )

    if actual_rejected != manifest["records_rejected"]:
        raise ValueError(
            "Rejected record count does not match the manifest."
        )

    return {
        "run_id": run_id,
        "status": "verified",
        "records_processed": actual_processed,
        "records_rejected": actual_rejected,
        "processed_file": str(processed_path),
        "rejected_file": str(rejected_path),
    }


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

    # Recover from abandoned executions before starting a new run.
    removed_staging_dirs = cleanup_abandoned_staging_dirs(
        output_root
    )

    if removed_staging_dirs:
        print(
            f"Recovered {removed_staging_dirs} abandoned "
            "staging director(ies)."
        )

    processed_written = 0
    rejected_written = 0

    processed_batch = []
    rejected_batch = []

    run_id = uuid.uuid4().hex

    # Create a temporary directory on the same filesystem.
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

        # Both Parquet writers have closed successfully.
        # Publish the complete run directory.
        staging_dir.replace(final_run_dir)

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
