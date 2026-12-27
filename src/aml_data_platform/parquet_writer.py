
from collections.abc import Iterable
import json
import re
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from aml_data_platform.storage import (
    get_r2_bucket,
    get_r2_filesystem,
)


TRANSACTION_SCHEMA = pa.schema([
    pa.field("source_row_number", pa.int64()),
    pa.field("timestamp", pa.timestamp("us")),
    pa.field("from_bank", pa.string()),
    pa.field("from_account", pa.string()),
    pa.field("to_bank", pa.string()),
    pa.field("to_account", pa.string()),
    pa.field("amount_received", pa.decimal128(19, 6)),
    pa.field("receiving_currency", pa.string()),
    pa.field("amount_paid", pa.decimal128(19, 6)),
    pa.field("payment_currency", pa.string()),
    pa.field("payment_format", pa.string()),
    pa.field("is_laundering", pa.int8()),
])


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


def validate_run_id(run_id: str) -> None:
    """Ensure a run ID is safe to use in an R2 object key."""

    if (
        not isinstance(run_id, str)
        or re.fullmatch(r"[A-Za-z0-9_-]{1,128}", run_id) is None
    ):
        raise ValueError("Invalid run ID.")


def write_parquet(
    records: Iterable[dict[str, object]],
    output_path: str | Path,
    schema: pa.Schema = TRANSACTION_SCHEMA,
    batch_size: int = 10_000,
    filesystem: pafs.FileSystem | None = None,
) -> int:
    """Write records to a Parquet file in batches."""

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero.")

    records_written = 0
    batch: list[dict[str, object]] = []

    with pq.ParquetWriter(
        output_path,
        schema,
        filesystem=filesystem,
        compression="snappy",
    ) as writer:

        for record in records:
            batch.append(record)

            if len(batch) >= batch_size:
                table = pa.Table.from_pylist(batch, schema=schema)
                writer.write_table(table)
                records_written += len(batch)
                batch.clear()

        if batch:
            table = pa.Table.from_pylist(batch, schema=schema)
            writer.write_table(table)
            records_written += len(batch)

    return records_written


def _write_json_to_r2(
    filesystem: pafs.FileSystem,
    object_path: str,
    data: dict[str, object],
) -> None:
    """Write a JSON document to an R2 object."""

    content = json.dumps(data, indent=4).encode("utf-8")

    with filesystem.open_output_stream(object_path) as stream:
        stream.write(content)


def _read_json_from_r2(
    filesystem: pafs.FileSystem,
    object_path: str,
) -> dict[str, object]:
    """Read and validate a JSON object from R2."""

    with filesystem.open_input_file(object_path) as stream:
        content = stream.read()

    data = json.loads(content.decode("utf-8"))

    if not isinstance(data, dict):
        raise ValueError("R2 manifest must contain a JSON object.")

    return data


def _verify_parquet_object(
    filesystem: pafs.FileSystem,
    object_path: str,
    expected_rows: int,
) -> None:
    """Verify a Parquet object's existence and row count."""

    file_info = filesystem.get_file_info(object_path)

    if file_info.type != pafs.FileType.File:
        raise FileNotFoundError(
            f"Parquet object not found: {object_path}"
        )

    if file_info.size <= 0:
        raise ValueError(
            f"Parquet object is empty: {object_path}"
        )

    with filesystem.open_input_file(object_path) as stream:
        metadata = pq.ParquetFile(stream).metadata

    if metadata.num_rows != expected_rows:
        raise ValueError(
            f"Parquet row count mismatch for {object_path}. "
            f"Expected {expected_rows}, found {metadata.num_rows}."
        )


def verify_published_run(
    bucket_name: str | None = None,
) -> dict[str, object]:
    """
    Verify the currently published R2 run.

    Reads the current manifest, checks both Parquet objects,
    and compares their actual row counts with the manifest.
    """

    filesystem = get_r2_filesystem()
    bucket = bucket_name or get_r2_bucket()

    current_manifest_path = f"{bucket}/manifests/current.json"

    manifest = _read_json_from_r2(
        filesystem,
        current_manifest_path,
    )

    required_fields = {
        "run_id",
        "status",
        "processed_file",
        "rejected_file",
        "records_processed",
        "records_rejected",
    }

    if not required_fields.issubset(manifest):
        raise ValueError(
            "Publication manifest has an invalid structure."
        )

    run_id = manifest["run_id"]
    status = manifest["status"]
    processed_path = manifest["processed_file"]
    rejected_path = manifest["rejected_file"]
    records_processed = manifest["records_processed"]
    records_rejected = manifest["records_rejected"]

    if not isinstance(run_id, str):
        raise ValueError("Invalid run ID in manifest.")

    if status != "published":
        raise ValueError("Publication manifest has an invalid status.")

    if not isinstance(processed_path, str):
        raise ValueError("Invalid processed file path in manifest.")

    if not isinstance(rejected_path, str):
        raise ValueError("Invalid rejected file path in manifest.")

    if type(records_processed) is not int or records_processed < 0:
        raise ValueError("Invalid processed record count in manifest.")

    if type(records_rejected) is not int or records_rejected < 0:
        raise ValueError("Invalid rejected record count in manifest.")

    validate_run_id(run_id)

    expected_processed_path = (
        f"{bucket}/processed/runs/{run_id}/transactions.parquet"
    )

    expected_rejected_path = (
        f"{bucket}/rejected/runs/{run_id}/rejected_transactions.parquet"
    )

    if processed_path != expected_processed_path:
        raise ValueError("Invalid processed Parquet path in manifest.")

    if rejected_path != expected_rejected_path:
        raise ValueError("Invalid rejected Parquet path in manifest.")

    _verify_parquet_object(
        filesystem,
        processed_path,
        records_processed,
    )

    _verify_parquet_object(
        filesystem,
        rejected_path,
        records_rejected,
    )

    return {
        "run_id": run_id,
        "status": "verified",
        "records_processed": records_processed,
        "records_rejected": records_rejected,
        "processed_file": processed_path,
        "rejected_file": rejected_path,
    }


def write_transaction_outputs(
    records: Iterable[
        tuple[
            dict[str, object] | None,
            dict[str, object] | None,
        ]
    ],
    batch_size: int = 10_000,
    run_id: str | None = None,
    bucket_name: str | None = None,
) -> tuple[int, int, str]:
    """
    Write processed and rejected transactions directly to R2.

    Each execution receives its own immutable object paths.
    Publication manifests are updated only after both Parquet
    objects have been successfully written and verified.
    """

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero.")

    if run_id is None:
        run_id = uuid.uuid4().hex

    validate_run_id(run_id)

    filesystem = get_r2_filesystem()
    bucket = bucket_name or get_r2_bucket()

    processed_directory = (
        f"{bucket}/processed/runs/{run_id}"
    )

    rejected_directory = (
        f"{bucket}/rejected/runs/{run_id}"
    )

    manifests_directory = f"{bucket}/manifests/runs"

    processed_path = (
        f"{processed_directory}/transactions.parquet"
    )

    rejected_path = (
        f"{rejected_directory}/rejected_transactions.parquet"
    )

    run_manifest_path = f"{manifests_directory}/{run_id}.json"
    current_manifest_path = f"{bucket}/manifests/current.json"

    processed_written = 0
    rejected_written = 0

    processed_batch: list[dict[str, object]] = []
    rejected_batch: list[dict[str, object]] = []

    # Once updating the current pointer begins, retain this run's
    # objects even if the upload reports an error.
    current_pointer_started = False

    try:
        # Create parent directories.
        # Required by local filesystem tests; harmless for R2.
        filesystem.create_dir(
            processed_directory,
            recursive=True,
        )

        filesystem.create_dir(
            rejected_directory,
            recursive=True,
        )

        filesystem.create_dir(
            manifests_directory,
            recursive=True,
        )

        # Write both Parquet outputs.
        with (
            pq.ParquetWriter(
                processed_path,
                TRANSACTION_SCHEMA,
                filesystem=filesystem,
                compression="snappy",
            ) as processed_writer,
            pq.ParquetWriter(
                rejected_path,
                REJECTED_SCHEMA,
                filesystem=filesystem,
                compression="snappy",
            ) as rejected_writer,
        ):
            for processed_record, rejected_record in records:

                # Exactly one output classification is required.
                if (
                    processed_record is None
                    and rejected_record is None
                ) or (
                    processed_record is not None
                    and rejected_record is not None
                ):
                    raise ValueError(
                        "Each transaction must be either processed "
                        "or rejected, but not both."
                    )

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

        # Both Parquet writers are now closed.
        # Verify the objects before publishing manifests.
        _verify_parquet_object(
            filesystem,
            processed_path,
            processed_written,
        )

        _verify_parquet_object(
            filesystem,
            rejected_path,
            rejected_written,
        )

        manifest: dict[str, object] = {
            "run_id": run_id,
            "status": "published",
            "processed_file": processed_path,
            "rejected_file": rejected_path,
            "records_processed": processed_written,
            "records_rejected": rejected_written,
        }

        # Publish the immutable run manifest first.
        _write_json_to_r2(
            filesystem,
            run_manifest_path,
            manifest,
        )

        # Update the current pointer last.
        current_pointer_started = True

        _write_json_to_r2(
            filesystem,
            current_manifest_path,
            manifest,
        )

        return (
            processed_written,
            rejected_written,
            f"r2://{bucket}/runs/{run_id}",
        )

    except Exception:
        # Only clean up if updating the current pointer has not begun.
        # This prevents deleting objects that current.json may reference.
        if not current_pointer_started:
            for object_path in (
                processed_path,
                rejected_path,
                run_manifest_path,
            ):
                try:
                    filesystem.delete_file(object_path)
                except Exception:
                    pass

        raise
