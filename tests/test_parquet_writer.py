
import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest

import aml_data_platform.parquet_writer as parquet_writer

from aml_data_platform.parquet_writer import (
    TRANSACTION_SCHEMA,
    REJECTED_SCHEMA,
    write_parquet,
    write_transaction_outputs,
    verify_published_run,
)


def make_processed_record(source_row_number=1):
    return {
        "source_row_number": source_row_number,
        "timestamp": datetime(2022, 9, 1, 0, 20),
        "from_bank": "20",
        "from_account": "123456",
        "to_bank": "10",
        "to_account": "987654",
        "amount_received": Decimal("3697.34"),
        "receiving_currency": "US Dollar",
        "amount_paid": Decimal("3697.34"),
        "payment_currency": "US Dollar",
        "payment_format": "ACH",
        "is_laundering": 0,
    }


def make_rejected_record(source_row_number=2):
    return {
        "source_row_number": source_row_number,
        "timestamp": "invalid-date",
        "from_bank": "20",
        "from_account": "223456",
        "to_bank": "10",
        "to_account": "887654",
        "amount_received": "invalid-amount",
        "receiving_currency": "US Dollar",
        "amount_paid": "50",
        "payment_currency": "US Dollar",
        "payment_format": "ACH",
        "is_laundering": "0",
        "rejection_reason": "Invalid timestamp and amount",
    }


@pytest.fixture
def r2_test_bucket(tmp_path, monkeypatch):
    """
    Replace R2 with a temporary local filesystem for testing.

    This allows publication and verification tests to run without
    real Cloudflare credentials or network access.
    """

    bucket = str(tmp_path)
    filesystem = pafs.LocalFileSystem()

    monkeypatch.setattr(
        parquet_writer,
        "get_r2_filesystem",
        lambda: filesystem,
    )

    monkeypatch.setattr(
        parquet_writer,
        "get_r2_bucket",
        lambda: bucket,
    )

    return bucket


def test_write_parquet(tmp_path):
    records = [
        make_processed_record(1),
        {
            **make_processed_record(2),
            "timestamp": datetime(2022, 9, 1, 0, 21),
            "amount_received": Decimal("100.50"),
            "amount_paid": Decimal("100.50"),
            "is_laundering": 1,
        },
    ]

    output_path = tmp_path / "transactions.parquet"

    records_written = write_parquet(
        records=records,
        output_path=output_path,
    )

    assert records_written == 2
    assert output_path.is_file()

    table = pq.read_table(output_path)

    assert table.num_rows == 2
    assert table.schema.equals(TRANSACTION_SCHEMA)

    assert (
        table.schema.field("amount_received").type
        == pa.decimal128(19, 6)
    )

    loaded_records = table.to_pylist()

    assert loaded_records[0]["source_row_number"] == 1
    assert loaded_records[0]["amount_received"] == Decimal("3697.340000")
    assert loaded_records[1]["source_row_number"] == 2
    assert loaded_records[1]["is_laundering"] == 1


def test_write_rejected_parquet(tmp_path):
    rejected_records = [
        make_rejected_record(5)
    ]

    output_path = tmp_path / "rejected_transactions.parquet"

    records_written = write_parquet(
        records=rejected_records,
        output_path=output_path,
        schema=REJECTED_SCHEMA,
    )

    assert records_written == 1
    assert output_path.is_file()

    table = pq.read_table(output_path)

    assert table.num_rows == 1
    assert table.schema.equals(REJECTED_SCHEMA)

    loaded_records = table.to_pylist()

    assert loaded_records[0]["source_row_number"] == 5
    assert loaded_records[0]["timestamp"] == "invalid-date"
    assert loaded_records[0]["amount_received"] == "invalid-amount"
    assert (
        loaded_records[0]["rejection_reason"]
        == "Invalid timestamp and amount"
    )


def test_write_parquet_in_batches(tmp_path):
    records = [
        make_processed_record(1),
        make_processed_record(2),
        make_processed_record(3),
    ]

    output_path = tmp_path / "batched_transactions.parquet"

    records_written = write_parquet(
        records=records,
        output_path=output_path,
        batch_size=2,
    )

    assert records_written == 3

    table = pq.read_table(output_path)

    assert table.num_rows == 3
    assert [
        record["source_row_number"]
        for record in table.to_pylist()
    ] == [1, 2, 3]


def test_write_parquet_rejects_invalid_batch_size(tmp_path):
    with pytest.raises(
        ValueError,
        match="batch_size must be greater than zero",
    ):
        write_parquet(
            records=[],
            output_path=tmp_path / "transactions.parquet",
            batch_size=0,
        )


def test_write_transaction_outputs(r2_test_bucket):
    bucket = r2_test_bucket

    records = [
        (make_processed_record(1), None),
        (None, make_rejected_record(2)),
    ]

    processed_written, rejected_written, output_location = (
        write_transaction_outputs(
            records=records,
            batch_size=1,
            run_id="test-run-001",
            bucket_name=bucket,
        )
    )

    assert processed_written == 1
    assert rejected_written == 1
    assert output_location == f"r2://{bucket}/runs/test-run-001"

    processed_path = (
        Path(bucket)
        / "processed/runs/test-run-001/transactions.parquet"
    )

    rejected_path = (
        Path(bucket)
        / "rejected/runs/test-run-001/rejected_transactions.parquet"
    )

    assert processed_path.is_file()
    assert rejected_path.is_file()

    processed_table = pq.read_table(processed_path)
    rejected_table = pq.read_table(rejected_path)

    assert processed_table.num_rows == 1
    assert rejected_table.num_rows == 1

    assert processed_table.schema.equals(TRANSACTION_SCHEMA)
    assert rejected_table.schema.equals(REJECTED_SCHEMA)

    # Verify the current publication manifest.
    manifest_path = Path(bucket) / "manifests/current.json"

    assert manifest_path.is_file()

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    assert manifest["run_id"] == "test-run-001"
    assert manifest["status"] == "published"
    assert manifest["processed_file"] == (
        f"{bucket}/processed/runs/test-run-001/transactions.parquet"
    )
    assert manifest["rejected_file"] == (
        f"{bucket}/rejected/runs/test-run-001/rejected_transactions.parquet"
    )
    assert manifest["records_processed"] == 1
    assert manifest["records_rejected"] == 1


def test_verify_published_run(r2_test_bucket):
    bucket = r2_test_bucket

    write_transaction_outputs(
        records=[
            (make_processed_record(1), None),
            (None, make_rejected_record(2)),
        ],
        batch_size=1,
        run_id="verification-run",
        bucket_name=bucket,
    )

    publication = verify_published_run(bucket_name=bucket)

    assert publication["run_id"] == "verification-run"
    assert publication["status"] == "verified"
    assert publication["records_processed"] == 1
    assert publication["records_rejected"] == 1


def test_write_transaction_outputs_preserves_previous_run_on_failure(
    r2_test_bucket,
):
    bucket = r2_test_bucket

    # First, publish a successful run.
    write_transaction_outputs(
        records=[
            (make_processed_record(1), None),
            (None, make_rejected_record(2)),
        ],
        batch_size=1,
        run_id="original-run",
        bucket_name=bucket,
    )

    manifest_path = Path(bucket) / "manifests/current.json"
    original_manifest = manifest_path.read_bytes()

    def failing_records():
        yield make_processed_record(3), None
        raise RuntimeError("Simulated pipeline failure")

    # The next run must fail without replacing the previous run.
    with pytest.raises(
        RuntimeError,
        match="Simulated pipeline failure",
    ):
        write_transaction_outputs(
            records=failing_records(),
            batch_size=1,
            run_id="failed-run",
            bucket_name=bucket,
        )

    # The previous manifest must remain unchanged.
    assert manifest_path.read_bytes() == original_manifest

    # The original published objects must remain available.
    original_processed = (
        Path(bucket)
        / "processed/runs/original-run/transactions.parquet"
    )

    original_rejected = (
        Path(bucket)
        / "rejected/runs/original-run/rejected_transactions.parquet"
    )

    assert original_processed.is_file()
    assert original_rejected.is_file()

    # The failed run's objects must be cleaned up.
    failed_processed = (
        Path(bucket)
        / "processed/runs/failed-run/transactions.parquet"
    )

    failed_rejected = (
        Path(bucket)
        / "rejected/runs/failed-run/rejected_transactions.parquet"
    )

    assert not failed_processed.exists()
    assert not failed_rejected.exists()


def test_write_transaction_outputs_preserves_manifest_if_publication_fails(
    r2_test_bucket,
    monkeypatch,
):
    bucket = r2_test_bucket

    # Publish an initial successful run.
    write_transaction_outputs(
        records=[
            (make_processed_record(1), None),
            (None, make_rejected_record(2)),
        ],
        batch_size=1,
        run_id="original-run",
        bucket_name=bucket,
    )

    manifest_path = Path(bucket) / "manifests/current.json"
    original_manifest = manifest_path.read_bytes()

    original_write_json = parquet_writer._write_json_to_r2

    def failing_manifest_write(filesystem, object_path, data):
        if object_path.endswith("manifests/current.json"):
            raise OSError("Simulated manifest publication failure")

        return original_write_json(filesystem, object_path, data)

    monkeypatch.setattr(
        parquet_writer,
        "_write_json_to_r2",
        failing_manifest_write,
    )

    with pytest.raises(
        OSError,
        match="Simulated manifest publication failure",
    ):
        write_transaction_outputs(
            records=[
                (make_processed_record(3), None),
                (None, make_rejected_record(4)),
            ],
            batch_size=1,
            run_id="publication-failure-run",
            bucket_name=bucket,
        )

    # The previous current manifest remains unchanged.
    assert manifest_path.read_bytes() == original_manifest

    # The previous publication remains intact.
    publication = verify_published_run(bucket_name=bucket)

    assert publication["run_id"] == "original-run"

    # The new run's objects are retained as unpublished objects.
    # This is intentional because the current pointer upload may
    # have committed remotely even if the client received an error.
    new_processed = (
        Path(bucket)
        / "processed/runs/publication-failure-run/transactions.parquet"
    )

    new_rejected = (
        Path(bucket)
        / "rejected/runs/publication-failure-run/rejected_transactions.parquet"
    )

    new_manifest = (
        Path(bucket)
        / "manifests/runs/publication-failure-run.json"
    )

    assert new_processed.is_file()
    assert new_rejected.is_file()
    assert new_manifest.is_file()
