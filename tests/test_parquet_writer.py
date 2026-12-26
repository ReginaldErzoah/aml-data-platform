import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from aml_data_platform.parquet_writer import (
    write_parquet,
    write_transaction_outputs,
    TRANSACTION_SCHEMA,
    REJECTED_SCHEMA,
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
        == pa.decimal128(18, 2)
    )

    loaded_records = table.to_pylist()

    assert loaded_records[0]["source_row_number"] == 1
    assert loaded_records[0]["amount_received"] == Decimal("3697.34")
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


def test_write_transaction_outputs(tmp_path):
    output_root = tmp_path / "runs"

    records = [
        (make_processed_record(1), None),
        (None, make_rejected_record(2)),
    ]

    processed_written, rejected_written, run_directory = (
        write_transaction_outputs(
            records=records,
            output_root=output_root,
            batch_size=1,
        )
    )

    assert processed_written == 1
    assert rejected_written == 1
    assert run_directory.is_dir()

    processed_path = run_directory / "transactions.parquet"
    rejected_path = run_directory / "rejected_transactions.parquet"

    assert processed_path.is_file()
    assert rejected_path.is_file()

    processed_table = pq.read_table(processed_path)
    rejected_table = pq.read_table(rejected_path)

    assert processed_table.num_rows == 1
    assert rejected_table.num_rows == 1

    assert processed_table.schema.equals(TRANSACTION_SCHEMA)
    assert rejected_table.schema.equals(REJECTED_SCHEMA)

    # Verify the publication manifest.
    manifest_path = output_root / "current.json"

    assert manifest_path.is_file()

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    assert manifest["run_id"] == run_directory.name
    assert manifest["processed_file"] == "transactions.parquet"
    assert manifest["rejected_file"] == "rejected_transactions.parquet"
    assert manifest["records_processed"] == 1
    assert manifest["records_rejected"] == 1


def test_write_transaction_outputs_preserves_previous_run_on_failure(
    tmp_path,
):
    output_root = tmp_path / "runs"

    original_records = [
        (make_processed_record(1), None),
        (None, make_rejected_record(2)),
    ]

    # First, publish a successful run.
    write_transaction_outputs(
        records=original_records,
        output_root=output_root,
        batch_size=1,
    )

    manifest_path = output_root / "current.json"

    original_manifest = manifest_path.read_bytes()

    original_manifest_data = json.loads(
        original_manifest
    )

    original_run_directory = (
        output_root / original_manifest_data["run_id"]
    )

    original_processed = pq.read_table(
        original_run_directory / "transactions.parquet"
    ).to_pylist()

    original_rejected = pq.read_table(
        original_run_directory / "rejected_transactions.parquet"
    ).to_pylist()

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
            output_root=output_root,
            batch_size=1,
        )

    # The previous manifest must remain unchanged.
    assert manifest_path.read_bytes() == original_manifest

    # The previous outputs must remain unchanged.
    assert pq.read_table(
        original_run_directory / "transactions.parquet"
    ).to_pylist() == original_processed

    assert pq.read_table(
        original_run_directory / "rejected_transactions.parquet"
    ).to_pylist() == original_rejected


def test_write_transaction_outputs_cleans_up_staging_on_failure(
    tmp_path,
):
    output_root = tmp_path / "runs"

    def failing_records():
        yield make_processed_record(1), None

        raise RuntimeError("Simulated pipeline failure")

    with pytest.raises(
        RuntimeError,
        match="Simulated pipeline failure",
    ):
        write_transaction_outputs(
            records=failing_records(),
            output_root=output_root,
            batch_size=1,
        )

    staging_directories = list(
        output_root.glob(".staging-*")
    )

    temporary_manifests = list(
        output_root.glob(".manifest-*.tmp")
    )

    assert staging_directories == []
    assert temporary_manifests == []

    # A failed first run must not publish a current manifest.
    assert not (output_root / "current.json").exists()


def test_write_transaction_outputs_preserves_manifest_if_publication_fails(
    tmp_path,
    monkeypatch,
):
    import aml_data_platform.parquet_writer as parquet_writer

    output_root = tmp_path / "runs"

    # Publish an initial successful run.
    write_transaction_outputs(
        records=[
            (make_processed_record(1), None),
            (None, make_rejected_record(2)),
        ],
        output_root=output_root,
        batch_size=1,
    )

    manifest_path = output_root / "current.json"
    original_manifest = manifest_path.read_bytes()

    original_os_replace = parquet_writer.os.replace

    def failing_replace(source, destination):
        if Path(destination) == manifest_path:
            raise OSError("Simulated manifest publication failure")

        return original_os_replace(source, destination)

    monkeypatch.setattr(
        parquet_writer.os,
        "replace",
        failing_replace,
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
            output_root=output_root,
            batch_size=1,
        )

    # The previous manifest remains the published run.
    assert manifest_path.read_bytes() == original_manifest

    # No incomplete staging directory or temporary manifest remains.
    assert list(output_root.glob(".staging-*")) == []
    assert list(output_root.glob(".manifest-*.tmp")) == []

    # The new run directory may remain as an unpublished orphan.
    # It must not replace the run referenced by current.json.
    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    assert (output_root / manifest["run_id"]).is_dir()
