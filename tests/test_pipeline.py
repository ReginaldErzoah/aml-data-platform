import csv
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

import aml_data_platform.pipeline as pipeline
from aml_data_platform.pipeline import run_pipeline


SOURCE_HEADERS = [
    "Timestamp",
    "From Bank",
    "Account",
    "To Bank",
    "Account",
    "Amount Received",
    "Receiving Currency",
    "Amount Paid",
    "Payment Currency",
    "Payment Format",
    "Is Laundering",
]


def create_test_csv(file_path):
    """Create a small CSV dataset for pipeline testing."""

    rows = [
        [
            "2022/09/01 00:20",
            "20",
            "123456",
            "10",
            "987654",
            "3697.34",
            "US Dollar",
            "3697.34",
            "US Dollar",
            "ACH",
            "0",
        ],
        [
            "2022/09/01 00:21",
            "20",
            "223456",
            "10",
            "887654",
            "1500.00",
            "US Dollar",
            "1500.00",
            "US Dollar",
            "Wire",
            "1",
        ],
        [
            "2022/09/01 00:22",
            "20",
            "323456",
            "10",
            "787654",
            "invalid",
            "US Dollar",
            "50",
            "US Dollar",
            "ACH",
            "0",
        ],
    ]

    with file_path.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.writer(file)
        writer.writerow(SOURCE_HEADERS)
        writer.writerows(rows)


def test_run_pipeline(tmp_path, monkeypatch):
    """Test the complete pipeline with valid and invalid records."""

    input_path = tmp_path / "transactions.csv"
    create_test_csv(input_path)

    monkeypatch.chdir(tmp_path)

    counts = run_pipeline(input_path)

    assert counts == {
        "records_extracted": 3,
        "records_validated": 2,
        "records_rejected": 1,
        "records_loaded_processed": 2,
        "records_loaded_rejected": 1,
    }

    # Verify publication manifest.
    output_root = tmp_path / "data" / "runs"
    manifest_path = output_root / "current.json"

    assert manifest_path.is_file()

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    assert manifest["records_processed"] == 2
    assert manifest["records_rejected"] == 1

    # Locate output files using the manifest.
    run_directory = output_root / manifest["run_id"]

    processed_path = run_directory / manifest["processed_file"]
    rejected_path = run_directory / manifest["rejected_file"]

    assert processed_path.is_file()
    assert rejected_path.is_file()

    # Verify processed records.
    processed_records = pq.read_table(
        processed_path
    ).to_pylist()

    assert len(processed_records) == 2
    assert processed_records[0]["source_row_number"] == 1
    assert processed_records[1]["source_row_number"] == 2

    # Verify rejected records.
    rejected_records = pq.read_table(
        rejected_path
    ).to_pylist()

    assert len(rejected_records) == 1
    assert rejected_records[0]["source_row_number"] == 3
    assert rejected_records[0]["amount_received"] == "invalid"

    assert (
        rejected_records[0]["rejection_reason"]
        == "Invalid amount_received"
    )

    # Verify successful execution metadata.
    metadata_files = list(
        (tmp_path / "logs" / "runs").glob("run_*.json")
    )

    assert len(metadata_files) == 1

    metadata = json.loads(
        metadata_files[0].read_text(encoding="utf-8")
    )

    assert metadata["status"] == "success"
    assert (
        metadata["run_id"]
        == metadata_files[0].stem.removeprefix("run_")
    )
    assert metadata["input_file"] == str(input_path)

    assert (
        Path(metadata["output_directory"]).resolve()
        == run_directory.resolve()
    )

    assert metadata["counts"] == counts
    assert metadata["error"] is None
    assert metadata["duration_seconds"] >= 0
    assert metadata["started_at"]
    assert metadata["finished_at"]


def test_run_pipeline_file_not_found(tmp_path, monkeypatch):
    """Test that a missing input file produces failure metadata."""

    monkeypatch.chdir(tmp_path)

    missing_file = tmp_path / "missing.csv"

    with pytest.raises(FileNotFoundError):
        run_pipeline(missing_file)

    # Verify failure metadata.
    metadata_files = list(
        (tmp_path / "logs" / "runs").glob("run_*.json")
    )

    assert len(metadata_files) == 1

    metadata = json.loads(
        metadata_files[0].read_text(encoding="utf-8")
    )

    assert metadata["status"] == "failed"
    assert metadata["input_file"] == str(missing_file)
    assert metadata["output_directory"] is None
    assert metadata["error"]["type"] == "FileNotFoundError"
    assert "Dataset not found" in metadata["error"]["message"]

    assert metadata["counts"] == {
        "records_extracted": 0,
        "records_validated": 0,
        "records_rejected": 0,
        "records_loaded_processed": 0,
        "records_loaded_rejected": 0,
    }


def test_pipeline_succeeds_when_metadata_writing_fails(
    tmp_path,
    monkeypatch,
):
    """Data publication should succeed even if metadata writing fails."""

    input_path = tmp_path / "transactions.csv"
    create_test_csv(input_path)

    monkeypatch.chdir(tmp_path)

    def fail_metadata_write(*args, **kwargs):
        raise OSError("Metadata storage unavailable")

    monkeypatch.setattr(
        pipeline,
        "write_run_metadata",
        fail_metadata_write,
    )

    counts = run_pipeline(input_path)

    assert counts == {
        "records_extracted": 3,
        "records_validated": 2,
        "records_rejected": 1,
        "records_loaded_processed": 2,
        "records_loaded_rejected": 1,
    }

    # Verify that Parquet publication succeeded.
    manifest_path = (
        tmp_path / "data" / "runs" / "current.json"
    )

    assert manifest_path.is_file()

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    assert manifest["records_processed"] == 2
    assert manifest["records_rejected"] == 1

    # Metadata writing failed, so no metadata file should exist.
    metadata_files = list(
        (tmp_path / "logs" / "runs").glob("run_*.json")
    )

    assert metadata_files == []


def test_pipeline_records_failure_when_parquet_writing_fails(
    tmp_path,
    monkeypatch,
):
    """A Parquet publication failure should produce failure metadata."""

    input_path = tmp_path / "transactions.csv"
    create_test_csv(input_path)

    monkeypatch.chdir(tmp_path)

    def fail_parquet_write(records, **kwargs):
        list(records)
        raise OSError("Parquet storage unavailable")

    monkeypatch.setattr(
        pipeline,
        "write_transaction_outputs",
        fail_parquet_write,
    )

    with pytest.raises(
        OSError,
        match="Parquet storage unavailable",
    ):
        run_pipeline(input_path)

    # Verify failure metadata.
    metadata_files = list(
        (tmp_path / "logs" / "runs").glob("run_*.json")
    )

    assert len(metadata_files) == 1

    metadata = json.loads(
        metadata_files[0].read_text(encoding="utf-8")
    )

    assert metadata["status"] == "failed"
    assert metadata["error"]["type"] == "OSError"
    assert (
        metadata["error"]["message"]
        == "Parquet storage unavailable"
    )

    assert metadata["output_directory"] is None

    assert metadata["counts"]["records_extracted"] == 3
    assert metadata["counts"]["records_validated"] == 2
    assert metadata["counts"]["records_rejected"] == 1

    assert metadata["counts"]["records_loaded_processed"] == 0
    assert metadata["counts"]["records_loaded_rejected"] == 0
