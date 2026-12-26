import csv
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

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

    # Read the publication manifest.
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
    assert metadata["run_id"] == metadata_files[0].stem.removeprefix("run_")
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

    # Verify that failure metadata was created.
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
