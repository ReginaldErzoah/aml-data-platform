import csv
import json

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


def mock_successful_publication(records, **kwargs):
    """Simulate successful publication to Cloudflare R2."""

    processed_count = 0
    rejected_count = 0

    for processed_record, rejected_record in records:
        if processed_record is not None:
            processed_count += 1

        if rejected_record is not None:
            rejected_count += 1

    run_id = kwargs["run_id"]
    bucket_name = kwargs.get("bucket_name", "aml-data")

    output_location = (
        f"r2://{bucket_name}/runs/{run_id}"
    )

    return (
        processed_count,
        rejected_count,
        output_location,
    )


def test_run_pipeline(tmp_path, monkeypatch):
    """Test the complete pipeline with valid and invalid records."""

    input_path = tmp_path / "transactions.csv"
    create_test_csv(input_path)

    monkeypatch.chdir(tmp_path)

    publication_calls = []

    def mock_writer(records, **kwargs):
        result = mock_successful_publication(
            records,
            **kwargs,
        )

        publication_calls.append(kwargs.copy())

        return result

    monkeypatch.setattr(
        pipeline,
        "write_transaction_outputs",
        mock_writer,
    )

    counts = run_pipeline(input_path)

    assert counts == {
        "records_extracted": 3,
        "records_validated": 2,
        "records_rejected": 1,
        "records_loaded_processed": 2,
        "records_loaded_rejected": 1,
    }

    # Verify that R2 publication was requested.
    assert len(publication_calls) == 1

    publication_run_id = publication_calls[0]["run_id"]

    assert publication_run_id

    # Verify execution metadata.
    metadata_files = list(
        (tmp_path / "logs" / "runs").glob("run_*.json")
    )

    assert len(metadata_files) == 1

    metadata = json.loads(
        metadata_files[0].read_text(encoding="utf-8")
    )

    assert metadata["status"] == "success"

    assert metadata["run_id"] == publication_run_id

    assert metadata["input_file"] == str(input_path)

    assert metadata["output_location"] == (
        f"r2://aml-data/runs/{publication_run_id}"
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

    metadata_files = list(
        (tmp_path / "logs" / "runs").glob("run_*.json")
    )

    assert len(metadata_files) == 1

    metadata = json.loads(
        metadata_files[0].read_text(encoding="utf-8")
    )

    assert metadata["status"] == "failed"
    assert metadata["input_file"] == str(missing_file)
    assert metadata["output_location"] is None

    assert metadata["error"]["type"] == "FileNotFoundError"

    assert "Dataset not found" in (
        metadata["error"]["message"]
    )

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

    monkeypatch.setattr(
        pipeline,
        "write_transaction_outputs",
        mock_successful_publication,
    )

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

    assert metadata["output_location"] is None

    assert metadata["counts"]["records_extracted"] == 3
    assert metadata["counts"]["records_validated"] == 2
    assert metadata["counts"]["records_rejected"] == 1

    assert metadata["counts"]["records_loaded_processed"] == 0
    assert metadata["counts"]["records_loaded_rejected"] == 0
