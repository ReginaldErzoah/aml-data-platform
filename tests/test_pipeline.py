import csv

import pyarrow.parquet as pq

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

    processed_path = tmp_path / "processed" / "transactions.parquet"
    rejected_path = tmp_path / "rejected" / "rejected_transactions.parquet"

    create_test_csv(input_path)

    monkeypatch.setattr(
        "aml_data_platform.pipeline.Path",
        lambda path: tmp_path / path if path == "data/processed" or path == "data/rejected" else __import__("pathlib").Path(path),
    )

    # Run the pipeline.
    counts = run_pipeline(input_path)

    # Verify pipeline counts.
    assert counts == {
        "records_extracted": 3,
        "records_validated": 2,
        "records_rejected": 1,
        "records_loaded_processed": 2,
        "records_loaded_rejected": 1,
    }

    # Verify processed output.
    processed_records = pq.read_table(
        processed_path
    ).to_pylist()

    assert len(processed_records) == 2
    assert processed_records[0]["source_row_number"] == 1
    assert processed_records[1]["source_row_number"] == 2

    # Verify rejected output.
    rejected_records = pq.read_table(
        rejected_path
    ).to_pylist()

    assert len(rejected_records) == 1
    assert rejected_records[0]["source_row_number"] == 3
    assert rejected_records[0]["amount_received"] == "invalid"
    assert rejected_records[0]["rejection_reason"] == "Invalid amount_received"


def test_run_pipeline_file_not_found(tmp_path):
    """Test that the pipeline raises an error for a missing input file."""

    missing_file = tmp_path / "missing.csv"

    try:
        run_pipeline(missing_file)
        assert False, "Expected FileNotFoundError"
    except FileNotFoundError:
        pass
