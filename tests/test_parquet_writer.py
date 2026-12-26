from datetime import datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from aml_data_platform.parquet_writer import (
    write_parquet,
    write_transaction_outputs,
    TRANSACTION_SCHEMA,
    REJECTED_SCHEMA,
)


def test_write_parquet(tmp_path):
    records = [
        {
            "source_row_number": 1,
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
        },
        {
            "source_row_number": 2,
            "timestamp": datetime(2022, 9, 1, 0, 21),
            "from_bank": "20",
            "from_account": "223456",
            "to_bank": "10",
            "to_account": "887654",
            "amount_received": Decimal("100.50"),
            "receiving_currency": "US Dollar",
            "amount_paid": Decimal("100.50"),
            "payment_currency": "US Dollar",
            "payment_format": "ACH",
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
        {
            "source_row_number": 5,
            "timestamp": "invalid-date",
            "from_bank": "20",
            "from_account": "123456",
            "to_bank": "10",
            "to_account": "987654",
            "amount_received": "invalid-amount",
            "receiving_currency": "US Dollar",
            "amount_paid": "3697.34",
            "payment_currency": "US Dollar",
            "payment_format": "ACH",
            "is_laundering": "0",
            "rejection_reason": "Invalid timestamp and amount",
        }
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


def test_write_transaction_outputs_preserves_existing_files_on_failure(
    tmp_path,
):
    processed_path = tmp_path / "processed.parquet"
    rejected_path = tmp_path / "rejected.parquet"

    original_records = [
        (
            {
                "source_row_number": 1,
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
            },
            {
                "source_row_number": 2,
                "timestamp": "invalid-date",
                "from_bank": "20",
                "from_account": "223456",
                "to_bank": "10",
                "to_account": "887654",
                "amount_received": "invalid",
                "receiving_currency": "US Dollar",
                "amount_paid": "50",
                "payment_currency": "US Dollar",
                "payment_format": "ACH",
                "is_laundering": "0",
                "rejection_reason": "Original rejection",
            },
        )
    ]

    write_transaction_outputs(
        records=original_records,
        processed_path=processed_path,
        rejected_path=rejected_path,
    )

    original_processed = pq.read_table(
        processed_path
    ).to_pylist()

    original_rejected = pq.read_table(
        rejected_path
    ).to_pylist()

    def failing_records():
        yield (
            {
                "source_row_number": 3,
                "timestamp": datetime(2022, 9, 1, 0, 22),
                "from_bank": "20",
                "from_account": "323456",
                "to_bank": "10",
                "to_account": "787654",
                "amount_received": Decimal("100.00"),
                "receiving_currency": "US Dollar",
                "amount_paid": Decimal("100.00"),
                "payment_currency": "US Dollar",
                "payment_format": "ACH",
                "is_laundering": 0,
            },
            None,
        )

        raise RuntimeError("Simulated pipeline failure")

    with pytest.raises(
        RuntimeError,
        match="Simulated pipeline failure",
    ):
        write_transaction_outputs(
            records=failing_records(),
            processed_path=processed_path,
            rejected_path=rejected_path,
        )

    # Previous outputs must remain unchanged.
    assert pq.read_table(processed_path).to_pylist() == original_processed
    assert pq.read_table(rejected_path).to_pylist() == original_rejected


def test_write_transaction_outputs_cleans_up_temporary_files_on_failure(
    tmp_path,
):
    processed_path = tmp_path / "processed.parquet"
    rejected_path = tmp_path / "rejected.parquet"

    def failing_records():
        yield (
            {
                "source_row_number": 1,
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
            },
            None,
        )

        raise RuntimeError("Simulated pipeline failure")

    with pytest.raises(RuntimeError):
        write_transaction_outputs(
            records=failing_records(),
            processed_path=processed_path,
            rejected_path=rejected_path,
        )

    temporary_files = list(tmp_path.glob("*.tmp"))

    assert temporary_files == []
