import csv

import pytest

from aml_data_platform.extract import extract_transactions


def test_extract_transactions(tmp_path):
    file_path = tmp_path / "transactions.csv"

    with file_path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)

        writer.writerow(
            [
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
        )

        writer.writerow(
            [
                "2022/09/01 00:20",
                "010",
                "8000EBD30",
                "010",
                "8000EBD30",
                "3697.34",
                "US Dollar",
                "3697.34",
                "US Dollar",
                "Reinvestment",
                "0",
            ]
        )

    transactions = extract_transactions(file_path)
    transaction = next(transactions)

    assert transaction == {
        "timestamp": "2022/09/01 00:20",
        "from_bank": "010",
        "from_account": "8000EBD30",
        "to_bank": "010",
        "to_account": "8000EBD30",
        "amount_received": "3697.34",
        "receiving_currency": "US Dollar",
        "amount_paid": "3697.34",
        "payment_currency": "US Dollar",
        "payment_format": "Reinvestment",
        "is_laundering": "0",
    }


def test_extract_transactions_file_not_found(tmp_path):
    file_path = tmp_path / "missing.csv"

    with pytest.raises(FileNotFoundError):
        next(extract_transactions(file_path))
