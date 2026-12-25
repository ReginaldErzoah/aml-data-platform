import csv
from collections.abc import Iterator
from pathlib import Path

OUTPUT_HEADERS = [
    "timestamp",
    "from_bank",
    "from_account",
    "to_bank",
    "to_account",
    "amount_received",
    "receiving_currency",
    "amount_paid",
    "payment_currency",
    "payment_format",
    "is_laundering",
]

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


def extract_transactions(file_path: Path) -> Iterator[dict[str, str]]:
    if not file_path.is_file():
        raise FileNotFoundError(f"Dataset not found: {file_path}")

    with file_path.open("r", encoding="utf-8", newline="") as file:
        reader = csv.reader(file)
        source_headers = next(reader)

        if source_headers != SOURCE_HEADERS:
            raise ValueError("Unexpected source CSV schema.")

        for row in reader:
            if len(row) != len(OUTPUT_HEADERS):
                raise ValueError("Transaction row has an unexpected number of columns.")

            transaction = dict(zip(OUTPUT_HEADERS, row, strict=True))
            yield transaction
