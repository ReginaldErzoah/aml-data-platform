import hashlib
from collections.abc import Iterator
from pathlib import Path

from aml_data_platform.database import get_connection
from aml_data_platform.extract import extract_transactions
from aml_data_platform.validate import is_valid_transaction
from aml_data_platform.transform import transform_transaction

from aml_data_platform.load import (
    register_source_file,
    create_ingestion_batch,
    load_raw_transactions,
    load_processed_transactions,
    update_ingestion_batch,
)


BATCH_SIZE = 1000

RAW_FIELDS = [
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


def calculate_file_checksum(file_path: Path) -> str:
    sha256 = hashlib.sha256()

    with file_path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def iter_processed_transactions(
    connection,
    batch_id: int,
    counts: dict[str, int],
) -> Iterator[tuple[int, dict[str, object], int]]:

    query = """
        SELECT
            raw_transaction_id,
            source_row_number,
            timestamp,
            from_bank,
            from_account,
            to_bank,
            to_account,
            amount_received,
            receiving_currency,
            amount_paid,
            payment_currency,
            payment_format,
            is_laundering
        FROM raw.transactions
        WHERE batch_id = %s
        ORDER BY source_row_number;
    """

    with connection.cursor(name="raw_transactions_cursor") as cursor:
        cursor.execute(query, (batch_id,))

        while rows := cursor.fetchmany(BATCH_SIZE):
            for row in rows:
                raw_id = row[0]
                source_row_number = row[1]

                transaction = dict(
                    zip(RAW_FIELDS, row[2:], strict=True)
                )

                if not is_valid_transaction(transaction):
                    counts["records_rejected"] += 1
                    continue

                counts["records_validated"] += 1

                transformed = transform_transaction(transaction)

                yield source_row_number, transformed, raw_id


def run_pipeline(
    file_path: Path,
    source_name: str = "IBM AML HI-Small",
) -> dict[str, int]:

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Dataset not found: {file_path}"
        )

    checksum = calculate_file_checksum(file_path)

    file_size_bytes = file_path.stat().st_size
    file_name = file_path.name
    file_format = file_path.suffix.lstrip(".").lower()

    counts = {
        "records_extracted": 0,
        "records_loaded_raw": 0,
        "records_validated": 0,
        "records_rejected": 0,
        "records_loaded_processed": 0,
    }

    with get_connection() as connection:

        source_file_id = register_source_file(
            file_name=file_name,
            file_format=file_format,
            file_size_bytes=file_size_bytes,
            checksum=checksum,
            source_name=source_name,
            connection=connection,
        )

        batch_id = create_ingestion_batch(
            source_file_id=source_file_id,
            connection=connection,
        )

        connection.commit()

        try:
            with connection.cursor() as cursor:
                cursor.execute("SET LOCAL statement_timeout = '30min'")
                
            # Extract and load original records.
            transactions = extract_transactions(file_path)

            records_loaded = load_raw_transactions(
                transactions=transactions,
                source_file_id=source_file_id,
                batch_id=batch_id,
                connection=connection,
            )

            counts["records_extracted"] = records_loaded
            counts["records_loaded_raw"] = records_loaded

            # Read raw records, validate and transform them.
            processed_records = iter_processed_transactions(
                connection=connection,
                batch_id=batch_id,
                counts=counts,
            )

            # Load validated and transformed records.
            counts["records_loaded_processed"] = (
                load_processed_transactions(
                    records=processed_records,
                    source_file_id=source_file_id,
                    batch_id=batch_id,
                    connection=connection,
                )
            )

            # Update ingestion batch metadata.
            update_ingestion_batch(
                batch_id=batch_id,
                records_extracted=counts["records_extracted"],
                records_loaded_raw=counts["records_loaded_raw"],
                records_validated=counts["records_validated"],
                records_rejected=counts["records_rejected"],
                records_loaded_processed=counts[
                    "records_loaded_processed"
                ],
                status="completed",
                connection=connection,
            )

        except Exception:
            connection.rollback()

            with get_connection() as status_connection:
                update_ingestion_batch(
                    batch_id=batch_id,
                    records_extracted=counts["records_extracted"],
                    records_loaded_raw=0,
                    records_validated=0,
                    records_rejected=0,
                    records_loaded_processed=0,
                    status="failed",
                    connection=status_connection,
                )

            raise

    return counts
