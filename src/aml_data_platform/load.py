
from collections.abc import Iterable

import psycopg


def register_source_file(
    file_name: str,
    file_format: str,
    file_size_bytes: int,
    checksum: str,
    source_name: str,
    connection: psycopg.Connection,
) -> int:
    query = """
        INSERT INTO metadata.source_files (
            file_name,
            file_format,
            file_size_bytes,
            checksum,
            source_name
        )
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (checksum) DO NOTHING
        RETURNING source_file_id;
    """

    with connection.cursor() as cursor:
        cursor.execute(
            query,
            (file_name, file_format, file_size_bytes, checksum, source_name),
        )

        result = cursor.fetchone()

        if result is not None:
            return result[0]

        cursor.execute(
            """
            SELECT source_file_id
            FROM metadata.source_files
            WHERE checksum = %s;
            """,
            (checksum,),
        )

        result = cursor.fetchone()

        if result is None:
            raise RuntimeError(
                "Source file could not be registered or retrieved."
            )

        return result[0]


def create_ingestion_batch(
    source_file_id: int,
    connection: psycopg.Connection,
) -> int:
    query = """
        INSERT INTO metadata.ingestion_batches (
            source_file_id
        )
        VALUES (%s)
        RETURNING batch_id;
    """

    with connection.cursor() as cursor:
        cursor.execute(query, (source_file_id,))

        result = cursor.fetchone()

        if result is None:
            raise RuntimeError("Failed to create ingestion batch.")

        return result[0]


def load_raw_transactions(
    transactions: Iterable[dict[str, str]],
    source_file_id: int,
    batch_id: int,
    connection: psycopg.Connection,
) -> int:
    query = """
        COPY raw.transactions (
            source_file_id,
            batch_id,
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
        )
        FROM STDIN;
    """

    records_loaded = 0

    with connection.cursor() as cursor:
        with cursor.copy(query) as copy:
            for row_number, transaction in enumerate(
                transactions,
                start=2,
            ):
                copy.write_row(
                    (
                        source_file_id,
                        batch_id,
                        row_number,
                        transaction["timestamp"],
                        transaction["from_bank"],
                        transaction["from_account"],
                        transaction["to_bank"],
                        transaction["to_account"],
                        transaction["amount_received"],
                        transaction["receiving_currency"],
                        transaction["amount_paid"],
                        transaction["payment_currency"],
                        transaction["payment_format"],
                        transaction["is_laundering"],
                    )
                )

                records_loaded += 1

    return records_loaded


def load_processed_transactions(
    transactions: Iterable[dict[str, object]],
    raw_transaction_ids: Iterable[int],
    source_file_id: int,
    batch_id: int,
    connection: psycopg.Connection,
) -> int:
    query = """
        INSERT INTO processed.transactions (
            raw_transaction_id,
            source_file_id,
            batch_id,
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
        )
        VALUES (
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s
        );
    """

    records_loaded = 0

    with connection.cursor() as cursor:
        for row_number, (transaction, raw_id) in enumerate(
            zip(transactions, raw_transaction_ids, strict=True),
            start=2,
        ):
            cursor.execute(
                query,
                (
                    raw_id,
                    source_file_id,
                    batch_id,
                    row_number,
                    transaction["timestamp"],
                    transaction["from_bank"],
                    transaction["from_account"],
                    transaction["to_bank"],
                    transaction["to_account"],
                    transaction["amount_received"],
                    transaction["receiving_currency"],
                    transaction["amount_paid"],
                    transaction["payment_currency"],
                    transaction["payment_format"],
                    transaction["is_laundering"],
                ),
            )

            records_loaded += 1

    return records_loaded


def update_ingestion_batch(
    batch_id: int,
    records_extracted: int,
    records_loaded_raw: int,
    records_validated: int,
    records_rejected: int,
    records_loaded_processed: int,
    status: str,
    connection: psycopg.Connection,
) -> None:
    if status not in {"completed", "failed"}:
        raise ValueError("Status must be 'completed' or 'failed'.")

    query = """
        UPDATE metadata.ingestion_batches
        SET
            completed_at = CURRENT_TIMESTAMP,
            status = %s,
            records_extracted = %s,
            records_loaded_raw = %s,
            records_validated = %s,
            records_rejected = %s,
            records_loaded_processed = %s
        WHERE batch_id = %s;
    """

    with connection.cursor() as cursor:
        cursor.execute(
            query,
            (
                status,
                records_extracted,
                records_loaded_raw,
                records_validated,
                records_rejected,
                records_loaded_processed,
                batch_id,
            ),
        )

        if cursor.rowcount == 0:
            raise ValueError(
                f"Ingestion batch with ID {batch_id} was not found."
            )
