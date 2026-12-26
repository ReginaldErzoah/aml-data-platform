from collections.abc import Iterable
import psycopg


def register_source_file(file_name:str, file_format:str,file_size_bytes:int,checksum:str,source_name:str,connection:psycopg.Connection) -> int:
    query = """
        INSERT INTO metadata.source_files(
        file_name,file_format,file_size_bytes,checksum,source_name)
        VALUES(%s,%s,%s,%s,%s)
        ON CONFLICT (checksum) DO NOTHING
        RETURNING source_file_id;
        """

    with connection.cursor() as cursor:
        cursor.execute(
            query,(file_name,file_format,file_size_bytes,checksum,source_name)
        )

        result = cursor.fetchone()

        if result is not None:
            return result[0]

        cursor.execute("""
            SELECT source_file_id
            FROM metadata.source_files
            WHERE checksum = %s;
            """,
            (checksum,)
        )

        result = cursor.fetchone()

        if result is None:
            raise RuntimeError("Source file could not be registered or retrieved.")
        return result[0]


def create_ingestion_batch(source_file_id:int, connection:psycopg.Connection) -> int:
    query ="""
        INSERT INTO metadata.ingestion_batches (
        source_file_id)
        VALUES (%s)
        RETURNING batch_id;
        """

    with connection.cursor() as cursor:
        cursor.execute(query,(source_file_id,))

        result = cursor.fetchone()

        if result is None:
            raise RuntimeError("Failed to create ingestion batch.")
        return result[0]


def load_raw_transactions():
    pass