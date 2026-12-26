from collections.abc import Iterable
import psycopg


def register_source_file(file_name:str, file_format:str,file_size_bytes:str,checksum:str,source_name:str,connection:psycopg.Connection) -> int:
    query = """
        INSERT INTO metadata.source_files(
        file_name,file_format,file_size_bytes,checksum,source_name)
        VALUES(%s,%s,%s,%s,%s)
        ON CONFLICT (checksum) DO NOTHING
        RETURNING source_file_id;
        """
