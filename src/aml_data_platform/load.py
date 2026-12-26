from collections.abc import Iterable
import psycopg


def load_raw_transactions(
    transaction: Iterable[dict[str, str]],
    source_file_id: int,
    batch_id: int,
    connection: psycopg.Connection,
) -> int:
    pass
