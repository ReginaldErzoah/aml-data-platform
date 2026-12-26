
from pathlib import Path

import duckdb

from aml_data_platform.parquet_writer import verify_published_run


def get_analytics_connection(
    output_root: Path = Path("data/runs"),
) -> duckdb.DuckDBPyConnection:
    """
    Create a DuckDB connection to the latest published datasets.
    """

    publication = verify_published_run(output_root)

    processed_file = str(
        Path(str(publication["processed_file"])).resolve()
    ).replace("\\", "/")

    rejected_file = str(
        Path(str(publication["rejected_file"])).resolve()
    ).replace("\\", "/")

    processed_file = processed_file.replace("'", "''")
    rejected_file = rejected_file.replace("'", "''")

    database_path = Path("data/analytics.duckdb")
    database_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    connection = duckdb.connect(
        database=str(database_path),
    )

    try:
        connection.execute(
            f"""
            CREATE OR REPLACE VIEW processed_transactions AS
            SELECT *
            FROM read_parquet('{processed_file}')
            """
        )

        connection.execute(
            f"""
            CREATE OR REPLACE VIEW rejected_transactions AS
            SELECT *
            FROM read_parquet('{rejected_file}')
            """
        )

    except Exception:
        connection.close()
        raise

    return connection
