import os
from pathlib import Path

import duckdb
from dotenv import load_dotenv

from aml_data_platform.parquet_writer import verify_published_run


load_dotenv()


def _sql_string(value: str) -> str:
    """Escape a value for use as a SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def _get_r2_object_uri(object_path: str, bucket_name: str) -> str:
    """Convert an R2 object path into an S3-compatible URI."""

    if object_path.startswith("s3://"):
        return object_path

    if object_path.startswith(f"{bucket_name}/"):
        return f"s3://{object_path}"

    return f"s3://{bucket_name}/{object_path.lstrip('/')}"


def get_analytics_connection() -> duckdb.DuckDBPyConnection:
    """
    Create a DuckDB connection to the latest published R2 datasets.
    """

    # Retrieve and verify the latest published dataset.
    publication = verify_published_run()

    processed_file = publication["processed_file"]
    rejected_file = publication["rejected_file"]

    if not isinstance(processed_file, str):
        raise ValueError("Invalid processed file path in publication.")

    if not isinstance(rejected_file, str):
        raise ValueError("Invalid rejected file path in publication.")

    # Retrieve R2 configuration.
    account_id = os.getenv("R2_ACCOUNT_ID")
    access_key = os.getenv("R2_ACCESS_KEY_ID")
    secret_key = os.getenv("R2_SECRET_ACCESS_KEY")
    bucket_name = os.getenv("R2_BUCKET_NAME")

    if account_id is None:
        raise ValueError("Missing R2_ACCOUNT_ID.")

    if access_key is None:
        raise ValueError("Missing R2_ACCESS_KEY_ID.")

    if secret_key is None:
        raise ValueError("Missing R2_SECRET_ACCESS_KEY.")

    if bucket_name is None:
        raise ValueError("Missing R2_BUCKET_NAME.")

    processed_uri = _get_r2_object_uri(processed_file, bucket_name)
    rejected_uri = _get_r2_object_uri(rejected_file, bucket_name)

    # Create the local DuckDB database.
    database_path = Path("data/analytics.duckdb")
    database_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    connection = duckdb.connect(
        database=str(database_path),
    )

    try:
        # Enable DuckDB's S3-compatible storage support.
        connection.execute("INSTALL httpfs")
        connection.execute("LOAD httpfs")

        # Configure access to Cloudflare R2.
        connection.execute(
            f"""
            CREATE OR REPLACE SECRET r2_secret (
                TYPE S3,
                KEY_ID {_sql_string(access_key)},
                SECRET {_sql_string(secret_key)},
                REGION 'auto',
                ENDPOINT {_sql_string(
                    f"{account_id}.r2.cloudflarestorage.com"
                )},
                URL_STYLE 'path',
                USE_SSL true
            )
            """
        )

        # Create analytics views over the R2 Parquet objects.
        connection.execute(
            f"""
            CREATE OR REPLACE VIEW processed_transactions AS
            SELECT *
            FROM read_parquet({_sql_string(processed_uri)})
            """
        )

        connection.execute(
            f"""
            CREATE OR REPLACE VIEW rejected_transactions AS
            SELECT *
            FROM read_parquet({_sql_string(rejected_uri)})
            """
        )

    except Exception:
        connection.close()
        raise

    return connection
