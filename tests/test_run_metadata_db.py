from datetime import datetime, timezone
from uuid import uuid4

from aml_data_platform.database import get_connection
from aml_data_platform.run_metadata import (
    create_pipeline_run,
    update_pipeline_run,
)


def test_pipeline_metadata_database_integration():
    """Test creating and updating a pipeline run in Supabase."""

    run_id = uuid4()

    started_at = datetime.now(timezone.utc)

    metadata = {
        "run_id": str(run_id),
        "status": "running",
        "input_file": "data/raw/test_transactions.csv",
        "output_location": None,
        "started_at": started_at.isoformat(),
        "finished_at": None,
        "duration_seconds": None,
        "counts": {
            "records_extracted": 0,
            "records_validated": 0,
            "records_rejected": 0,
            "records_loaded_processed": 0,
            "records_loaded_rejected": 0,
        },
        "error": None,
    }

    # Create the initial execution record.
    create_pipeline_run(metadata)

    try:
        finished_at = datetime.now(timezone.utc)

        metadata.update({
            "status": "success",
            "output_location": (
                f"r2://aml-data/runs/{run_id.hex}"
            ),
            "finished_at": finished_at.isoformat(),
            "duration_seconds": 2.5,
            "counts": {
                "records_extracted": 10,
                "records_validated": 9,
                "records_rejected": 1,
                "records_loaded_processed": 9,
                "records_loaded_rejected": 1,
            },
        })

        # Update the execution record.
        update_pipeline_run(metadata)

        # Retrieve the record directly from PostgreSQL.
        with get_connection() as connection:
            result = connection.execute(
                """
                SELECT
                    run_id,
                    status,
                    input_file,
                    output_location,
                    records_extracted,
                    records_validated,
                    records_rejected,
                    records_loaded_processed,
                    records_loaded_rejected,
                    duration_seconds
                FROM aml.pipeline_runs
                WHERE run_id = %s
                """,
                (run_id,),
            ).fetchone()

        assert result is not None
        assert result[0] == run_id
        assert result[1] == "success"
        assert result[2] == "data/raw/test_transactions.csv"
        assert result[3] == (
            f"r2://aml-data/runs/{run_id.hex}"
        )
        assert result[4] == 10
        assert result[5] == 9
        assert result[6] == 1
        assert result[7] == 9
        assert result[8] == 1
        assert float(result[9]) == 2.5

    finally:
        # Remove the test record.
        with get_connection() as connection:
            connection.execute(
                """
                DELETE FROM aml.pipeline_runs
                WHERE run_id = %s
                """,
                (run_id,),
            )
