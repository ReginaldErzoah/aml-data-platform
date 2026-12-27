import json
import os
import tempfile
from pathlib import Path

from aml_data_platform.database import get_connection


def _get_metadata_values(
    metadata: dict[str, object],
) -> dict[str, object]:
    """Extract database fields from pipeline execution metadata."""

    counts = metadata["counts"]
    error = metadata.get("error")

    if not isinstance(counts, dict):
        raise ValueError("Invalid pipeline counts metadata.")

    if not isinstance(error, dict) and error is not None:
        raise ValueError("Invalid pipeline error metadata.")

    return {
        "run_id": metadata["run_id"],
        "status": metadata["status"],
        "input_file": metadata["input_file"],
        "output_location": metadata.get("output_location"),
        "started_at": metadata["started_at"],
        "finished_at": metadata.get("finished_at"),
        "duration_seconds": metadata.get("duration_seconds"),
        "records_extracted": counts.get("records_extracted", 0),
        "records_validated": counts.get("records_validated", 0),
        "records_rejected": counts.get("records_rejected", 0),
        "records_loaded_processed": counts.get(
            "records_loaded_processed", 0
        ),
        "records_loaded_rejected": counts.get(
            "records_loaded_rejected", 0
        ),
        "error_type": error.get("type") if error else None,
        "error_message": error.get("message") if error else None,
    }


def create_pipeline_run(
    metadata: dict[str, object],
) -> None:
    """Create a new pipeline execution record in Supabase."""

    values = _get_metadata_values(metadata)

    with get_connection() as connection:
        connection.execute(
            """
            INSERT INTO aml.pipeline_runs (
                run_id,
                status,
                input_file,
                output_location,
                started_at,
                finished_at,
                duration_seconds,
                records_extracted,
                records_validated,
                records_rejected,
                records_loaded_processed,
                records_loaded_rejected,
                error_type,
                error_message
            )
            VALUES (
                %(run_id)s,
                %(status)s,
                %(input_file)s,
                %(output_location)s,
                %(started_at)s,
                %(finished_at)s,
                %(duration_seconds)s,
                %(records_extracted)s,
                %(records_validated)s,
                %(records_rejected)s,
                %(records_loaded_processed)s,
                %(records_loaded_rejected)s,
                %(error_type)s,
                %(error_message)s
            )
            """,
            values,
        )


def update_pipeline_run(
    metadata: dict[str, object],
) -> None:
    """Update an existing pipeline execution record in Supabase."""

    values = _get_metadata_values(metadata)

    with get_connection() as connection:
        cursor = connection.execute(
            """
            UPDATE aml.pipeline_runs
            SET
                status = %(status)s,
                input_file = %(input_file)s,
                output_location = %(output_location)s,
                started_at = %(started_at)s,
                finished_at = %(finished_at)s,
                duration_seconds = %(duration_seconds)s,
                records_extracted = %(records_extracted)s,
                records_validated = %(records_validated)s,
                records_rejected = %(records_rejected)s,
                records_loaded_processed = %(records_loaded_processed)s,
                records_loaded_rejected = %(records_loaded_rejected)s,
                error_type = %(error_type)s,
                error_message = %(error_message)s,
                updated_at = NOW()
            WHERE run_id = %(run_id)s
            """,
            values,
        )

        if cursor.rowcount == 0:
            raise ValueError(
                f"Pipeline run not found: {values['run_id']}"
            )


def write_run_metadata(
    metadata: dict[str, object],
    output_directory: Path = Path("logs/runs"),
) -> Path:
    """Write pipeline execution metadata to a local JSON file."""

    output_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    run_id = metadata["run_id"]

    output_path = output_directory / f"run_{run_id}.json"

    temporary_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=output_directory,
            prefix=".run-",
            suffix=".tmp",
            delete=False,
        ) as file:

            temporary_path = Path(file.name)

            json.dump(
                metadata,
                file,
                indent=4,
            )

            file.flush()
            os.fsync(file.fileno())

        os.replace(
            temporary_path,
            output_path,
        )

        return output_path

    except Exception:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)

        raise
