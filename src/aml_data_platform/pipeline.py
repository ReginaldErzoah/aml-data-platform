import logging
import time
import uuid

from collections.abc import Iterable, Iterator
from datetime import datetime, timezone
from pathlib import Path

from aml_data_platform.extract import extract_transactions
from aml_data_platform.validate import get_validation_errors
from aml_data_platform.transform import transform_transaction
from aml_data_platform.parquet_writer import write_transaction_outputs
from aml_data_platform.run_metadata import (
    create_pipeline_run,
    update_pipeline_run,
    write_run_metadata,
)


logger = logging.getLogger(__name__)

BATCH_SIZE = 10_000


def iter_transaction_records(
    transactions: Iterable[dict[str, str]],
    counts: dict[str, int],
) -> Iterator[
    tuple[
        dict[str, object] | None,
        dict[str, object] | None,
    ]
]:
    """
    Validate and transform transactions one at a time.

    Valid transactions are yielded as processed records.
    Invalid transactions are yielded as rejected records.

    Source row numbering starts at 1 for the first
    extracted transaction.
    """

    for source_row_number, transaction in enumerate(
        transactions,
        start=1,
    ):
        counts["records_extracted"] += 1

        validation_errors = get_validation_errors(transaction)

        if validation_errors:
            counts["records_rejected"] += 1

            rejected_record = {
                "source_row_number": source_row_number,
                **transaction,
                "rejection_reason": "; ".join(validation_errors),
            }

            yield None, rejected_record
            continue

        counts["records_validated"] += 1

        transformed = transform_transaction(transaction)

        processed_record = {
            "source_row_number": source_row_number,
            **transformed,
        }

        yield processed_record, None


def run_pipeline(
    file_path: Path,
) -> dict[str, int]:
    """
    Execute the complete extraction, validation,
    transformation, and direct-to-R2 publication pipeline.

    Track execution metadata in Supabase and retain
    a local JSON audit record.
    """

    run_id = uuid.uuid4().hex

    start_time = time.perf_counter()
    started_at = datetime.now(timezone.utc)

    logger.info("Pipeline execution started.")
    logger.info("Run ID: %s", run_id)
    logger.info("Input dataset: %s", file_path)

    counts = {
        "records_extracted": 0,
        "records_validated": 0,
        "records_rejected": 0,
        "records_loaded_processed": 0,
        "records_loaded_rejected": 0,
    }

    output_location = None

    # Register the run before processing begins.
    running_metadata = {
        "run_id": run_id,
        "status": "running",
        "started_at": started_at.isoformat(),
        "finished_at": None,
        "duration_seconds": None,
        "input_file": str(file_path),
        "output_location": None,
        "counts": counts.copy(),
        "error": None,
    }

    create_pipeline_run(running_metadata)

    logger.info(
        "Pipeline run registered in Supabase."
    )

    try:
        if not file_path.is_file():
            raise FileNotFoundError(
                f"Dataset not found: {file_path}"
            )

        transactions = extract_transactions(file_path)

        classified_transactions = iter_transaction_records(
            transactions=transactions,
            counts=counts,
        )

        (
            counts["records_loaded_processed"],
            counts["records_loaded_rejected"],
            output_location,
        ) = write_transaction_outputs(
            records=classified_transactions,
            batch_size=BATCH_SIZE,
            run_id=run_id,
        )

    except Exception as error:
        finished_at = datetime.now(timezone.utc)
        duration = time.perf_counter() - start_time

        failure_metadata = {
            "run_id": run_id,
            "status": "failed",
            "started_at": started_at.isoformat(),
            "finished_at": finished_at.isoformat(),
            "duration_seconds": round(duration, 3),
            "input_file": str(file_path),
            "output_location": output_location,
            "counts": counts.copy(),
            "error": {
                "type": type(error).__name__,
                "message": str(error),
            },
        }

        logger.exception(
            "Pipeline execution failed after %.2f seconds.",
            duration,
        )

        # Update the Supabase run record.
        try:
            update_pipeline_run(failure_metadata)

            logger.info(
                "Failure metadata updated in Supabase."
            )

        except Exception:
            logger.exception(
                "Could not update failure metadata in Supabase. "
                "Run ID: %s",
                run_id,
            )

        # Retain a local audit record.
        try:
            metadata_path = write_run_metadata(
                failure_metadata
            )

            logger.info(
                "Failure metadata saved to: %s",
                metadata_path,
            )

        except Exception:
            logger.exception(
                "Could not save failure run metadata."
            )

        raise

    finished_at = datetime.now(timezone.utc)
    duration = time.perf_counter() - start_time

    success_metadata = {
        "run_id": run_id,
        "status": "success",
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "duration_seconds": round(duration, 3),
        "input_file": str(file_path),
        "output_location": output_location,
        "counts": counts.copy(),
        "error": None,
    }

    logger.info(
        "Data processing and R2 publication completed."
    )

    logger.info("Output location: %s", output_location)

    for metric, value in counts.items():
        logger.info("%s: %s", metric, value)

    logger.info(
        "Execution duration: %.2f seconds",
        duration,
    )

    # Update the Supabase run record.
    try:
        update_pipeline_run(success_metadata)

        logger.info(
            "Success metadata updated in Supabase."
        )

    except Exception:
        logger.exception(
            "Data publication succeeded, but Supabase "
            "metadata could not be updated. Run ID: %s",
            run_id,
        )

    # Retain a local audit record.
    try:
        metadata_path = write_run_metadata(
            success_metadata
        )

        logger.info(
            "Run metadata saved to: %s",
            metadata_path,
        )

    except Exception:
        logger.exception(
            "Data processing succeeded, but local success "
            "metadata could not be saved. Run ID: %s",
            run_id,
        )

    return counts
