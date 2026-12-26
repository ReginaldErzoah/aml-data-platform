
import logging
import time
from collections.abc import Iterable, Iterator
from pathlib import Path

from aml_data_platform.extract import extract_transactions
from aml_data_platform.validate import get_validation_errors
from aml_data_platform.transform import transform_transaction
from aml_data_platform.parquet_writer import write_transaction_outputs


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

    start_time = time.perf_counter()

    logger.info("Pipeline execution started.")
    logger.info("Input dataset: %s", file_path)

    if not file_path.is_file():
        logger.error("Dataset not found: %s", file_path)
        raise FileNotFoundError(
            f"Dataset not found: {file_path}"
        )

    output_root = Path("data/runs")

    counts = {
        "records_extracted": 0,
        "records_validated": 0,
        "records_rejected": 0,
        "records_loaded_processed": 0,
        "records_loaded_rejected": 0,
    }

    try:
        transactions = extract_transactions(file_path)

        classified_transactions = iter_transaction_records(
            transactions=transactions,
            counts=counts,
        )

        (
            counts["records_loaded_processed"],
            counts["records_loaded_rejected"],
            run_directory,
        ) = write_transaction_outputs(
            records=classified_transactions,
            output_root=output_root,
            batch_size=BATCH_SIZE,
        )

        duration = time.perf_counter() - start_time

        logger.info("Pipeline execution completed successfully.")
        logger.info("Output directory: %s", run_directory)

        for metric, value in counts.items():
            logger.info("%s: %s", metric, value)

        logger.info("Execution duration: %.2f seconds", duration)

        return counts

    except Exception:
        duration = time.perf_counter() - start_time

        logger.exception(
            "Pipeline execution failed after %.2f seconds.",
            duration,
        )

        raise
