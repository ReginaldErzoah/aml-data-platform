import argparse
from pathlib import Path

from aml_data_platform.pipeline import run_pipeline
from aml_data_platform.parquet_writer import verify_published_run
from aml_data_platform.logging_config import configure_logging


def main():
    parser = argparse.ArgumentParser(
        description="Run the AML data processing pipeline."
    )

    parser.add_argument(
        "file_path",
        type=Path,
        help="Path to the raw CSV file to process.",
    )

    args = parser.parse_args()

    if not args.file_path.is_file():
        parser.error(f"Input file does not exist: {args.file_path}")

    configure_logging()

    counts = run_pipeline(args.file_path)

    print("\nPipeline execution completed.")

    for metric, value in counts.items():
        print(f"{metric}: {value}")

    verification = verify_published_run()

    print("\nR2 publication verification:")

    for key, value in verification.items():
        print(f"{key}: {value}")


if __name__ == "__main__":
    main()
