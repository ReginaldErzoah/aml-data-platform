from pathlib import Path

from aml_data_platform.pipeline import run_pipeline
from aml_data_platform.parquet_writer import verify_published_run
from aml_data_platform.logging_config import configure_logging


def main():
    configure_logging()

    file_path = Path("data/raw/HI-Small_Trans.csv")

    counts = run_pipeline(file_path)

    print("\nPipeline execution completed.")

    for metric, value in counts.items():
        print(f"{metric}: {value}")

    verification = verify_published_run(
        Path("data/runs")
        )

    print("\nPublication verification:")
    for key, value in verification.items():
        print(f"{key}: {value}")

if __name__ == "__main__":
    main()