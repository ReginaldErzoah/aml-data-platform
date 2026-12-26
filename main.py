from pathlib import Path

from aml_data_platform.pipeline import run_pipeline


def main():
    file_path = Path("data/raw/HI-Small_Trans.csv")

    counts = run_pipeline(file_path)

    print("\nPipeline execution completed.")
    print("-" * 35)

    for metric, value in counts.items():
        print(f"{metric}: {value}")


if __name__ == "__main__":
    main()
