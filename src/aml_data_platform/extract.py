import csv
from pathlib import Path

file_path = Path("data/raw/HI-Small_Trans.csv")

def extract_transaction(file_path: Path):
    if not file_path.is_file():
        raise FileNotFoundError(f"Dataset not found: {file_path}")

    with file_path.open("r",encoding="utf-8",newline="") as file:
        pass