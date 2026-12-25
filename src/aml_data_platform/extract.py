import csv
from pathlib import Path

file_path = Path("data/raw/HI-Small_Trans.csv")

OUTPUT_HEADERS = ["timestamp","from_bank","from_account","to_bank","to_account","amount_received","receiving_currency","amount_paid","payment_currency","payment_format","is_laundering"]

SOURCE_HEADERS = ["Timestamp","From Bank","Account","To Bank","Account","Amount Received","Receiving Currency","Amount Paid","Payment Currency","Payment Format","Is Laundering",]

def extract_transaction(file_path: Path):
    if not file_path.is_file():
        raise FileNotFoundError(f"Dataset not found: {file_path}")

    with file_path.open("r",encoding="utf-8",newline="") as file:
        reader = csv.reader(file)
        source_headers = next(reader)

        if source_headers != SOURCE_HEADERS:
            raise ValueError("Unexpected source CSV schema.")
        
        for row in reader:
            if len(row) != len(OUTPUT_HEADERS):
                raise ValueError("Transaction row has an unexpected number of columns.")
            
            transaction = dict(zip(OUTPUT_HEADERS,row))
            print(transaction)
            break


extract_transaction(file_path)

