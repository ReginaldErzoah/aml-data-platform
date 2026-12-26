from datetime import datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq

from aml_data_platform.parquet_writer import (
    write_parquet,
    TRANSACTION_SCHEMA,
)


def test_write_parquet(tmp_path):
    records = [
        {
            "source_row_number": 1,
            "timestamp": datetime(2022, 9, 1, 0, 20),
            "from_bank": "20",
            "from_account": "123456",
            "to_bank": "10",
            "to_account": "987654",
            "amount_received": Decimal("3697.34"),
            "receiving_currency": "US Dollar",
            "amount_paid": Decimal("3697.34"),
            "payment_currency": "US Dollar",
            "payment_format": "ACH",
            "is_laundering": 0,
        },
        {
            "source_row_number": 2,
            "timestamp": datetime(2022, 9, 1, 0, 21),
            "from_bank": "20",
            "from_account": "223456",
            "to_bank": "10",
            "to_account": "887654",
            "amount_received": Decimal("100.50"),
            "receiving_currency": "US Dollar",
            "amount_paid": Decimal("100.50"),
            "payment_currency": "US Dollar",
            "payment_format": "ACH",
            "is_laundering": 1,
        },
    ]

    output_path = tmp_path / "transactions.parquet"

    records_written = write_parquet(
        records=records,
        output_path=output_path,
    )

    assert records_written == 2
    assert output_path.is_file()

    table = pq.read_table(output_path)

    assert table.num_rows == 2
    assert table.schema.equals(TRANSACTION_SCHEMA)

    assert (
        table.schema.field("amount_received").type
        == pa.decimal128(18, 2)
    )

    loaded_records = table.to_pylist()

    assert loaded_records[0]["source_row_number"] == 1
    assert loaded_records[0]["amount_received"] == Decimal("3697.34")
    assert loaded_records[1]["source_row_number"] == 2
    assert loaded_records[1]["is_laundering"] == 1
