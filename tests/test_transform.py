from datetime import datetime
from decimal import Decimal

from aml_data_platform.transform import transform_transaction


def test_transform_timestamp():
    transaction = {
        "timestamp": "2022/09/01 00:20",
        "from_bank": "010",
        "amount_received": "3697.34",
        "amount_paid": "3697.34",
        "is_laundering": "1",
        "receiving_currency": " US Dollar ",
        "payment_currency": " US Dollar ",
        "payment_format": " Cheque ",
    }

    transformed = transform_transaction(transaction)

    assert transformed["timestamp"] == datetime(2022, 9, 1, 0, 20)
    assert transaction["timestamp"] == "2022/09/01 00:20"

    assert transformed["amount_received"] == Decimal("3697.34")
    assert transformed["amount_paid"] == Decimal("3697.34")
    assert transaction["amount_received"] == "3697.34"
    assert transaction["amount_paid"] == "3697.34"

    assert transformed["is_laundering"] == 1
    assert isinstance(transformed["is_laundering"], int)
    assert transaction["is_laundering"] == "1"

    assert transformed["receiving_currency"] == "US Dollar"
    assert transformed["payment_currency"] == "US Dollar"
    assert transformed["payment_format"] == "Cheque"
    assert transaction["payment_format"] == " Cheque "
