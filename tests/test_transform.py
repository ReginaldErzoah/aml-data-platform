from datetime import datetime

from aml_data_platform.transform import transform_transaction


def test_transform_timestamp():
    transaction = {
    "timestamp": "2022/09/01 00:20",
    "from_bank": "010",
    "amount_received": "3697.34",
    }

    transformed = transform_transaction(transaction)
    assert transformed["timestamp"] == datetime(2022,9,1,0,20)
    assert transaction["timestamp"] == "2022/09/01 00:20"