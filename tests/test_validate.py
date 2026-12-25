from aml_data_platform.validate import (
    has_required_fields,
    is_valid_amount,
    is_valid_laundering_label,
    is_valid_timestamp,
    is_valid_transaction,
)


def test_is_valid_amount():
    assert is_valid_amount("500.00") is True
    assert is_valid_amount("0.001") is True

    assert is_valid_amount("-500.00") is False
    assert is_valid_amount("0") is False
    assert is_valid_amount("0.00") is False

    assert is_valid_amount("abc") is False
    assert is_valid_amount("") is False
    assert is_valid_amount("NaN") is False
    assert is_valid_amount("inf") is False
    assert is_valid_amount("-inf") is False


def test_has_required_fields():
    valid_fields = {
        "timestamp": "2022/09/01 00:20",
        "from_bank": "010",
        "from_account": "8000EBD30",
        "to_bank": "010",
        "to_account": "8000F5340",
        "amount_received": "3697.34",
        "receiving_currency": "US Dollar",
        "amount_paid": "3697.34",
        "payment_currency": "US Dollar",
        "payment_format": "Reinvestment",
        "is_laundering": "0",
    }
    assert has_required_fields(valid_fields) is True

    invalid_fields = {
        "timestamp": "2022/09/01 00:20",
        "from_bank": " ",
        "to_bank": "010",
        "to_account": "8000F5340",
        "amount_received": "3697.34",
        "receiving_currency": "US Dollar",
        "amount_paid": "3697.34",
        "payment_currency": "US Dollar",
        "payment_format": "Reinvestment",
        "is_laundering": "0",
    }

    assert has_required_fields(invalid_fields) is False


def test_is_valid_timestamp():
    assert is_valid_timestamp("2022/09/01 00:20") is True
    assert is_valid_timestamp("2022/02/30 00:20") is False
    assert is_valid_timestamp("2022-09-01 00:20") is False
    assert is_valid_timestamp("2022/09/01 25:00") is False
    assert is_valid_timestamp("") is False


def test_is_valid_laundering_label():
    assert is_valid_laundering_label("0") is True
    assert is_valid_laundering_label("1") is True
    assert is_valid_laundering_label("2") is False
    assert is_valid_laundering_label("yes") is False
    assert is_valid_laundering_label("") is False


def test_is_valid_transaction():
    valid_transaction = {
        "timestamp": "2022/09/01 00:20",
        "from_bank": "010",
        "from_account": "8000EBD30",
        "to_bank": "010",
        "to_account": "8000F5340",
        "amount_received": "500.00",
        "receiving_currency": "US Dollar",
        "amount_paid": "500.00",
        "payment_currency": "US Dollar",
        "payment_format": "Cheque",
        "is_laundering": "0",
    }

    assert is_valid_transaction(valid_transaction) is True

    invalid_paid_transaction = valid_transaction.copy()
    invalid_paid_transaction["amount_paid"] = "abc"
    assert is_valid_transaction(invalid_paid_transaction) is False

    invalid_received_transaction = valid_transaction.copy()
    invalid_received_transaction["amount_received"] = "abc"
    assert is_valid_transaction(invalid_received_transaction) is False

    both_invalid_transaction = valid_transaction.copy()
    both_invalid_transaction["amount_received"] = "abc"
    both_invalid_transaction["amount_paid"] = "xyz"
    assert is_valid_transaction(both_invalid_transaction) is False

    invalid_negative_amount = valid_transaction.copy()
    invalid_negative_amount["amount_received"] = "-500.00"
    assert is_valid_transaction(invalid_negative_amount) is False

    invalid_zero_amount = valid_transaction.copy()
    invalid_zero_amount["amount_paid"] = "0.00"
    assert is_valid_transaction(invalid_zero_amount) is False

    invalid_timestamp_transaction = valid_transaction.copy()
    invalid_timestamp_transaction["timestamp"] = "2022/02/30 00:20"
    assert is_valid_transaction(invalid_timestamp_transaction) is False

    invalid_laundering_label = valid_transaction.copy()
    invalid_laundering_label["is_laundering"] = "2"
    assert is_valid_transaction(invalid_laundering_label) is False
