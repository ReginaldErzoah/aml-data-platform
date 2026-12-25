from aml_data_platform.validate import is_valid_amount, is_valid_transaction


def test_is_valid_amount():
    assert is_valid_amount("500.00") is True
    assert is_valid_amount("0.001") is True
    assert is_valid_amount("-500.00") is True
    assert is_valid_amount("abc") is False
    assert is_valid_amount("") is False


def test_is_valid_transaction():
    valid_transaction = {"amount_received": "500.00", "amount_paid": "500.00"}
    assert is_valid_transaction(valid_transaction) is True

    invalid_paid_transaction = {"amount_received": "500.00", "amount_paid": "abc"}
    assert is_valid_transaction(invalid_paid_transaction) is False

    invalid_received_transaction = {"amount_received": "abc", "amount_paid": "500.00"}
    assert is_valid_transaction(invalid_received_transaction) is False

    both_invalid_transaction = {"amount_received": "abc", "amount_paid": "xyz"}
    assert is_valid_transaction(both_invalid_transaction) is False
