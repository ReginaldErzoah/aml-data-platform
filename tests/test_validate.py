from aml_data_platform.validate import is_valid_amount, is_valid_transaction


def test_is_valid_amount():
    assert is_valid_amount("500.00") is True
    assert is_valid_amount("0.001") is True
    assert is_valid_amount("-500.00") is True
    assert is_valid_amount("abc") is False
    assert is_valid_amount("") is False


def test_is_valid_transaction():
    transaction = {"amount_received": "500.00", "amount_paid":"500.00"}
    
    assert is_valid_transaction(transaction) is True