from aml_data_platform.validate import is_valid_amount

def test_is_valid_amount():
    assert is_valid_amount("500.00") is True
    assert is_valid_amount("0.001") is True
    assert is_valid_amount("-500.00") is True
    assert is_valid_amount("abc") is False
    assert is_valid_amount("") is False