def is_valid_amount(amount:str) -> bool:
    try:
        float(amount)
        return True
    except ValueError:
        return False

def is_valid_transaction(transaction: dict[str,str]) -> bool:
    return(
        is_valid_amount(transaction["amount_received"]) and 
        is_valid_amount(transaction["amount_paid"])
    )
