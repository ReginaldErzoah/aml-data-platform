from datetime import datetime
import math

REQUIRED_FIELDS = [
    "timestamp",
    "from_bank",
    "from_account",
    "to_bank",
    "to_account",
    "amount_received",
    "receiving_currency",
    "amount_paid",
    "payment_currency",
    "payment_format",
    "is_laundering",
]


def is_valid_amount(amount: str) -> bool:
    try:
        numeric_amount = float(amount)
        return math.isfinite(numeric_amount) and numeric_amount > 0
    except ValueError:
        return False


def has_required_fields(transaction: dict[str, str]) -> bool:
    for field in REQUIRED_FIELDS:
        if field not in transaction:
            return False

        if not transaction[field].strip():
            return False

    return True


def is_valid_timestamp(timestamp: str) -> bool:
    try:
        parsed_timestamp = datetime.strptime(timestamp, "%Y/%m/%d %H:%M")
        return parsed_timestamp.strftime("%Y/%m/%d %H:%M") == timestamp
    
    except ValueError:
        return False
    

def is_valid_laundering_label(label: str) -> bool:
    return label in {"0","1"}


def is_valid_transaction(transaction: dict[str, str]) -> bool:
    return (
        has_required_fields(transaction)
        and is_valid_amount(transaction["amount_received"])
        and is_valid_amount(transaction["amount_paid"])
        and is_valid_timestamp(transaction["timestamp"])
        and is_valid_laundering_label(transaction["is_laundering"])
    )
