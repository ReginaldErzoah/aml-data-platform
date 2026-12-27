from datetime import datetime
from decimal import Decimal

TEXT_FIELDS = [
    "receiving_currency",
    "payment_currency",
    "payment_format",
]

AMOUNT_QUANTUM = Decimal("0.000001")


def transform_transaction(transaction: dict[str, str]) -> dict[str, object]:
    transformed: dict[str, object] = {
        key: value for key, value in transaction.items()
    }

    transformed["timestamp"] = datetime.strptime(
        transaction["timestamp"],
        "%Y/%m/%d %H:%M",
    )

    transformed["amount_received"] = Decimal(
        transaction["amount_received"]
    ).quantize(AMOUNT_QUANTUM)

    transformed["amount_paid"] = Decimal(
        transaction["amount_paid"]
    ).quantize(AMOUNT_QUANTUM)

    transformed["is_laundering"] = int(
        transaction["is_laundering"]
    )

    for field in TEXT_FIELDS:
        transformed[field] = transaction[field].strip()

    return transformed
