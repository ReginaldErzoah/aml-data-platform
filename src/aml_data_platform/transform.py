from datetime import datetime
from decimal import Decimal


def transform_transaction(transaction: dict[str,str]) -> dict[str,object]:
    transformed: dict[str,object] = {key:value for key,value in transaction.items()}

    transformed["timestamp"] = datetime.strptime(transaction["timestamp"],"%Y/%m/%d %H:%M")

    transformed["amount_received"] = Decimal(transaction["amount_received"])

    transformed["amount_paid"] = Decimal(transaction["amount_paid"])

    transformed["is_laundering"] = int(transaction["is_laundering"])

    return transformed