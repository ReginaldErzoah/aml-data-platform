from datetime import datetime


def transform_transaction(transaction: dict[str,str]) -> dict[str,object]:
    transformed: dict[str,object] = {key:value for key,value in transaction.items()}
    
    transformed["timestamp"] = datetime.strptime(transaction["timestamp"],"%Y/%m/%d %H:%M")

    return transformed