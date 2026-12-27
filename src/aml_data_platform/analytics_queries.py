
from aml_data_platform.analytics import get_analytics_connection


def analyse_transactions_by_currency(connection):
    result = connection.execute(
        """
        SELECT
            payment_currency,
            COUNT(*) AS transaction_count,
            SUM(amount_paid) AS total_amount,
            AVG(amount_paid) AS average_amount,
            MIN(amount_paid) AS minimum_amount,
            MAX(amount_paid) AS maximum_amount
        FROM processed_transactions
        GROUP BY payment_currency
        ORDER BY transaction_count DESC
        """
    ).fetchall()

    print("\nTransaction Analysis by Currency:")
    print("-" * 75)

    for row in result:
        (
            currency,
            transaction_count,
            total_amount,
            average_amount,
            minimum_amount,
            maximum_amount,
        ) = row

        print(f"\nCurrency: {currency}")
        print(f"Transaction count: {transaction_count}")
        print(f"Total amount: {total_amount}")
        print(f"Average amount: {average_amount}")
        print(f"Minimum amount: {minimum_amount}")
        print(f"Maximum amount: {maximum_amount}")


def analyse_laundering_activity(connection):
    result = connection.execute(
        """
        SELECT
            is_laundering,
            COUNT(*) AS transaction_count,
            SUM(amount_paid) AS total_amount,
            AVG(amount_paid) AS average_amount
        FROM processed_transactions
        GROUP BY is_laundering
        ORDER BY is_laundering
        """
    ).fetchall()

    print("\nLaundering Activity Analysis:")
    print("-" * 65)

    for row in result:
        label, count, total, average = row

        classification = (
            "Flagged" if label == 1 else "Not flagged"
        )

        print(f"\nClassification: {classification}")
        print(f"Transaction count: {count}")
        print(f"Total amount: {total}")
        print(f"Average amount: {average}")


def analyse_transaction_overview(connection):
    result = connection.execute(
        """
        SELECT
            COUNT(*) AS total_transactions,
            SUM(amount_paid) AS total_transaction_value,
            SUM(
                CASE WHEN is_laundering = 1 THEN 1 ELSE 0 END
            ) AS flagged_transactions,
            SUM(
                CASE WHEN is_laundering = 0 THEN 1 ELSE 0 END
            ) AS legitimate_transactions,
            ROUND(
                100.0 * SUM(
                    CASE WHEN is_laundering = 1 THEN 1 ELSE 0 END
                ) / NULLIF(COUNT(*), 0),
                2
            ) AS laundering_rate
        FROM processed_transactions
        """
    ).fetchone()

    (
        total_transactions,
        total_transaction_value,
        flagged_transactions,
        legitimate_transactions,
        laundering_rate,
    ) = result

    print("\nAML Transaction Overview:")
    print("-" * 65)
    print(f"Total transactions: {total_transactions}")
    print(f"Total transaction value: {total_transaction_value}")
    print(f"Flagged transactions: {flagged_transactions}")
    print(f"Legitimate transactions: {legitimate_transactions}")
    print(f"Laundering rate: {laundering_rate}%")


def main():
    connection = get_analytics_connection()

    try:
        analyse_transaction_overview(connection)
        analyse_transactions_by_currency(connection)
        analyse_laundering_activity(connection)

    finally:
        connection.close()


if __name__ == "__main__":
    main()
