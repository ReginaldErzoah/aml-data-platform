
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


def main():
    connection = get_analytics_connection()

    try:
        analyse_transactions_by_currency(connection)
    finally:
        connection.close()


if __name__ == "__main__":
    main()
