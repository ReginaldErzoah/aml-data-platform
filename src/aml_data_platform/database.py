import os
from dotenv import load_dotenv
import psycopg

load_dotenv()

DB_HOST = os.getenv("SUPABASE_DB_HOST")
DB_PORT = os.getenv("SUPABASE_DB_PORT")
DB_NAME = os.getenv("SUPABASE_DB_NAME")
DB_USER = os.getenv("SUPABASE_DB_USER")
DB_PASSWORD = os.getenv("SUPABASE_DB_PASSWORD")


def get_connection():
    required_values = {
        "SUPABASE_DB_HOST": DB_HOST,
        "SUPABASE_DB_PORT": DB_PORT,
        "SUPABASE_DB_NAME": DB_NAME,
        "SUPABASE_DB_USER": DB_USER,
        "SUPABASE_DB_PASSWORD": DB_PASSWORD,
    }

    missing_values = [name for name, value in required_values.items() if not value]

    if missing_values:
        raise ValueError(
            f"Missing required database settings: {','.join(missing_values)}"
        )

    return psycopg.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        sslmode="require",
        connect_timeout=10,
    )
