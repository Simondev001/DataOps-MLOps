import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


def connect_read_only() -> psycopg.Connection:
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_CONNECT_PORT", os.getenv("POSTGRES_PORT", "5432"))),
        dbname=os.getenv("POSTGRES_DB", "air_quality"),
        user=os.getenv("POSTGRES_USER", "air_quality"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        options="-c default_transaction_read_only=on",
        connect_timeout=5,
    )
