"""Shared MySQL connection helper (reads credentials from .env)."""
import os
from contextlib import contextmanager
from pathlib import Path

import mysql.connector
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[1]
load_dotenv(ROOT_DIR / ".env")


_FROM_ENV = object()


def get_connection(database=_FROM_ENV):
    """Open a new MySQL connection. Autocommit is OFF: callers decide
    where transactions start and end.

    `database` defaults to DB_NAME from .env; pass None to connect to the
    server without selecting a database (used by the tests)."""
    password = os.getenv("DB_PASSWORD")
    if password is None:
        raise RuntimeError(
            "DB_PASSWORD is not set. Copy .env.example to .env and fill it in."
        )
    return mysql.connector.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "3306")),
        user=os.getenv("DB_USER", "root"),
        password=password,
        database=(os.getenv("DB_NAME", "smart_helix")
                  if database is _FROM_ENV else database),
        charset="utf8mb4",
        autocommit=False,
    )


@contextmanager
def transaction():
    """Yield (connection, cursor); commit on success, roll back on error."""
    conn = get_connection()
    cursor = conn.cursor()
    try:
        yield conn, cursor
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()
