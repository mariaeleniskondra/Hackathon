#!/usr/bin/env python3
"""Create the Smart Helix database on a local MySQL (without Docker).

  python3 database/init_db.py

Reads DB_* from .env and runs the SQL files below, in order, inside the
database DB_NAME (default smart_helix). Safe to run again: existing tables
and data are kept.

With Docker this is not needed: compose.yaml mounts the same files, in the
same order, into the MySQL container.
"""
import os
import re
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:  # allow `python3 database/init_db.py`
    sys.path.insert(0, str(ROOT_DIR))

from connectors.database_connection import get_connection  # noqa: E402

DATABASE_DIR = ROOT_DIR / "database"

# Run in this order; keep it the same as the mounts in compose.yaml.
SQL_FILES = (
    "schema.sql",               # base tables
    "seed.sql",                 # sources, ml_state, terms
    "similarity_schema.sql",
    "matchmaking_schema.sql",
    "clustering_schema.sql",
)

# One statement piece: quoted text and comments may contain ';'.
_TOKEN = re.compile(
    r"""(?P<quoted>'(?:\\.|''|[^'\\])*'|"(?:\\.|""|[^"\\])*"|`[^`]*`)"""
    r"""|(?P<comment>--(?=\s|$)[^\n]*|\#[^\n]*|/\*.*?\*/)"""
    r"""|(?P<end>;)"""
    r"""|(?P<other>.)""", re.DOTALL)


def split_statements(sql):
    """Split a SQL script into statements, without comments."""
    statements, current = [], []
    for match in _TOKEN.finditer(sql):
        if match.lastgroup == "end":
            statements.append("".join(current))
            current = []
        elif match.lastgroup == "comment":
            current.append(" ")
        else:
            current.append(match.group())
    statements.append("".join(current))
    return [s.strip() for s in statements if s.strip()]


def existing_files(directory=DATABASE_DIR):
    """Paths of the SQL files to run, in order."""
    paths = [Path(directory) / name for name in SQL_FILES]
    for path in paths:
        if not path.is_file():
            raise FileNotFoundError(f"missing SQL file: {path}")
    return paths


def _chooses_database(statement):
    """CREATE DATABASE / USE lines name `smart_helix`; we use our own name."""
    return re.match(r"(?i)(CREATE\s+DATABASE|USE)\b", statement) is not None


def init_database(name):
    """Create database `name` and run every SQL file in it.
    Returns the names of the files that were applied."""
    if not re.fullmatch(r"[A-Za-z0-9_]+", name):
        raise ValueError(f"unsafe database name: {name!r}")
    files = existing_files()
    conn = get_connection(database=None)
    try:
        cur = conn.cursor()
        cur.execute(f"CREATE DATABASE IF NOT EXISTS `{name}` "
                    "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
        cur.execute(f"USE `{name}`")
        for path in files:
            for statement in split_statements(path.read_text(encoding="utf-8")):
                if not _chooses_database(statement):
                    cur.execute(statement)
            conn.commit()
        cur.close()
    finally:
        conn.close()
    return [path.name for path in files]


def main():
    name = os.getenv("DB_NAME", "smart_helix")
    try:
        applied = init_database(name)
    except Exception as exc:
        print(f"Database setup failed: {exc}", file=sys.stderr)
        sys.exit(1)
    print(f"Database '{name}' is ready. Applied: {', '.join(applied)}")


if __name__ == "__main__":
    main()
