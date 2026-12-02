from pathlib import Path

import pytest

from connectors import database_connection as dbc
from connectors import normalizer

ROOT = Path(__file__).resolve().parents[1]
TEST_DB = "smart_helix_test"


@pytest.fixture(autouse=True)
def isolate_unmapped_log(tmp_path, monkeypatch):
    """Never write to the real logs/unmapped_terms.csv during tests."""
    monkeypatch.setenv("UNMAPPED_LOG", str(tmp_path / "unmapped.csv"))
    normalizer._logged_unmapped.clear()


def _run_sql_file(cur, path):
    text = path.read_text(encoding="utf-8").replace("smart_helix", TEST_DB)
    lines = [l for l in text.splitlines() if not l.strip().startswith("--")]
    for statement in "\n".join(lines).split(";"):
        if statement.strip():
            cur.execute(statement)


@pytest.fixture(scope="module")
def conn():
    """Connection to a throw-away MySQL database `smart_helix_test`, built
    from schema.sql + seed.sql. Skips the test when MySQL is unreachable."""
    try:
        admin = dbc.get_connection(database=None)
    except Exception as exc:
        pytest.skip(f"MySQL not reachable: {exc}")
    cur = admin.cursor()
    cur.execute(f"DROP DATABASE IF EXISTS {TEST_DB}")
    _run_sql_file(cur, ROOT / "database" / "schema.sql")
    _run_sql_file(cur, ROOT / "database" / "seed.sql")
    admin.commit()
    connection = dbc.get_connection(database=TEST_DB)
    yield connection
    connection.close()
    cur.execute(f"DROP DATABASE IF EXISTS {TEST_DB}")
    admin.commit()
    admin.close()
