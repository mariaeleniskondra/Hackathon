"""database/init_db.py and compose.yaml: one ordered list of SQL files."""
import re
from pathlib import Path

import pytest

from connectors import database_connection as dbc
from database import init_db

ROOT = Path(__file__).resolve().parents[1]
INIT_DB_NAME = "smart_helix_init_test"
TABLES = {"sources", "profiles", "terms", "profile_skills", "profile_services",
          "profile_products", "profile_needs", "sync_logs", "ml_state",
          "similar_profiles", "similarity_state",
          "potential_partners", "matchmaking_state",
          "cluster_assignments", "clustering_state"}


def test_statements_ignore_semicolons_in_strings_and_comments():
    sql = ("-- first; comment\n"
           "INSERT INTO t VALUES ('a;b', 'it''s;', 'x\\';y'); # tail; comment\n"
           "/* block;\n comment */\n"
           "SELECT `odd;name` FROM t;\n"
           "SELECT 1")
    assert init_db.split_statements(sql) == [
        "INSERT INTO t VALUES ('a;b', 'it''s;', 'x\\';y')",
        "SELECT `odd;name` FROM t",
        "SELECT 1",
    ]


def test_missing_sql_file_is_an_error(tmp_path):
    for name in init_db.SQL_FILES[1:]:
        (tmp_path / name).write_text("SELECT 1;", encoding="utf-8")
    with pytest.raises(FileNotFoundError):
        init_db.existing_files(tmp_path)


def test_compose_mounts_every_sql_file_in_the_same_order():
    compose = (ROOT / "compose.yaml").read_text(encoding="utf-8")
    mounts = re.findall(
        r"-\s+\./database/(\S+?\.sql):/docker-entrypoint-initdb\.d/(\S+?\.sql):ro",
        compose)
    # MySQL runs the init files in the alphabetical order of their targets.
    in_run_order = [source for source, _ in sorted(mounts, key=lambda m: m[1])]
    assert in_run_order == list(init_db.SQL_FILES), (
        "compose.yaml must mount the SQL files listed in database/init_db.py "
        "(add a line when a new schema file appears)")


def test_every_sql_file_in_database_is_listed():
    listed = set(init_db.SQL_FILES)
    on_disk = {path.name for path in (ROOT / "database").glob("*.sql")}
    assert on_disk <= listed


@pytest.fixture
def admin():
    try:
        conn = dbc.get_connection(database=None)
    except Exception as exc:
        pytest.skip(f"MySQL not reachable: {exc}")
    cur = conn.cursor()
    cur.execute(f"DROP DATABASE IF EXISTS {INIT_DB_NAME}")
    yield cur
    cur.execute(f"DROP DATABASE IF EXISTS {INIT_DB_NAME}")
    conn.commit()
    conn.close()


def _one(cur, sql):
    cur.execute(sql)
    value = cur.fetchone()[0]
    return value


def test_creates_the_whole_database_under_the_given_name(admin):
    applied = init_db.init_database(INIT_DB_NAME)
    assert applied == list(init_db.SQL_FILES)
    admin.execute("SELECT table_name FROM information_schema.tables "
                  "WHERE table_schema = %s", (INIT_DB_NAME,))
    assert TABLES <= {row[0] for row in admin.fetchall()}
    assert _one(admin, f"SELECT COUNT(*) FROM {INIT_DB_NAME}.sources") == 3
    assert _one(admin, f"SELECT COUNT(*) FROM {INIT_DB_NAME}.similarity_state") == 1
    assert _one(admin, f"SELECT COUNT(*) FROM {INIT_DB_NAME}.matchmaking_state") == 1
    assert _one(admin, f"SELECT COUNT(*) FROM {INIT_DB_NAME}.clustering_state") == 1
    assert _one(admin, f"SELECT COUNT(*) FROM {INIT_DB_NAME}.cluster_assignments") == 0


def test_running_again_keeps_the_data(admin):
    init_db.init_database(INIT_DB_NAME)
    admin.execute(f"UPDATE {INIT_DB_NAME}.ml_state SET data_revision = 7")
    admin.execute("COMMIT")
    init_db.init_database(INIT_DB_NAME)
    admin.execute("COMMIT")
    assert _one(admin, f"SELECT data_revision FROM {INIT_DB_NAME}.ml_state") == 7
    assert _one(admin, f"SELECT COUNT(*) FROM {INIT_DB_NAME}.sources") == 3


@pytest.mark.parametrize("name", ["bad name", "x; DROP DATABASE y", "a-b", ""])
def test_unsafe_database_name_is_rejected(name):
    with pytest.raises(ValueError):
        init_db.init_database(name)
