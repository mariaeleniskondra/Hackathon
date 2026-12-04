"""sync.py against a real (throw-away) MySQL database. Skipped without MySQL."""
import json
from pathlib import Path

import pytest

from connectors import connector_a
from connectors import database_connection as dbc
from connectors import sync as sync_module
from connectors.repository import import_records
from connectors.sync import LOCK_NAME, run_sync

from tests.conftest import TEST_DB

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "datasets" / "platform_a_sample.json"


@pytest.fixture(autouse=True)
def clean(conn, tmp_path, monkeypatch):
    cur = conn.cursor()
    cur.execute("DELETE FROM sync_logs")
    cur.execute("DELETE FROM profiles")
    cur.execute("UPDATE ml_state SET data_revision = 0 WHERE id = 1")
    conn.commit()
    cur.close()
    # keep the rejected-record files of the tests out of the real logs/ folder
    from connectors import repository
    monkeypatch.setattr(repository, "REJECTED_DIR", tmp_path / "rejected")


def _rows(conn, sql, params=()):
    cur = conn.cursor(dictionary=True)
    cur.execute(sql, params)
    rows = cur.fetchall()
    cur.close()
    return rows


def _meta():
    return json.loads(SAMPLE.with_suffix(".meta.json").read_text(encoding="utf-8"))


def test_full_sync_logs_a_partial_result(conn):
    rejected = _meta()["expected_rejected"]
    result = run_sync(conn, "platform_a", "full", SAMPLE)
    assert result["status"] == "partial" and result["exit_code"] == 0
    assert result["failed"] == rejected

    log = _rows(conn, "SELECT * FROM sync_logs")[0]
    assert (log["mode"], log["status"]) == ("full", "partial")
    assert log["inserted"] == result["inserted"] > 0
    assert log["failed"] == rejected
    assert log["finished_at"] is not None and "rejected" in log["error_summary"]


def test_repeat_incremental_skips_everything(conn):
    first = run_sync(conn, "platform_a", "full", SAMPLE)
    second = run_sync(conn, "platform_a", "incremental", SAMPLE)
    assert second["inserted"] == 0 and second["updated"] == 0
    assert second["skipped"] == first["inserted"]
    assert len(_rows(conn, "SELECT id FROM sync_logs")) == 2


def test_clean_file_gives_success(conn, tmp_path):
    clean_file = tmp_path / "clean.json"
    clean_file.write_text(json.dumps([{
        "company_id": "SME001", "company_name": "Good Co", "industry": "Technology",
        "expertise": ["Python"], "offered_services": ["Web Development"],
        "required_services": ["Digital Marketing"], "city": "Patras",
        "about": "Fine.", "last_modified": "2026-11-20T10:00:00Z"}]))
    result = run_sync(conn, "platform_a", "full", clean_file)
    assert result["status"] == "success" and result["inserted"] == 1
    assert "error_summary" not in result


def test_missing_file_is_logged_as_failed(conn, tmp_path):
    result = run_sync(conn, "platform_a", "full", tmp_path / "nope.json")
    assert result["status"] == "failed" and result["exit_code"] == 1
    log = _rows(conn, "SELECT * FROM sync_logs")[0]
    assert log["status"] == "failed" and "FileNotFoundError" in log["error_summary"]


def test_second_sync_is_refused_while_one_runs(conn):
    other = dbc.get_connection(database=TEST_DB)
    cur = other.cursor()
    cur.execute("SELECT GET_LOCK(%s, 0)", (LOCK_NAME,))
    assert cur.fetchone()[0] == 1
    try:
        result = run_sync(conn, "platform_a", "full", SAMPLE)
        assert result["status"] == "busy" and result["exit_code"] == 3
        assert _rows(conn, "SELECT id FROM sync_logs") == []
    finally:
        cur.execute("SELECT RELEASE_LOCK(%s)", (LOCK_NAME,))
        cur.fetchone()
        other.close()


def test_dead_running_row_is_marked_failed(conn):
    cur = conn.cursor()
    cur.execute("INSERT INTO sync_logs (source_id, mode, status, started_at) "
                "VALUES (1, 'full', 'running', UTC_TIMESTAMP() - INTERVAL 3 HOUR)")
    conn.commit()
    cur.close()
    run_sync(conn, "platform_a", "full", SAMPLE)
    statuses = [r["status"] for r in _rows(conn, "SELECT status FROM sync_logs ORDER BY id")]
    assert statuses == ["failed", "partial"]


def test_unknown_source_and_mode_are_rejected(conn):
    with pytest.raises(ValueError):
        run_sync(conn, "platform_z", "full")
    with pytest.raises(ValueError):
        run_sync(conn, "platform_a", "sometimes")
    assert "platform_a" in sync_module.SOURCES


def test_crash_after_a_committed_batch_logs_what_was_saved(conn, monkeypatch):
    def crashing_run(connection, path, mode):
        def records():
            for i in range(3):
                yield {"company_id": f"CRASH{i}", "company_name": "Good Co",
                       "last_modified": "2026-11-20T10:00:00Z"}
            raise RuntimeError("source died mid-import")

        return import_records(connection, "Platform A", records(),
                              connector_a.prepare_record, mode=mode, batch_size=2)

    monkeypatch.setitem(sync_module.SOURCES["platform_a"], "run", crashing_run)
    result = run_sync(conn, "platform_a", "full")

    assert result["status"] == "failed" and result["inserted"] == 2
    log = _rows(conn, "SELECT * FROM sync_logs")[0]
    assert (log["status"], log["inserted"]) == ("failed", 2)
    assert "source died" in log["error_summary"]
    assert "committed" in log["error_summary"]
    assert _rows(conn, "SELECT data_revision FROM ml_state")[0]["data_revision"] == 1
