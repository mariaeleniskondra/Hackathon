"""A sync that reads the source REST API gives the same database result as a
sync that reads the file. Needs MySQL (skipped without it)."""
import threading

import pytest

from connectors import repository
from connectors.sync import run_sync
from mock_sources.server import MockSourceServer

PLATFORMS = {
    "platform_a": ("PLATFORM_A_API_URL", "/platform-a/companies", 478, 22),
    "platform_b": ("PLATFORM_B_API_URL", "/platform-b/freelancers", 471, 29),
}


@pytest.fixture(autouse=True)
def clean(conn, tmp_path, monkeypatch):
    cur = conn.cursor()
    cur.execute("DELETE FROM sync_logs")
    cur.execute("DELETE FROM profiles")
    cur.execute("UPDATE ml_state SET data_revision = 0 WHERE id = 1")
    conn.commit()
    cur.close()
    monkeypatch.setattr(repository, "REJECTED_DIR", tmp_path / "rejected")
    for name, *_ in PLATFORMS.values():
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def api(monkeypatch):
    server = MockSourceServer(("127.0.0.1", 0))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    for env_name, path, *_ in PLATFORMS.values():
        monkeypatch.setenv(env_name, base + path)
    yield base
    server.shutdown()
    server.server_close()


def _profiles(conn):
    cur = conn.cursor()
    cur.execute("SELECT s.name, p.external_id, p.content_hash FROM profiles p "
                "JOIN sources s ON s.source_id = p.source_id ORDER BY 1, 2")
    rows = cur.fetchall()
    cur.close()
    return rows


@pytest.mark.parametrize("key", PLATFORMS)
def test_api_sync_equals_file_sync(conn, monkeypatch, api, key):
    env_name, _, expected_ok, expected_rejected = PLATFORMS[key]

    via_api = run_sync(conn, key, "full")
    assert via_api["status"] == "partial"
    assert (via_api["inserted"], via_api["failed"]) == (expected_ok, expected_rejected)
    api_rows = _profiles(conn)

    cur = conn.cursor()
    cur.execute("DELETE FROM profiles")
    conn.commit()
    cur.close()
    monkeypatch.delenv(env_name)
    via_file = run_sync(conn, key, "full")
    assert (via_file["inserted"], via_file["failed"]) == (expected_ok, expected_rejected)
    assert _profiles(conn) == api_rows  # same profiles, same content hashes


def test_incremental_api_sync_skips_unchanged_profiles(conn, api):
    run_sync(conn, "platform_a", "full")
    again = run_sync(conn, "platform_a", "incremental")
    assert (again["inserted"], again["updated"], again["skipped"]) == (0, 0, 478)


def test_unreachable_api_fails_cleanly_and_is_logged(conn, monkeypatch):
    monkeypatch.setenv("PLATFORM_A_API_URL", "http://127.0.0.1:9/platform-a/companies")
    monkeypatch.setattr("connectors.http_source.time.sleep", lambda _s: None)
    result = run_sync(conn, "platform_a", "full")
    assert result["status"] == "failed" and result["exit_code"] == 1
    assert "SourceAPIError" in result["error_summary"]
    cur = conn.cursor()
    cur.execute("SELECT status, inserted FROM sync_logs")
    assert cur.fetchall() == [("failed", 0)]
    cur.execute("SELECT COUNT(*) FROM profiles")
    assert cur.fetchone()[0] == 0
    cur.close()
