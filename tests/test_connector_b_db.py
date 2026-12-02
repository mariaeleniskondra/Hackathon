"""Platform B sync against a real (throw-away) MySQL database. Skipped without MySQL."""
import json
from pathlib import Path

import pytest

from connectors.sync import run_sync

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "datasets" / "platform_b_sample.csv"


@pytest.fixture(autouse=True)
def clean(conn, tmp_path, monkeypatch):
    cur = conn.cursor()
    cur.execute("DELETE FROM sync_logs")
    cur.execute("DELETE FROM profiles")
    conn.commit()
    cur.close()
    from connectors import repository
    monkeypatch.setattr(repository, "REJECTED_DIR", tmp_path / "rejected")


def _count(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    value = cur.fetchone()[0]
    cur.close()
    return value


def test_full_then_incremental_creates_no_duplicates(conn):
    meta = json.loads(SAMPLE.with_suffix(".meta.json").read_text(encoding="utf-8"))
    first = run_sync(conn, "platform_b", "full", SAMPLE)
    assert first["failed"] == meta["expected_rejected"]
    assert first["inserted"] == meta["count"] - meta["expected_rejected"]

    second = run_sync(conn, "platform_b", "incremental", SAMPLE)
    assert second["inserted"] == 0 and second["updated"] == 0
    assert second["skipped"] == first["inserted"]
    assert _count(conn, "SELECT COUNT(*) FROM profiles") == first["inserted"]


def test_profiles_keep_their_source(conn):
    run_sync(conn, "platform_b", "full", SAMPLE)
    sources = _count(conn, "SELECT COUNT(DISTINCT s.name) FROM profiles p "
                           "JOIN sources s ON s.source_id = p.source_id")
    assert sources == 1
    name = _count(conn, "SELECT s.name FROM profiles p JOIN sources s "
                        "ON s.source_id = p.source_id LIMIT 1")
    assert name == "Platform B"
    