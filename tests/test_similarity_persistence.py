"""Unit and MySQL integration tests for similarity persistence."""

import re
from pathlib import Path

import mysql.connector
import pytest

from connectors import database_connection as dbc
from spark import similarity_persistence as persistence

ROOT = Path(__file__).resolve().parents[1]
TEST_DB = "smart_helix_test"


class FakeResults:
    def __init__(self, rows):
        self.rows = rows

    def toLocalIterator(self):
        return iter(self.rows)


def make_row(profile_id=1, similar_id=2, score=0.8, rank=1):
    return {
        "profile_id": profile_id,
        "similar_profile_id": similar_id,
        "similarity_score": score,
        "rank_position": rank,
    }


def valid_results():
    return FakeResults([
        make_row(1, 2, 0.8, 1),
        make_row(1, 3, 0.6, 2),
        make_row(2, 1, 0.7, 1),
    ])


@pytest.fixture(scope="module")
def similarity_db(conn):
    """Install similarity tables only in the existing test fixture DB."""
    cur = conn.cursor()
    try:
        cur.execute("SELECT DATABASE()")
        assert cur.fetchone()[0] == TEST_DB

        schema = (ROOT / "database" / "similarity_schema.sql").read_text(
            encoding="utf-8"
        )
        lines = [line for line in schema.splitlines()
                 if not line.strip().startswith("--")]
        for statement in "\n".join(lines).split(";"):
            statement = statement.strip()
            if not statement:
                continue
            # Keep the test connection on its own database.
            if re.fullmatch(r"USE\s+`?smart_helix(?:_test)?`?", statement, re.I):
                continue
            assert not re.search(r"\bsmart_helix\b", statement, re.I)
            assert re.match(
                r"^(CREATE\s+TABLE|CREATE\s+(?:UNIQUE\s+)?INDEX|"
                r"INSERT\s+(?:IGNORE\s+)?INTO)\b",
                statement, re.I
            ), "Unexpected statement in similarity schema"
            cur.execute(statement)
        conn.commit()
    finally:
        cur.close()
    return conn


@pytest.fixture
def db(similarity_db, monkeypatch):
    conn = similarity_db
    cur = conn.cursor()
    try:
        cur.execute("SELECT DATABASE()")
        assert cur.fetchone()[0] == TEST_DB
        cur.execute("DELETE FROM similar_profiles")
        cur.execute("DELETE FROM sync_logs")
        cur.execute("DELETE FROM profiles")
        cur.execute("""
            UPDATE ml_state SET data_revision = 7,
                computed_revision = 0, computed_at = NULL WHERE id = 1
        """)
        cur.execute("""
            UPDATE similarity_state SET computed_revision = NULL,
                computed_at = NULL, recommendation_count = 0 WHERE id = 1
        """)
        cur.execute("SELECT source_id FROM sources WHERE name = 'Manual'")
        source_id = cur.fetchone()[0]
        for profile_id in (1, 2, 3):
            cur.execute("""
                INSERT INTO profiles
                (id, source_id, external_id, name, type, category, location)
                VALUES (%s, %s, %s, %s, 'SME', 'Technology', 'Patras')
            """, (profile_id, source_id, f"test-{profile_id}",
                  f"Test Profile {profile_id}"))
        conn.commit()
    finally:
        cur.close()

    def test_connection():
        connection = dbc.get_connection(database=TEST_DB)
        if connection.database != TEST_DB:
            connection.close()
            raise RuntimeError("Unsafe test database")
        return connection

    monkeypatch.setattr(persistence, "get_connection", test_connection)
    # MySQL named locks are server-wide; isolate the tests from real syncs.
    monkeypatch.setattr(persistence, "SYNC_LOCK_NAME", "smart_helix_similarity_test")
    return conn


def query(conn, sql):
    cur = conn.cursor()
    try:
        cur.execute(sql)
        return cur.fetchall()
    finally:
        cur.close()
        conn.rollback()


def stored_results(conn):
    return query(conn, """
        SELECT profile_id, similar_profile_id, similarity_score,
               rank_position, data_revision, computed_at
        FROM similar_profiles ORDER BY profile_id, rank_position
    """)


def stored_state(conn):
    return query(conn, """
        SELECT computed_revision, computed_at, recommendation_count
        FROM similarity_state WHERE id = 1
    """)[0]


def snapshot(conn):
    return stored_results(conn), stored_state(conn)


def test_publish_success(db):
    result = persistence.publish_similarity(valid_results(), 7)
    assert result["data_revision"] == 7
    assert result["recommendation_count"] == 3
    rows = stored_results(db)
    assert [(r[0], r[1], r[3]) for r in rows] == [(1, 2, 1), (1, 3, 2), (2, 1, 1)]
    assert [float(r[2]) for r in rows] == pytest.approx([0.8, 0.6, 0.7])
    assert all(r[4] == 7 for r in rows)
    revision, computed_at, count = stored_state(db)
    assert revision == 7
    assert computed_at is not None
    assert count == 3


def test_republish_no_duplicates(db):
    persistence.publish_similarity(valid_results(), 7)
    before = stored_results(db)
    persistence.publish_similarity(valid_results(), 7)
    after = stored_results(db)
    assert len(after) == 3
    assert [r[:-1] for r in before] == [r[:-1] for r in after]


def test_stale_revision_rejected(db):
    persistence.publish_similarity(valid_results(), 7)
    before = snapshot(db)
    with pytest.raises(persistence.StaleRevisionError):
        persistence.publish_similarity(valid_results(), 6)
    assert snapshot(db) == before


def test_rollback_on_insert_failure(db, monkeypatch):
    persistence.publish_similarity(valid_results(), 7)
    before = snapshot(db)
    monkeypatch.setattr(persistence, "BATCH_SIZE", 1)
    invalid = FakeResults([
        make_row(1, 2, 0.9, 1),
        make_row(1, 999999, 0.5, 2),
    ])
    with pytest.raises(mysql.connector.IntegrityError) as error:
        persistence.publish_similarity(invalid, 7)
    assert error.value.errno in (1216, 1452)
    assert snapshot(db) == before


def test_empty_results(db):
    persistence.publish_similarity(valid_results(), 7)
    result = persistence.publish_similarity(FakeResults([]), 7)
    assert result["recommendation_count"] == 0
    assert stored_results(db) == []
    revision, computed_at, count = stored_state(db)
    assert revision == 7 and computed_at is not None and count == 0


def test_sync_lock_busy(db):
    persistence.publish_similarity(valid_results(), 7)
    before = snapshot(db)
    lock_conn = dbc.get_connection(database=TEST_DB)
    cur = lock_conn.cursor()
    acquired = False
    try:
        cur.execute("SELECT GET_LOCK(%s, 0)", (persistence.SYNC_LOCK_NAME,))
        acquired = cur.fetchone()[0] == 1
        assert acquired
        with pytest.raises(persistence.SyncBusyError):
            persistence.publish_similarity(valid_results(), 7)
        assert snapshot(db) == before
    finally:
        try:
            if acquired:
                cur.execute("SELECT RELEASE_LOCK(%s)", (persistence.SYNC_LOCK_NAME,))
                cur.fetchone()
        finally:
            cur.close()
            lock_conn.close()


def test_shared_ml_state_unchanged(db):
    before = query(db, "SELECT * FROM ml_state WHERE id = 1")
    persistence.publish_similarity(valid_results(), 7)
    assert query(db, "SELECT * FROM ml_state WHERE id = 1") == before


def test_failed_sync_rejected(db):
    persistence.publish_similarity(valid_results(), 7)
    before = snapshot(db)
    cur = db.cursor()
    try:
        cur.execute("""
            INSERT INTO sync_logs (source_id, mode, status, started_at, finished_at)
            SELECT source_id, 'full', 'failed', UTC_TIMESTAMP(), UTC_TIMESTAMP()
            FROM sources WHERE name = 'Manual'
        """)
        db.commit()
    finally:
        cur.close()
    with pytest.raises(RuntimeError, match="incomplete or failed"):
        persistence.publish_similarity(valid_results(), 7)
    assert snapshot(db) == before


def test_prepare_valid_rows():
    assert persistence.prepare_rows(valid_results()) == [
        (1, 2, 0.8, 1), (1, 3, 0.6, 2), (2, 1, 0.7, 1)
    ]


def test_score_roundoff():
    assert persistence.prepare_rows(FakeResults([
        make_row(score=1.0 + 1e-10)
    ]))[0][2] == 1.0


@pytest.mark.parametrize("score", [-0.1, 1.1, float("nan"), float("inf")])
def test_invalid_score_rejected(score):
    with pytest.raises(ValueError):
        persistence.prepare_rows(FakeResults([make_row(score=score)]))


@pytest.mark.parametrize("rank", [0, 6])
def test_invalid_rank_rejected(rank):
    with pytest.raises(ValueError):
        persistence.prepare_rows(FakeResults([make_row(rank=rank)]))


@pytest.mark.parametrize("rows", [
    [make_row(1, 1)],
    [make_row(0, 2)],
    [make_row(1, 2, 0.8, 1), make_row(1, 2, 0.7, 2)],
    [make_row(1, 2, 0.8, 1), make_row(1, 3, 0.7, 1)],
    [make_row(1, 2, 0.8, 2)],
], ids=["self-match", "invalid-id", "duplicate-pair", "duplicate-rank", "rank-gap"])
def test_invalid_recommendations_rejected(rows):
    with pytest.raises(ValueError):
        persistence.prepare_rows(FakeResults(rows))
