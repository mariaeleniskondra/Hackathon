
"""Unit and MySQL integration tests for matchmaking persistence."""

from pathlib import Path

import mysql.connector
import pytest

from connectors import database_connection as dbc
from spark import matchmaking_persistence as persistence


ROOT = Path(__file__).resolve().parents[1]
TEST_DB = "smart_helix_test"


class FakeResults:
    """Minimal Spark-like result object for persistence tests."""

    def __init__(self, rows):
        self.rows = rows

    def toLocalIterator(self):
        return iter(self.rows)


def make_row(
    profile_id=1,
    partner_id=2,
    score=0.8,
    rank=1,
):
    return {
        "profile_id": profile_id,
        "partner_id": partner_id,
        "match_score": score,
        "matched_skills": ["python"],
        "match_reason": "Offers python",
        "rank_position": rank,
    }


@pytest.fixture(scope="module")
def matchmaking_db(conn):
    """Install matchmaking tables only in the test database."""

    cur = conn.cursor()

    try:
        cur.execute("SELECT DATABASE()")
        assert cur.fetchone()[0] == TEST_DB

        schema = (
            ROOT / "database" / "matchmaking_schema.sql"
        ).read_text(encoding="utf-8")

        lines = [
            line for line in schema.splitlines()
            if not line.strip().startswith("--")
        ]

        statements = [
            statement.strip()
            for statement in "\n".join(lines).split(";")
            if statement.strip()
        ]

        # Refuse any statement that switches databases.
        assert not any(
            statement.upper().startswith("USE ")
            for statement in statements
        )

        for statement in statements:
            cur.execute(statement)

        conn.commit()

    finally:
        cur.close()

    return conn


@pytest.fixture
def db(matchmaking_db, monkeypatch):
    """Reset test data and redirect persistence connections."""

    conn = matchmaking_db
    cur = conn.cursor()

    try:
        cur.execute("SELECT DATABASE()")
        assert cur.fetchone()[0] == TEST_DB

        cur.execute("DELETE FROM potential_partners")
        cur.execute("DELETE FROM sync_logs")
        cur.execute("DELETE FROM profiles")

        cur.execute(
            """
            UPDATE ml_state
            SET data_revision = 7,
                computed_revision = 0,
                computed_at = NULL
            WHERE id = 1
            """
        )

        cur.execute(
            """
            UPDATE matchmaking_state
            SET computed_revision = NULL,
                computed_at = NULL,
                recommendation_count = 0
            WHERE id = 1
            """
        )

        cur.execute(
            "SELECT source_id FROM sources WHERE name = 'Manual'"
        )

        source_id = cur.fetchone()[0]

        for profile_id in (1, 2, 3):
            cur.execute(
                """
                INSERT INTO profiles (
                    id,
                    source_id,
                    external_id,
                    name,
                    type,
                    category,
                    location
                )
                VALUES (%s, %s, %s, %s, 'SME',
                        'Technology', 'Patras')
                """,
                (
                    profile_id,
                    source_id,
                    f"test-{profile_id}",
                    f"Test Profile {profile_id}",
                ),
            )

        conn.commit()

    finally:
        cur.close()

    def test_connection():
        connection = dbc.get_connection(database=TEST_DB)

        if connection.database != TEST_DB:
            connection.close()
            raise RuntimeError("Unsafe test database")

        return connection

    monkeypatch.setattr(
        persistence,
        "get_connection",
        test_connection,
    )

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
    return query(
        conn,
        """
        SELECT profile_id, partner_id, match_score,
               matched_skills, match_reason,
               rank_position, data_revision, computed_at
        FROM potential_partners
        ORDER BY profile_id, rank_position
        """,
    )


def stored_state(conn):
    return query(
        conn,
        """
        SELECT computed_revision, computed_at,
               recommendation_count
        FROM matchmaking_state
        WHERE id = 1
        """,
    )[0]


def valid_results():
    return FakeResults([
        make_row(1, 2, 0.8, 1),
        make_row(1, 3, 0.6, 2),
        make_row(2, 1, 0.7, 1),
    ])


def test_publish_success(db):
    result = persistence.publish_partners(
        valid_results(), 7
    )

    assert result["data_revision"] == 7
    assert result["recommendation_count"] == 3

    rows = stored_results(db)

    assert len(rows) == 3
    assert all(row[6] == 7 for row in rows)

    revision, computed_at, count = stored_state(db)

    assert revision == 7
    assert computed_at is not None
    assert count == 3


def test_republish_no_duplicates(db):
    persistence.publish_partners(valid_results(), 7)

    before = stored_results(db)

    persistence.publish_partners(valid_results(), 7)

    after = stored_results(db)

    assert len(after) == 3

    # Compare all fields except the publication timestamp.
    assert [row[:-1] for row in before] == [
        row[:-1] for row in after
    ]


def test_stale_revision_rejected(db):
    persistence.publish_partners(valid_results(), 7)

    before_rows = stored_results(db)
    before_state = stored_state(db)

    with pytest.raises(persistence.StaleRevisionError):
        persistence.publish_partners(valid_results(), 6)

    assert stored_results(db) == before_rows
    assert stored_state(db) == before_state


def test_rollback_on_insert_failure(db, monkeypatch):
    persistence.publish_partners(valid_results(), 7)

    before_rows = stored_results(db)
    before_state = stored_state(db)

    # Force separate INSERT batches.
    monkeypatch.setattr(persistence, "BATCH_SIZE", 1)

    invalid_results = FakeResults([
        make_row(1, 2, 0.9, 1),
        make_row(1, 999999, 0.5, 2),
    ])

    # Partner 999999 does not exist: foreign key violation.
    with pytest.raises(mysql.connector.IntegrityError):
        persistence.publish_partners(invalid_results, 7)

    # Both the DELETE and the first INSERT must be rolled back.
    assert stored_results(db) == before_rows
    assert stored_state(db) == before_state


def test_self_match_rejected():
    results = FakeResults([
        make_row(1, 1),
    ])

    with pytest.raises(ValueError, match="Self-match"):
        persistence.prepare_rows(results)


@pytest.mark.parametrize(
    "score",
    [-0.1, 1.1, float("nan"), float("inf")],
)
def test_invalid_score_rejected(score):
    results = FakeResults([
        make_row(score=score),
    ])

    with pytest.raises(ValueError, match="Invalid match score"):
        persistence.prepare_rows(results)


def test_duplicate_pair_rejected():
    results = FakeResults([
        make_row(1, 2, 0.8, 1),
        make_row(1, 2, 0.7, 2),
    ])

    with pytest.raises(ValueError, match="Duplicate partner pair"):
        persistence.prepare_rows(results)


def test_duplicate_rank_rejected():
    results = FakeResults([
        make_row(1, 2, 0.8, 1),
        make_row(1, 3, 0.7, 1),
    ])

    with pytest.raises(ValueError, match="Duplicate rank"):
        persistence.prepare_rows(results)


def test_non_sequential_ranks_rejected():
    results = FakeResults([
        make_row(1, 2, 0.8, 2),
    ])

    with pytest.raises(ValueError, match="Non-sequential ranks"):
        persistence.prepare_rows(results)


def test_empty_results(db):
    persistence.publish_partners(valid_results(), 7)

    result = persistence.publish_partners(
        FakeResults([]), 7
    )

    assert result["recommendation_count"] == 0
    assert stored_results(db) == []

    revision, computed_at, count = stored_state(db)

    assert revision == 7
    assert computed_at is not None
    assert count == 0


def test_sync_lock_busy(db):
    persistence.publish_partners(valid_results(), 7)

    before_rows = stored_results(db)
    before_state = stored_state(db)

    lock_conn = dbc.get_connection(database=TEST_DB)
    cur = lock_conn.cursor()
    acquired = False

    try:
        cur.execute(
            "SELECT GET_LOCK(%s, 0)",
            (persistence.SYNC_LOCK_NAME,),
        )

        acquired = cur.fetchone()[0] == 1

        assert acquired, "Sync lock is already in use"

        with pytest.raises(persistence.SyncBusyError):
            persistence.publish_partners(valid_results(), 7)

        assert stored_results(db) == before_rows
        assert stored_state(db) == before_state

    finally:
        try:
            if acquired:
                cur.execute(
                    "SELECT RELEASE_LOCK(%s)",
                    (persistence.SYNC_LOCK_NAME,),
                )
                cur.fetchone()
        finally:
            cur.close()
            lock_conn.close()


def test_shared_ml_state_unchanged(db):
    before = query(
        db,
        "SELECT * FROM ml_state WHERE id = 1",
    )

    persistence.publish_partners(valid_results(), 7)

    after = query(
        db,
        "SELECT * FROM ml_state WHERE id = 1",
    )

    assert after == before


def test_failed_sync_rejected(db):
    persistence.publish_partners(valid_results(), 7)

    before_rows = stored_results(db)
    before_state = stored_state(db)

    cur = db.cursor()

    try:
        cur.execute(
            """
            INSERT INTO sync_logs (
                source_id, mode, status,
                started_at, finished_at
            )
            SELECT source_id, 'full', 'failed',
                   UTC_TIMESTAMP(), UTC_TIMESTAMP()
            FROM sources
            WHERE name = 'Manual'
            """
        )

        db.commit()

    finally:
        cur.close()

    with pytest.raises(
        RuntimeError,
        match="incomplete or failed",
    ):
        persistence.publish_partners(valid_results(), 7)

    assert stored_results(db) == before_rows
    assert stored_state(db) == before_state
