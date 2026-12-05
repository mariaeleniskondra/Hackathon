"""Unit and MySQL integration tests for clustering persistence."""

import sys
from pathlib import Path

import mysql.connector
import pytest

from connectors import database_connection as dbc


ROOT = Path(__file__).resolve().parents[1]
SPARK_DIR = ROOT / "spark"
TEST_DB = "smart_helix_test"

if str(SPARK_DIR) not in sys.path:
    sys.path.insert(0, str(SPARK_DIR))

import clustering_persistence as persistence


class FakeResults:
    """Minimal Spark-like object for persistence tests."""

    def __init__(self, rows):
        self.rows = rows

    def toLocalIterator(self):
        return iter(self.rows)


def make_row(
    profile_id=1,
    cluster_id=0,
    cluster_label="Technology",
    cluster_size=2,
):
    return {
        "profile_id": profile_id,
        "cluster_id": cluster_id,
        "cluster_label": cluster_label,
        "cluster_size": cluster_size,
    }


def valid_results():
    return FakeResults([
        make_row(1, 0, "Technology", 2),
        make_row(2, 0, "Technology", 2),
        make_row(3, 1, "Design", 1),
    ])


def publish(
    results=None,
    revision=7,
    selected_k=2,
    silhouette=0.65,
    eligible_count=3,
    input_count=3,
):
    if results is None:
        results = valid_results()

    return persistence.publish_clusters(
        assignments=results,
        data_revision=revision,
        selected_k=selected_k,
        silhouette_score=silhouette,
        eligible_count=eligible_count,
        input_profile_count=input_count,
    )


@pytest.fixture(scope="module")
def clustering_db(conn):
    """Install clustering tables in the test database only."""

    cur = conn.cursor()

    try:
        cur.execute("SELECT DATABASE()")
        assert cur.fetchone()[0] == TEST_DB

        schema = (
            ROOT / "database" / "clustering_schema.sql"
        ).read_text(encoding="utf-8-sig")

        lines = [
            line for line in schema.splitlines()
            if not line.strip().startswith("--")
        ]

        statements = [
            statement.strip()
            for statement in "\n".join(lines).split(";")
            if statement.strip()
        ]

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
def db(clustering_db, monkeypatch):
    """Reset test data and isolate persistence connections."""

    conn = clustering_db
    cur = conn.cursor()

    try:
        cur.execute("SELECT DATABASE()")
        assert cur.fetchone()[0] == TEST_DB

        cur.execute("DELETE FROM cluster_assignments")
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
            UPDATE clustering_state
            SET computed_revision = NULL,
                computed_at = NULL,
                selected_k = NULL,
                silhouette_score = NULL,
                assignment_count = 0,
                eligible_count = 0,
                input_profile_count = 0
            WHERE id = 1
            """
        )

        cur.execute(
            """
            SELECT source_id
            FROM sources
            WHERE name = 'Manual'
            """
        )

        source_id = cur.fetchone()[0]

        for profile_id in (1, 2, 3):

            category = (
                "Technology"
                if profile_id in (1, 2)
                else "Design"
            )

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
                VALUES (
                    %s, %s, %s, %s,
                    'SME', %s, 'Patras'
                )
                """,
                (
                    profile_id,
                    source_id,
                    f"test-{profile_id}",
                    f"Test Profile {profile_id}",
                    category,
                ),
            )

        conn.commit()

    finally:
        cur.close()

    def test_connection():

        connection = dbc.get_connection(
            database=TEST_DB
        )

        if connection.database != TEST_DB:
            connection.close()
            raise RuntimeError("Unsafe test database")

        return connection

    monkeypatch.setattr(
        persistence,
        "get_connection",
        test_connection,
    )

    # MySQL named locks are server-wide, not database-specific.
    # Use a separate lock so tests cannot block real sync jobs.
    monkeypatch.setattr(
        persistence,
        "SYNC_LOCK_NAME",
        "smart_helix_test_clustering_sync",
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
        SELECT
            profile_id,
            cluster_id,
            cluster_label,
            cluster_size,
            data_revision,
            computed_at
        FROM cluster_assignments
        ORDER BY profile_id
        """,
    )


def stored_state(conn):

    return query(
        conn,
        """
        SELECT
            computed_revision,
            computed_at,
            selected_k,
            silhouette_score,
            assignment_count,
            eligible_count,
            input_profile_count
        FROM clustering_state
        WHERE id = 1
        """,
    )[0]


# ============================================================
# UNIT TESTS: ASSIGNMENT VALIDATION
# ============================================================


def test_prepare_valid_rows():

    rows = persistence.prepare_rows(
        valid_results(),
        selected_k=2,
        eligible_count=3,
    )

    assert rows == [
        (1, 0, "Technology", 2),
        (2, 0, "Technology", 2),
        (3, 1, "Design", 1),
    ]


@pytest.mark.parametrize(
    "profile_id",
    [0, -1, None, True, 1.5, "1", 2**64],
)
def test_invalid_profile_id(profile_id):

    results = FakeResults([
        make_row(profile_id=profile_id),
    ])

    with pytest.raises(
        ValueError,
        match="Invalid profile_id",
    ):
        persistence.prepare_rows(results, 2, 3)


@pytest.mark.parametrize(
    "cluster_id",
    [-1, 2, None, True, 0.5, "0"],
)
def test_invalid_cluster_id(cluster_id):

    results = FakeResults([
        make_row(cluster_id=cluster_id),
    ])

    with pytest.raises(
        ValueError,
        match="Invalid cluster_id",
    ):
        persistence.prepare_rows(results, 2, 3)


@pytest.mark.parametrize(
    "cluster_size",
    [0, -1, None, True, 1.5, 4],
)
def test_invalid_cluster_size(cluster_size):

    results = FakeResults([
        make_row(cluster_size=cluster_size),
    ])

    with pytest.raises(
        ValueError,
        match="Invalid cluster_size",
    ):
        persistence.prepare_rows(results, 2, 3)


@pytest.mark.parametrize(
    "label",
    ["", "   ", None, 123, "x" * 256],
)
def test_invalid_cluster_label(label):

    results = FakeResults([
        make_row(cluster_label=label),
    ])

    with pytest.raises(
        ValueError,
        match="Invalid cluster label",
    ):
        persistence.prepare_rows(results, 2, 3)


def test_duplicate_profile_assignment():

    results = FakeResults([
        make_row(1, 0, "Technology", 2),
        make_row(1, 0, "Technology", 2),
        make_row(3, 1, "Design", 1),
    ])

    with pytest.raises(
        ValueError,
        match="Duplicate profile assignment",
    ):
        persistence.prepare_rows(results, 2, 3)


def test_inconsistent_cluster_labels():

    results = FakeResults([
        make_row(1, 0, "Technology", 2),
        make_row(2, 0, "Marketing", 2),
        make_row(3, 1, "Design", 1),
    ])

    with pytest.raises(
        ValueError,
        match="Inconsistent metadata",
    ):
        persistence.prepare_rows(results, 2, 3)


def test_inconsistent_cluster_sizes():

    results = FakeResults([
        make_row(1, 0, "Technology", 2),
        make_row(2, 0, "Technology", 1),
        make_row(3, 1, "Design", 1),
    ])

    with pytest.raises(
        ValueError,
        match="Inconsistent metadata",
    ):
        persistence.prepare_rows(results, 2, 3)


def test_incorrect_declared_cluster_size():

    results = FakeResults([
        make_row(1, 0, "Technology", 3),
        make_row(2, 0, "Technology", 3),
        make_row(3, 1, "Design", 1),
    ])

    with pytest.raises(
        ValueError,
        match="declared size",
    ):
        persistence.prepare_rows(results, 2, 3)


def test_missing_assignments():

    results = FakeResults([
        make_row(1, 0, "Technology", 1),
        make_row(2, 1, "Design", 1),
    ])

    with pytest.raises(
        ValueError,
        match="Expected 3 assignments",
    ):
        persistence.prepare_rows(results, 2, 3)


def test_empty_assignments():

    with pytest.raises(
        ValueError,
        match="Expected 3 assignments",
    ):
        persistence.prepare_rows(
            FakeResults([]),
            2,
            3,
        )


def test_missing_cluster():

    results = FakeResults([
        make_row(1, 0, "Technology", 3),
        make_row(2, 0, "Technology", 3),
        make_row(3, 0, "Technology", 3),
    ])

    with pytest.raises(
        ValueError,
        match="Actual cluster IDs",
    ):
        persistence.prepare_rows(results, 2, 3)


# ============================================================
# UNIT TESTS: MODEL METADATA
# ============================================================


def test_valid_model_metadata():

    metadata = persistence.validate_model_metadata(
        2, 0.65, 3, 3
    )

    assert metadata == (2, 0.65, 3, 3)


@pytest.mark.parametrize(
    "score",
    [
        -1.1,
        1.1,
        float("nan"),
        float("inf"),
        float("-inf"),
        None,
        True,
        "0.65",
    ],
)
def test_invalid_silhouette(score):

    with pytest.raises(
        ValueError,
        match="Invalid silhouette score",
    ):
        persistence.validate_model_metadata(
            2, score, 3, 3
        )


@pytest.mark.parametrize(
    "score",
    [-1.0, 0.0, 1.0],
)
def test_valid_silhouette_boundaries(score):

    result = persistence.validate_model_metadata(
        2, score, 3, 3
    )

    assert result[1] == score


@pytest.mark.parametrize(
    "selected_k",
    [0, 1, -1, None, True, 2.5, "2", 3],
)
def test_invalid_selected_k(selected_k):

    with pytest.raises(ValueError):
        persistence.validate_model_metadata(
            selected_k, 0.65, 3, 3
        )


def test_insufficient_eligible_profiles():

    with pytest.raises(ValueError):
        persistence.validate_model_metadata(
            2, 0.65, 2, 3
        )


def test_eligible_count_exceeds_input():

    with pytest.raises(
        ValueError,
        match="Eligible profiles exceed input",
    ):
        persistence.validate_model_metadata(
            2, 0.65, 4, 3
        )


@pytest.mark.parametrize(
    "revision",
    [-1, None, True, 1.5, "7"],
)
def test_invalid_data_revision(revision):

    with pytest.raises(
        ValueError,
        match="Invalid data_revision",
    ):
        publish(revision=revision)


# ============================================================
# MYSQL INTEGRATION TESTS
# ============================================================


def test_publish_success(db):

    result = publish()

    assert result["data_revision"] == 7
    assert result["assignment_count"] == 3
    assert result["eligible_count"] == 3
    assert result["input_profile_count"] == 3
    assert result["selected_k"] == 2
    assert result["silhouette_score"] == pytest.approx(
        0.65
    )
    assert result["coverage_pct"] == pytest.approx(
        100.0
    )

    rows = stored_results(db)

    assert len(rows) == 3

    assert [row[:-1] for row in rows] == [
        (1, 0, "Technology", 2, 7),
        (2, 0, "Technology", 2, 7),
        (3, 1, "Design", 1, 7),
    ]

    state = stored_state(db)

    assert state[0] == 7
    assert state[1] is not None
    assert state[2] == 2
    assert state[3] == pytest.approx(0.65)
    assert state[4:] == (3, 3, 3)

    assert all(
        row[-1] == state[1]
        for row in rows
    )


def test_republish_no_duplicates(db):

    publish()

    before = stored_results(db)

    publish()

    after = stored_results(db)

    assert len(after) == 3

    assert [row[:-1] for row in before] == [
        row[:-1] for row in after
    ]


def test_republish_replaces_assignments(db):

    publish()

    updated = FakeResults([
        make_row(1, 1, "Technology", 2),
        make_row(2, 1, "Technology", 2),
        make_row(3, 0, "Design", 1),
    ])

    publish(
        results=updated,
        silhouette=0.70,
    )

    rows = stored_results(db)

    assert [row[:-1] for row in rows] == [
        (1, 1, "Technology", 2, 7),
        (2, 1, "Technology", 2, 7),
        (3, 0, "Design", 1, 7),
    ]

    assert stored_state(db)[3] == pytest.approx(
        0.70
    )


def test_stale_revision_rejected(db):

    publish()

    before_rows = stored_results(db)
    before_state = stored_state(db)

    with pytest.raises(
        persistence.StaleRevisionError
    ):
        publish(revision=6)

    assert stored_results(db) == before_rows
    assert stored_state(db) == before_state


def test_future_revision_rejected(db):

    publish()

    before_rows = stored_results(db)
    before_state = stored_state(db)

    with pytest.raises(
        persistence.StaleRevisionError
    ):
        publish(revision=8)

    assert stored_results(db) == before_rows
    assert stored_state(db) == before_state


def test_input_profile_count_mismatch(db):

    publish()

    before_rows = stored_results(db)
    before_state = stored_state(db)

    with pytest.raises(
        ValueError,
        match="database contains",
    ):
        publish(input_count=4)

    assert stored_results(db) == before_rows
    assert stored_state(db) == before_state


def test_invalid_results_preserve_previous_data(db):

    publish()

    before_rows = stored_results(db)
    before_state = stored_state(db)

    with pytest.raises(ValueError):
        publish(results=FakeResults([]))

    assert stored_results(db) == before_rows
    assert stored_state(db) == before_state


def test_rollback_on_insert_failure(db, monkeypatch):

    publish()

    before_rows = stored_results(db)
    before_state = stored_state(db)

    # Force separate INSERT batches.
    monkeypatch.setattr(
        persistence,
        "BATCH_SIZE",
        1,
    )

    invalid_results = FakeResults([
        make_row(1, 0, "Technology", 2),
        make_row(999999, 0, "Technology", 2),
        make_row(3, 1, "Design", 1),
    ])

    # Profile 999999 does not exist.
    # The second INSERT must fail after the first succeeds.
    with pytest.raises(
        mysql.connector.IntegrityError
    ):
        publish(results=invalid_results)

    # Both DELETE and the first INSERT must be rolled back.
    assert stored_results(db) == before_rows
    assert stored_state(db) == before_state

    # A subsequent publication must still work.
    result = publish()

    assert result["assignment_count"] == 3


def test_sync_lock_busy(db):

    publish()

    before_rows = stored_results(db)
    before_state = stored_state(db)

    lock_conn = dbc.get_connection(
        database=TEST_DB
    )

    cur = lock_conn.cursor()
    acquired = False

    try:
        cur.execute(
            "SELECT GET_LOCK(%s, 0)",
            (persistence.SYNC_LOCK_NAME,),
        )

        acquired = cur.fetchone()[0] == 1

        assert acquired, "Test lock already in use"

        with pytest.raises(
            persistence.SyncBusyError
        ):
            publish()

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


@pytest.mark.parametrize(
    "status",
    ["running", "failed"],
)
def test_incomplete_sync_rejected(db, status):

    publish()

    before_rows = stored_results(db)
    before_state = stored_state(db)

    cur = db.cursor()

    try:
        cur.execute(
            """
            INSERT INTO sync_logs (
                source_id,
                mode,
                status,
                started_at,
                finished_at
            )
            SELECT
                source_id,
                'full',
                %s,
                UTC_TIMESTAMP(),
                CASE
                    WHEN %s = 'running' THEN NULL
                    ELSE UTC_TIMESTAMP()
                END
            FROM sources
            WHERE name = 'Manual'
            """,
            (status, status),
        )

        db.commit()

    finally:
        cur.close()

    with pytest.raises(
        RuntimeError,
        match="incomplete or failed",
    ):
        publish()

    assert stored_results(db) == before_rows
    assert stored_state(db) == before_state


@pytest.mark.parametrize(
    "status",
    ["success", "partial"],
)
def test_completed_sync_allows_publication(db, status):

    cur = db.cursor()

    try:
        cur.execute(
            """
            INSERT INTO sync_logs (
                source_id,
                mode,
                status,
                started_at,
                finished_at
            )
            SELECT
                source_id,
                'full',
                %s,
                UTC_TIMESTAMP(),
                UTC_TIMESTAMP()
            FROM sources
            WHERE name = 'Manual'
            """,
            (status,),
        )

        db.commit()

    finally:
        cur.close()

    result = publish()

    assert result["assignment_count"] == 3


def test_shared_ml_state_unchanged(db):

    before = query(
        db,
        "SELECT * FROM ml_state WHERE id = 1",
    )

    publish()

    after = query(
        db,
        "SELECT * FROM ml_state WHERE id = 1",
    )

    assert before == after


def test_partial_profile_coverage(db):

    cur = db.cursor()

    try:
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
            SELECT
                4,
                source_id,
                'test-4',
                'Excluded Profile',
                'SME',
                'Technology',
                'Patras'
            FROM sources
            WHERE name = 'Manual'
            """
        )

        db.commit()

    finally:
        cur.close()

    result = publish(input_count=4)

    assert result["assignment_count"] == 3
    assert result["eligible_count"] == 3
    assert result["input_profile_count"] == 4
    assert result["coverage_pct"] == pytest.approx(
        75.0
    )

    assert stored_state(db)[4:] == (3, 3, 4)


def test_profile_delete_cascades(db):

    publish()

    cur = db.cursor()

    try:
        cur.execute(
            "DELETE FROM profiles WHERE id = 1"
        )

        db.commit()

    finally:
        cur.close()

    rows = stored_results(db)

    assert len(rows) == 2
    assert [row[0] for row in rows] == [2, 3]