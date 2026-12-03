
"""Transactional persistence for Spark similarity results."""

import math
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]

if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from connectors.database_connection import get_connection


SYNC_LOCK_NAME = "smart_helix_sync"
TOP_K = 5
BATCH_SIZE = 500
SCORE_TOLERANCE = 1e-9


class StaleRevisionError(RuntimeError):
    """The input data changed before publication."""


class SyncBusyError(RuntimeError):
    """A synchronization is currently running."""


def prepare_rows(results):
    """Validate Spark results and prepare database rows."""

    rows = []
    seen_pairs = set()
    ranks_by_profile = defaultdict(set)

    for row in results.toLocalIterator():
        profile_id = int(row["profile_id"])
        similar_profile_id = int(row["similar_profile_id"])
        score = float(row["similarity_score"])
        rank = int(row["rank_position"])

        if profile_id <= 0 or similar_profile_id <= 0:
            raise ValueError("Invalid profile ID")

        if profile_id == similar_profile_id:
            raise ValueError(
                f"Self-match detected: {profile_id}"
            )

        if not math.isfinite(score):
            raise ValueError(f"Invalid similarity score: {score}")

        if not -SCORE_TOLERANCE <= score <= 1 + SCORE_TOLERANCE:
            raise ValueError(f"Invalid similarity score: {score}")

        # Correct tiny floating-point errors.
        score = min(1.0, max(0.0, score))

        if not 1 <= rank <= TOP_K:
            raise ValueError(f"Invalid rank: {rank}")

        pair = (profile_id, similar_profile_id)

        if pair in seen_pairs:
            raise ValueError(
                f"Duplicate similarity pair: {pair}"
            )

        if rank in ranks_by_profile[profile_id]:
            raise ValueError(
                f"Duplicate rank for profile {profile_id}"
            )

        seen_pairs.add(pair)
        ranks_by_profile[profile_id].add(rank)

        rows.append(
            (
                profile_id,
                similar_profile_id,
                score,
                rank,
            )
        )

    for profile_id, ranks in ranks_by_profile.items():
        expected = set(range(1, len(ranks) + 1))

        if ranks != expected:
            raise ValueError(
                f"Non-sequential ranks for profile {profile_id}"
            )

    return rows


def publish_similarity(results, data_revision):
    """Atomically replace stored similarity results."""

    data_revision = int(data_revision)

    if data_revision < 0:
        raise ValueError("Invalid data revision")

    rows = prepare_rows(results)

    conn = get_connection()
    cursor = None
    lock_acquired = False

    try:
        cursor = conn.cursor(buffered=True)

        # Prevent concurrent connector synchronization.
        cursor.execute(
            "SELECT GET_LOCK(%s, 0)",
            (SYNC_LOCK_NAME,),
        )

        lock_acquired = cursor.fetchone()[0] == 1

        if not lock_acquired:
            raise SyncBusyError(
                "A synchronization is running. Try again later."
            )

        conn.commit()
        conn.start_transaction()

        # Lock the shared data revision.
        cursor.execute(
            """
            SELECT data_revision
            FROM ml_state
            WHERE id = 1
            FOR UPDATE
            """
        )

        state = cursor.fetchone()

        if state is None:
            raise RuntimeError("Missing ml_state row")

        current_revision = int(state[0])

        if current_revision != data_revision:
            raise StaleRevisionError(
                f"Input revision {data_revision} is stale; "
                f"database revision is {current_revision}"
            )

        # Check the latest synchronization.
        cursor.execute(
            """
            SELECT status
            FROM sync_logs
            ORDER BY id DESC
            LIMIT 1
            """
        )

        last_sync = cursor.fetchone()

        if last_sync and last_sync[0] in ("running", "failed"):
            raise RuntimeError(
                "Latest synchronization is incomplete or failed."
            )

        computed_at = datetime.now(timezone.utc).replace(
            tzinfo=None
        )

        # DELETE is transactional with InnoDB.
        cursor.execute("DELETE FROM similar_profiles")

        insert_sql = """
            INSERT INTO similar_profiles (
                profile_id,
                similar_profile_id,
                similarity_score,
                rank_position,
                data_revision,
                computed_at
            )
            VALUES (%s, %s, %s, %s, %s, %s)
        """

        for start in range(0, len(rows), BATCH_SIZE):
            batch = [
                row + (data_revision, computed_at)
                for row in rows[start:start + BATCH_SIZE]
            ]

            cursor.executemany(insert_sql, batch)

        # Verify the number of stored recommendations.
        cursor.execute(
            "SELECT COUNT(*) FROM similar_profiles"
        )

        stored_count = cursor.fetchone()[0]

        if stored_count != len(rows):
            raise RuntimeError(
                f"Expected {len(rows)} rows, "
                f"stored {stored_count}"
            )

        # Update only the similarity state.
        cursor.execute(
            """
            INSERT INTO similarity_state (
                id,
                computed_revision,
                computed_at,
                recommendation_count
            )
            VALUES (1, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                computed_revision = %s,
                computed_at = %s,
                recommendation_count = %s
            """,
            (
                data_revision,
                computed_at,
                stored_count,
                data_revision,
                computed_at,
                stored_count,
            ),
        )

        conn.commit()

        return {
            "data_revision": data_revision,
            "recommendation_count": stored_count,
            "computed_at": computed_at.isoformat() + "Z",
        }

    except Exception:
        conn.rollback()
        raise

    finally:
        try:
            if cursor is not None:
                if lock_acquired:
                    cursor.execute(
                        "SELECT RELEASE_LOCK(%s)",
                        (SYNC_LOCK_NAME,),
                    )
                    cursor.fetchone()

                cursor.close()
        finally:
            conn.close()
