"""Transactional persistence for Spark clustering results."""

import math
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]

if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from connectors.database_connection import get_connection

from matchmaking_persistence import (
    StaleRevisionError,
    SyncBusyError,
    SYNC_LOCK_NAME,
)


BATCH_SIZE = 500
MAX_UNSIGNED_BIGINT = 2**64 - 1
MAX_UNSIGNED_INT = 2**32 - 1
MAX_LABEL_LENGTH = 255


def validate_integer(
    value,
    name,
    minimum=0,
    maximum=MAX_UNSIGNED_BIGINT,
):
    """Validate an integer without silently truncating values."""

    if (
        not isinstance(value, int)
        or isinstance(value, bool)
        or not minimum <= value <= maximum
    ):
        raise ValueError(f"Invalid {name}: {value!r}")

    return value


def validate_model_metadata(
    selected_k,
    silhouette_score,
    eligible_count,
    input_profile_count,
):
    """Validate metadata for the selected clustering model."""

    selected_k = validate_integer(
        selected_k,
        "selected_k",
        minimum=2,
        maximum=MAX_UNSIGNED_INT,
    )

    eligible_count = validate_integer(
        eligible_count,
        "eligible_count",
        minimum=3,
    )

    input_profile_count = validate_integer(
        input_profile_count,
        "input_profile_count",
        minimum=3,
    )

    if eligible_count > input_profile_count:
        raise ValueError(
            "Eligible profiles exceed input profiles"
        )

    if selected_k >= eligible_count:
        raise ValueError(
            "Selected K must be smaller than eligible_count"
        )

    if (
        isinstance(silhouette_score, bool)
        or not isinstance(silhouette_score, (int, float))
    ):
        raise ValueError("Invalid silhouette score")

    silhouette_score = float(silhouette_score)

    if (
        not math.isfinite(silhouette_score)
        or not -1.0 <= silhouette_score <= 1.0
    ):
        raise ValueError(
            f"Invalid silhouette score: {silhouette_score}"
        )

    return (
        selected_k,
        silhouette_score,
        eligible_count,
        input_profile_count,
    )


def prepare_rows(
    assignments,
    selected_k,
    eligible_count,
):
    """Validate Spark assignments and prepare database rows."""

    selected_k = validate_integer(
        selected_k,
        "selected_k",
        minimum=2,
        maximum=MAX_UNSIGNED_INT,
    )

    eligible_count = validate_integer(
        eligible_count,
        "eligible_count",
        minimum=3,
    )

    if selected_k >= eligible_count:
        raise ValueError(
            "Selected K must be smaller than eligible_count"
        )

    rows = []
    seen_profiles = set()
    cluster_counts = Counter()
    cluster_metadata = {}

    for row in assignments.toLocalIterator():

        profile_id = validate_integer(
            row["profile_id"],
            "profile_id",
            minimum=1,
        )

        cluster_id = validate_integer(
            row["cluster_id"],
            "cluster_id",
            maximum=selected_k - 1,
        )

        cluster_size = validate_integer(
            row["cluster_size"],
            "cluster_size",
            minimum=1,
            maximum=eligible_count,
        )

        cluster_label = row["cluster_label"]

        if (
            not isinstance(cluster_label, str)
            or not cluster_label.strip()
            or len(cluster_label) > MAX_LABEL_LENGTH
        ):
            raise ValueError(
                f"Invalid cluster label: {cluster_label!r}"
            )

        if profile_id in seen_profiles:
            raise ValueError(
                f"Duplicate profile assignment: {profile_id}"
            )

        metadata = (
            cluster_label,
            cluster_size,
        )

        if cluster_id in cluster_metadata:
            if cluster_metadata[cluster_id] != metadata:
                raise ValueError(
                    f"Inconsistent metadata for cluster "
                    f"{cluster_id}"
                )
        else:
            cluster_metadata[cluster_id] = metadata

        seen_profiles.add(profile_id)
        cluster_counts[cluster_id] += 1

        rows.append(
            (
                profile_id,
                cluster_id,
                cluster_label,
                cluster_size,
            )
        )

    if len(rows) != eligible_count:
        raise ValueError(
            f"Expected {eligible_count} assignments, "
            f"received {len(rows)}"
        )

    expected_clusters = set(range(selected_k))

    if set(cluster_counts) != expected_clusters:
        raise ValueError(
            "Actual cluster IDs do not match selected K"
        )

    for cluster_id, actual_size in cluster_counts.items():

        declared_size = cluster_metadata[cluster_id][1]

        if declared_size != actual_size:
            raise ValueError(
                f"Cluster {cluster_id}: "
                f"declared size {declared_size}, "
                f"actual size {actual_size}"
            )

    return rows


def publish_clusters(
    assignments,
    data_revision,
    selected_k,
    silhouette_score,
    eligible_count,
    input_profile_count,
):
    """Atomically replace stored clustering assignments."""

    data_revision = validate_integer(
        data_revision,
        "data_revision",
    )

    (
        selected_k,
        silhouette_score,
        eligible_count,
        input_profile_count,
    ) = validate_model_metadata(
        selected_k,
        silhouette_score,
        eligible_count,
        input_profile_count,
    )

    rows = prepare_rows(
        assignments,
        selected_k,
        eligible_count,
    )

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
                "A synchronization is running. "
                "Try again later."
            )

        conn.commit()
        conn.start_transaction()

        # Prevent revision changes during publication.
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

        # Reject publication after an incomplete sync.
        cursor.execute(
            """
            SELECT status
            FROM sync_logs
            ORDER BY id DESC
            LIMIT 1
            """
        )

        last_sync = cursor.fetchone()

        if last_sync and last_sync[0] in (
            "running",
            "failed",
        ):
            raise RuntimeError(
                "Latest synchronization is incomplete "
                "or failed. Check sync logs before publishing."
            )

        # Verify the number of profiles in the database.
        cursor.execute(
            "SELECT COUNT(*) FROM profiles"
        )

        database_profile_count = cursor.fetchone()[0]

        if database_profile_count != input_profile_count:
            raise ValueError(
                f"Expected {input_profile_count} profiles, "
                f"database contains {database_profile_count}"
            )

        computed_at = datetime.now(
            timezone.utc
        ).replace(tzinfo=None)

        # DELETE is transactional with InnoDB.
        # Never use TRUNCATE for atomic replacement.
        cursor.execute(
            "DELETE FROM cluster_assignments"
        )

        insert_sql = """
            INSERT INTO cluster_assignments (
                profile_id,
                cluster_id,
                cluster_label,
                cluster_size,
                data_revision,
                computed_at
            )
            VALUES (%s, %s, %s, %s, %s, %s)
        """

        for start in range(0, len(rows), BATCH_SIZE):

            batch = [
                row + (data_revision, computed_at)
                for row in rows[
                    start:start + BATCH_SIZE
                ]
            ]

            cursor.executemany(
                insert_sql,
                batch,
            )

        # Verify the stored assignment count.
        cursor.execute(
            "SELECT COUNT(*) FROM cluster_assignments"
        )

        stored_count = cursor.fetchone()[0]

        if stored_count != eligible_count:
            raise RuntimeError(
                f"Expected {eligible_count} assignments, "
                f"stored {stored_count}"
            )

        # Verify stored cluster sizes and metadata.
        cursor.execute(
            """
            SELECT
                cluster_id,
                COUNT(*),
                MIN(cluster_size),
                MAX(cluster_size),
                COUNT(DISTINCT cluster_label)
            FROM cluster_assignments
            GROUP BY cluster_id
            ORDER BY cluster_id
            """
        )

        stored_clusters = cursor.fetchall()

        if len(stored_clusters) != selected_k:
            raise RuntimeError(
                "Stored cluster count does not match selected K"
            )

        for (
            cluster_id,
            actual_size,
            minimum_size,
            maximum_size,
            label_count,
        ) in stored_clusters:

            if (
                actual_size != minimum_size
                or actual_size != maximum_size
                or label_count != 1
            ):
                raise RuntimeError(
                    f"Inconsistent stored cluster {cluster_id}"
                )

        # Update clustering state in the same transaction.
        state_values = (
            data_revision,
            computed_at,
            selected_k,
            silhouette_score,
            stored_count,
            eligible_count,
            input_profile_count,
        )

        cursor.execute(
            """
            INSERT INTO clustering_state (
                id,
                computed_revision,
                computed_at,
                selected_k,
                silhouette_score,
                assignment_count,
                eligible_count,
                input_profile_count
            )
            VALUES (
                1, %s, %s, %s, %s, %s, %s, %s
            )
            ON DUPLICATE KEY UPDATE
                computed_revision = %s,
                computed_at = %s,
                selected_k = %s,
                silhouette_score = %s,
                assignment_count = %s,
                eligible_count = %s,
                input_profile_count = %s
            """,
            state_values + state_values,
        )

        conn.commit()

        return {
            "data_revision": data_revision,
            "assignment_count": stored_count,
            "eligible_count": eligible_count,
            "input_profile_count": input_profile_count,
            "selected_k": selected_k,
            "silhouette_score": silhouette_score,
            "coverage_pct": (
                100.0 * stored_count / input_profile_count
            ),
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