
"""Run matchmaking from a fresh database snapshot and publish results."""

import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

ROOT_DIR = Path(__file__).resolve().parents[1]

if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from connectors.database_connection import get_connection
from connectors.export_for_spark import write_export

from spark_config import create_spark_session
from data_loader import load_export
from matchmaking import compute_partners

from matchmaking_persistence import (
    publish_partners,
    SyncBusyError,
    SYNC_LOCK_NAME,
)


def export_database_snapshot(output_path):
    """Export a consistent snapshot while preventing connector sync."""

    conn = get_connection()
    cursor = None
    lock_acquired = False

    try:
        cursor = conn.cursor(buffered=True)

        cursor.execute(
            "SELECT GET_LOCK(%s, 0)",
            (SYNC_LOCK_NAME,),
        )

        lock_acquired = cursor.fetchone()[0] == 1

        if not lock_acquired:
            raise SyncBusyError(
                "A synchronization is running. Try again later."
            )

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

        conn.commit()

        metadata = write_export(conn, output_path)

        return metadata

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


def main():
    start_time = perf_counter()

    spark = None
    profiles = None
    results = None

    try:
        with TemporaryDirectory(
            prefix="smarthelix_matchmaking_"
        ) as temp_dir:

            export_path = Path(temp_dir) / "profiles.json"

            print("\n[1/4] Exporting database snapshot...")

            metadata = export_database_snapshot(export_path)

            print(json.dumps(metadata, indent=2))

            print("\n[2/4] Computing matchmaking results...")

            spark = create_spark_session(
                "SmartHelixMatchmakingPipeline"
            )

            profiles, data_revision = load_export(
                spark, export_path
            )

            profiles = profiles.cache()

            profile_count = profiles.count()

            if profile_count != metadata["profile_count"]:
                raise RuntimeError(
                    "Export profile count mismatch"
                )

            if data_revision != metadata["data_revision"]:
                raise RuntimeError(
                    "Export data revision mismatch"
                )

            compute_start = perf_counter()

            results = compute_partners(profiles).cache()

            recommendation_count = results.count()

            covered_profiles = (
                results.select("profile_id")
                .distinct()
                .count()
            )

            compute_time = perf_counter() - compute_start

            coverage_pct = (
                100.0 * covered_profiles / profile_count
                if profile_count
                else 0.0
            )

            print("Input profiles:", profile_count)
            print("Data revision:", data_revision)
            print("Recommendations:", recommendation_count)
            print("Profiles with recommendations:", covered_profiles)

            results.show(10, truncate=False)

            print("\n[3/4] Publishing results to MySQL...")

            publication = publish_partners(
                results,
                data_revision,
            )

            print("\n[4/4] Pipeline completed successfully")

            summary = {
                "status": "success",
                "data_revision": data_revision,
                "input_profiles": profile_count,
                "recommendation_count": recommendation_count,
                "profiles_with_recommendations": covered_profiles,
                "profiles_without_recommendations": (
                    profile_count - covered_profiles
                ),
                "profile_coverage_pct": round(coverage_pct, 4),
                "stored_recommendations": (
                    publication["recommendation_count"]
                ),
                "computed_at": publication["computed_at"],
                "compute_time_seconds": round(compute_time, 4),
                "total_time_seconds": round(
                    perf_counter() - start_time, 4
                ),
            }

            print(json.dumps(summary, indent=2))

    finally:
        if results is not None:
            results.unpersist()

        if profiles is not None:
            profiles.unpersist()

        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
