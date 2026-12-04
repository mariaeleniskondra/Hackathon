
"""Run matchmaking from a database snapshot and publish results."""

import argparse
import json
import shutil
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

ROOT_DIR = Path(__file__).resolve().parents[1]

if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from connectors.database_connection import get_connection
from connectors.export_for_spark import build_export, write_export

from spark_config import create_spark_session
from data_loader import load_export
from matchmaking import compute_partners

from matchmaking_persistence import (
    publish_partners,
    StaleRevisionError,
    SyncBusyError,
    SYNC_LOCK_NAME,
)


def check_latest_sync(cursor):
    """Reject snapshots after an incomplete or failed sync."""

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

        check_latest_sync(cursor)

        conn.commit()

        return write_export(conn, output_path)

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


def verify_database_export(input_path):
    """Verify that the supplied export matches the database snapshot."""

    with open(input_path, encoding="utf-8") as file:
        supplied = json.load(file)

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

        check_latest_sync(cursor)

        current = build_export(conn)

        supplied_metadata = supplied["metadata"]
        current_metadata = current["metadata"]

        if (
            supplied_metadata["data_revision"]
            != current_metadata["data_revision"]
        ):
            raise StaleRevisionError(
                "The supplied export has an old data revision."
            )

        for field in ("format_version", "profile_count"):
            if supplied_metadata[field] != current_metadata[field]:
                raise ValueError(
                    f"Export metadata mismatch: {field}"
                )

        if supplied["profiles"] != current["profiles"]:
            raise ValueError(
                "The input does not match the database snapshot."
            )

        return supplied_metadata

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


def prepare_snapshot(input_path, export_path):
    """Create or verify the private snapshot used for computation."""

    if input_path is None:
        print("\n[1/4] Exporting database snapshot...")

        return export_database_snapshot(export_path)

    input_path = Path(input_path).resolve()

    if not input_path.is_file():
        raise FileNotFoundError(
            f"Input export not found: {input_path}"
        )

    fixture_dir = (ROOT_DIR / "tests" / "fixtures").resolve()

    if input_path.is_relative_to(fixture_dir):
        raise ValueError(
            "Test fixtures cannot be published to MySQL."
        )

    print("\n[1/4] Verifying supplied database snapshot...")
    print("Input file:", input_path)

    shutil.copyfile(input_path, export_path)

    return verify_database_export(export_path)


def execute_pipeline(input_path=None):
    """Compute and publish matchmaking recommendations."""

    start_time = perf_counter()

    spark = None
    profiles = None
    results = None

    with TemporaryDirectory(
        prefix="smarthelix_matchmaking_"
    ) as temp_dir:

        export_path = Path(temp_dir) / "profiles.json"

        metadata = prepare_snapshot(
            input_path,
            export_path,
        )

        print(json.dumps(metadata, indent=2))

        try:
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
            print(
                "Profiles with recommendations:",
                covered_profiles,
            )

            results.show(10, truncate=False)

            print("\n[3/4] Publishing results to MySQL...")

            publication = publish_partners(
                results,
                data_revision,
            )

            if (
                publication["recommendation_count"]
                != recommendation_count
            ):
                raise RuntimeError(
                    "Published recommendation count mismatch"
                )

            summary = {
                "status": "success",
                "input_mode": (
                    "database_snapshot"
                    if input_path is None
                    else "supplied_export"
                ),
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

            print("\n[4/4] Pipeline completed successfully")
            print(json.dumps(summary, indent=2))

            return summary

        finally:
            try:
                if results is not None:
                    results.unpersist()
            finally:
                try:
                    if profiles is not None:
                        profiles.unpersist()
                finally:
                    if spark is not None:
                        spark.stop()


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="SmartHelix Matchmaking Pipeline"
    )

    parser.add_argument(
        "--input",
        type=Path,
        default=None,
        help=(
            "Use an existing database export instead of "
            "creating a new snapshot."
        ),
    )

    try:
        args = parser.parse_args(argv)
    except SystemExit as error:
        return 0 if error.code == 0 else 1

    try:
        execute_pipeline(args.input)
        return 0

    except (StaleRevisionError, SyncBusyError) as error:
        print(
            f"BUSY OR STALE: {error}",
            file=sys.stderr,
        )
        return 3

    except Exception as error:
        print(
            f"PIPELINE FAILED: {error}",
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())
