

import argparse
import json
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from spark_config import create_spark_session
from data_loader import load_export
from preprocessing import preprocess_profiles
from feature_extraction import extract_features
from similarity import find_similar_profiles
from similarity_persistence import (
    publish_similarity,
    StaleRevisionError,
    SyncBusyError,
    SYNC_LOCK_NAME,
)
from connectors.database_connection import get_connection
from connectors.export_for_spark import build_export

DEFAULT_INPUT = ROOT_DIR / "tests" / "fixtures" / "export_sample.json"
DEFAULT_OUTPUT = ROOT_DIR / ".venv" / "ml_results" / "similarity_results.json"
TOP_K = 5


def run_similarity_pipeline(profiles, k=TOP_K):
    """Runs preprocessing, TF-IDF and similarity."""
    if k <= 0:
        raise ValueError("K must be greater than zero")

    processed = preprocess_profiles(profiles)
    featured, model = extract_features(processed)
    return find_similar_profiles(featured, k)


def save_local_results(recommendations, output_path, data_revision,
                       profile_count, k):
    """Save similarity results to a local JSON file atomically."""
    output_path = Path(output_path).resolve()
    output_path.parent.mkdir(parents=True, exist_ok=True)

    rows = recommendations.orderBy("profile_id", "rank_position").collect()
    results = [row.asDict(recursive=True) for row in rows]

    output_data = {
        "metadata": {
            "format_version": 1,
            "data_revision": data_revision,
            "computed_at": datetime.now(timezone.utc).isoformat(),
            "profile_count": profile_count,
            "recommendation_count": len(results),
            "top_k": k,
            "algorithm": "TF-IDF + Cosine Similarity",
        },
        "similar_profiles": results,
    }

    temporary_path = output_path.with_name(output_path.name + ".tmp")
    with open(temporary_path, "w", encoding="utf-8") as file:
        json.dump(output_data, file, indent=4, ensure_ascii=False)
    temporary_path.replace(output_path)
    return len(results)


def verify_database_export(input_path):
    """Verify that the supplied export matches the current database snapshot."""
    with open(input_path, encoding="utf-8") as file:
        supplied = json.load(file)

    conn = get_connection()
    cursor = None
    try:
        cursor = conn.cursor(buffered=True)
        cursor.execute("SELECT GET_LOCK(%s, 0)", (SYNC_LOCK_NAME,))
        if cursor.fetchone()[0] != 1:
            raise SyncBusyError("A synchronization is running.")

        cursor.execute("SELECT status FROM sync_logs ORDER BY id DESC LIMIT 1")
        last_sync = cursor.fetchone()
        if last_sync and last_sync[0] in ("running", "failed"):
            raise RuntimeError("Latest synchronization is incomplete or failed.")

        current = build_export(conn)
        supplied_metadata = supplied["metadata"]
        current_metadata = current["metadata"]

        if supplied_metadata["data_revision"] != current_metadata["data_revision"]:

            raise StaleRevisionError("The supplied export has an old data revision.")

        for field in ("format_version", "profile_count"):
            if supplied_metadata[field] != current_metadata[field]:
                raise ValueError(f"Export metadata mismatch: {field}")

        if supplied["profiles"] != current["profiles"]:
            raise ValueError("The input does not match the database snapshot.")

        return supplied_metadata
    finally:
        try:
            if cursor is not None:
                cursor.close()
        finally:
            # Closing the connection releases the named MySQL lock.
            conn.close()


def execute_pipeline(args):
    input_path = (args.input if args.input is not None else DEFAULT_INPUT).resolve()
    output_path = args.output.resolve()
    publish_to_db = args.input is not None and not args.dry_run

    if args.k <= 0:
        raise ValueError("--k must be greater than zero")
    if publish_to_db and args.k > TOP_K:
        raise ValueError("Database publication supports K up to 5")
    if input_path == output_path:
        raise ValueError("Input and output must be different files")

    fixture_dir = (ROOT_DIR / "tests" / "fixtures").resolve()
    if publish_to_db and input_path.is_relative_to(fixture_dir):
        raise ValueError("Test fixtures cannot be published to MySQL. Use --dry-run.")

    start_time = time.perf_counter()

    with TemporaryDirectory(prefix="smarthelix_similarity_") as temp_dir:
        # Use the same private snapshot for verification and calculation.
        snapshot_path = Path(temp_dir) / "profiles.json"
        shutil.copyfile(input_path, snapshot_path)

        if publish_to_db:
            print("Verifying database export...")
            metadata = verify_database_export(snapshot_path)
        else:
            with open(snapshot_path, encoding="utf-8") as file:
                metadata = json.load(file)["metadata"]

        spark = create_spark_session("SmartHelixSimilarityPipeline")
        profiles = None
        recommendations = None

        try:
            print("\n===== SMARTHELIX SIMILARITY PIPELINE =====")
            print("Publish to MySQL:", publish_to_db)

            profiles, data_revision = load_export(spark, snapshot_path)
            profiles = profiles.cache()
            profile_count = profiles.count()

            if profile_count == 0:
                raise ValueError("The export contains no profiles")
            if profile_count != metadata["profile_count"]:
                raise ValueError("Export profile count mismatch")
            if data_revision != metadata["data_revision"]:
                raise ValueError("Export data revision mismatch")

            print("\n===== INPUT DATA =====")
            print("Input file:", input_path)
            print("Data revision:", data_revision)
            print("Number of profiles:", profile_count)

            print("\n===== RUNNING ML PIPELINE =====")
            recommendations = run_similarity_pipeline(profiles, args.k).cache()
            recommendation_count = recommendations.count()
            print("Recommendations:", recommendation_count)

            print("\n===== SIMILAR PROFILES =====")
            recommendations.orderBy("profile_id", "rank_position").show(25, truncate=False)

            print("\n===== SAVING LOCAL RESULTS =====")
            saved_count = save_local_results(
                recommendations, output_path, data_revision, profile_count, args.k
            )
            if saved_count != recommendation_count:
                raise RuntimeError("Recommendation count mismatch")

            if publish_to_db:
                print("\n===== PUBLISHING TO MYSQL =====")
                publication = publish_similarity(recommendations, data_revision)
                print(json.dumps(publication, indent=2))
                print("MYSQL PUBLICATION SUCCESSFUL!")
            else:
                print("\nDRY RUN: No database changes.")

            elapsed = time.perf_counter() - start_time
            print("\n===== FINAL PIPELINE SUMMARY =====")
            print("Data revision:", data_revision)
            print("Input profiles:", profile_count)
            print("Top-K:", args.k)
            print("Saved recommendations:", saved_count)
            print("Published to MySQL:", publish_to_db)
            print("Output file:", output_path)
            print(f"Total execution time: {elapsed:.3f} seconds")
            print("\nSIMILARITY PIPELINE COMPLETED SUCCESSFULLY!")
        finally:
            try:
                if recommendations is not None:
                    recommendations.unpersist()
                if profiles is not None:
                    profiles.unpersist()
            finally:
                spark.stop()


def main():
    parser = argparse.ArgumentParser(description="SmartHelix Similarity Pipeline")
    parser.add_argument("--input", type=Path, default=None)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--k", type=int, default=TOP_K)
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Calculate recommendations without database publication",
    )

    try:
        args = parser.parse_args()
    except SystemExit as error:
        return 0 if error.code == 0 else 1

    try:
        execute_pipeline(args)
        return 0
    except (StaleRevisionError, SyncBusyError) as error:
        print(f"BUSY OR STALE: {error}", file=sys.stderr)
        return 3
    except Exception as error:
        print(f"PIPELINE FAILED: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
