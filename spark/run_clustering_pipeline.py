"""Compute and publish business profile clustering results."""

import argparse
import json
import sys

from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

ROOT_DIR = Path(__file__).resolve().parents[1]

if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from spark_config import create_spark_session
from data_loader import load_export
from preprocessing import preprocess_profiles
from feature_extraction import extract_features

from clustering import (
    run_clustering,
    DEFAULT_K_VALUES,
    DEFAULT_SEED,
)

from clustering_persistence import (
    publish_clusters,
    StaleRevisionError,
    SyncBusyError,
)

from run_matchmaking_pipeline import prepare_snapshot


def execute_pipeline(input_path=None):
    """Compute clustering and publish a verified database snapshot."""

    start_time = perf_counter()

    spark = None
    profiles = None
    featured_profiles = None
    assignments = None

    with TemporaryDirectory(
        prefix="smarthelix_clustering_"
    ) as temp_dir:

        export_path = Path(temp_dir) / "profiles.json"

        metadata = prepare_snapshot(
            input_path,
            export_path,
        )

        print(json.dumps(metadata, indent=2))

        try:
            # -----------------------------------------
            # 1. Load and validate the snapshot
            # -----------------------------------------

            print("\n[2/5] Loading business profiles...")

            spark = create_spark_session(
                "SmartHelixClusteringPipeline"
            )

            profiles, data_revision = load_export(
                spark,
                export_path,
            )

            profiles = profiles.cache()

            input_count = profiles.count()

            if input_count != metadata["profile_count"]:
                raise RuntimeError(
                    "Export profile count mismatch"
                )

            if data_revision != metadata["data_revision"]:
                raise RuntimeError(
                    "Export data revision mismatch"
                )

            if input_count < 3:
                raise ValueError(
                    "At least three input profiles "
                    "are required for clustering"
                )

            print("Input profiles:", input_count)
            print("Data revision:", data_revision)

            # -----------------------------------------
            # 2. Extract normalized TF-IDF features
            # -----------------------------------------

            print("\n[3/5] Extracting TF-IDF features...")

            feature_start = perf_counter()

            processed = preprocess_profiles(profiles)

            featured_profiles, feature_model = (
                extract_features(processed)
            )

            featured_profiles = (
                featured_profiles.cache()
            )

            featured_count = featured_profiles.count()

            feature_time = (
                perf_counter() - feature_start
            )

            if featured_count < 3:
                raise ValueError(
                    "Insufficient featured profiles "
                    "for clustering"
                )

            if featured_count > input_count:
                raise RuntimeError(
                    "Featured profile count exceeds "
                    "input profile count"
                )

            print("Featured profiles:", featured_count)

            print(
                f"Feature extraction time: "
                f"{feature_time:.2f}s"
            )

            # -----------------------------------------
            # 3. Train and select the best K-Means model
            # -----------------------------------------

            print("\n[4/5] Computing clustering results...")

            clustering_start = perf_counter()

            result = run_clustering(
                featured_profiles,
                k_values=DEFAULT_K_VALUES,
                seed=DEFAULT_SEED,
            )

            assignments = result["assignments"].cache()

            assigned_count = assignments.count()

            eligible_count = result["eligible_count"]
            selected_k = result["best_k"]
            silhouette_score = result["silhouette_score"]

            clustering_time = (
                perf_counter() - clustering_start
            )

            if assigned_count != eligible_count:
                raise RuntimeError(
                    "Assignment count does not match "
                    "eligible profile count"
                )

            if eligible_count > featured_count:
                raise RuntimeError(
                    "Eligible profile count exceeds "
                    "featured profile count"
                )

            print("\n===== MODEL COMPARISON =====")

            for metric in result["metrics"]:

                print(
                    f"K={metric['k']} | "
                    f"Status={metric['status']} | "
                    f"Silhouette="
                    f"{metric['silhouette_score']} | "
                    f"Training cost="
                    f"{metric['training_cost']}"
                )

            print("\nSelected K:", selected_k)

            print(
                f"Silhouette score: "
                f"{silhouette_score:.6f}"
            )

            print("Eligible profiles:", eligible_count)
            print("Assigned profiles:", assigned_count)

            print(
                "Excluded profiles:",
                input_count - eligible_count,
            )

            assignments.orderBy(
                "profile_id"
            ).show(10, truncate=False)

            # -----------------------------------------
            # 4. Publish results transactionally
            # -----------------------------------------

            print("\n[5/5] Publishing clusters to MySQL...")

            publication_start = perf_counter()

            publication = publish_clusters(
                assignments=assignments,
                data_revision=data_revision,
                selected_k=selected_k,
                silhouette_score=silhouette_score,
                eligible_count=eligible_count,
                input_profile_count=input_count,
            )

            publication_time = (
                perf_counter() - publication_start
            )

            if (
                publication["assignment_count"]
                != assigned_count
            ):
                raise RuntimeError(
                    "Published assignment count mismatch"
                )

            if publication["data_revision"] != data_revision:
                raise RuntimeError(
                    "Published revision mismatch"
                )

            # -----------------------------------------
            # 5. Final execution summary
            # -----------------------------------------

            summary = {
                "status": "success",

                "input_mode": (
                    "database_snapshot"
                    if input_path is None
                    else "supplied_export"
                ),

                "data_revision": data_revision,

                "input_profiles": input_count,

                "featured_profiles": featured_count,

                "eligible_profiles": eligible_count,

                "excluded_profiles": (
                    input_count - eligible_count
                ),

                "assigned_profiles": assigned_count,

                "stored_assignments": (
                    publication["assignment_count"]
                ),

                "profile_coverage_pct": round(
                    publication["coverage_pct"], 4
                ),

                "selected_k": selected_k,

                "silhouette_score": silhouette_score,

                "seed": DEFAULT_SEED,

                "computed_at": publication["computed_at"],

                "feature_time_seconds": round(
                    feature_time, 4
                ),

                "clustering_time_seconds": round(
                    clustering_time, 4
                ),

                "publication_time_seconds": round(
                    publication_time, 4
                ),

                "total_time_seconds": round(
                    perf_counter() - start_time, 4
                ),
            }

            print(
                "\n===== CLUSTERING PIPELINE SUCCESS ====="
            )

            print(json.dumps(summary, indent=2))

            return summary

        finally:

            try:
                if assignments is not None:
                    assignments.unpersist()

            finally:
                try:
                    if featured_profiles is not None:
                        featured_profiles.unpersist()

                finally:
                    try:
                        if profiles is not None:
                            profiles.unpersist()

                    finally:
                        if spark is not None:
                            spark.stop()


def main(argv=None):

    parser = argparse.ArgumentParser(
        description="SmartHelix Clustering Pipeline"
    )

    parser.add_argument(
        "--input",
        type=Path,
        default=None,
        help=(
            "Use an existing verified database export "
            "instead of creating a new snapshot."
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