
"""Evaluate business profile clustering and export experiment results."""

import argparse
import csv
import json
import math

from pathlib import Path
from time import perf_counter

from pyspark.sql import functions as F

from spark_config import create_spark_session
from data_loader import load_export
from preprocessing import preprocess_profiles
from feature_extraction import extract_features

from clustering import (
    run_clustering,
    DEFAULT_K_VALUES,
    DEFAULT_SEED,
    TOP_TERMS
)


ROOT = Path(__file__).resolve().parents[1]

DEFAULT_INPUT = (
    ROOT / "datasets" / "export" / "profiles.json"
)

DEFAULT_OUTPUT = ROOT / "experiments"


def write_csv(path, fieldnames, rows):
    """Write experiment results to a CSV file."""

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with path.open(
        "w",
        encoding="utf-8",
        newline=""
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerows(rows)


def evaluate(input_path, output_dir):

    total_start = perf_counter()

    spark = create_spark_session(
        "SmartHelixClusteringEvaluation"
    )

    profiles = None
    featured_profiles = None
    assignments = None
    cluster_summary = None

    try:

        # -----------------------------------------
        # 1. Load dataset
        # -----------------------------------------

        print("\n[1/5] Loading business profiles...")

        profiles, revision = load_export(
            spark,
            input_path
        )

        profiles = profiles.cache()

        input_count = profiles.count()

        print("Input file:", input_path)
        print("Data revision:", revision)
        print("Input profiles:", input_count)

        if input_count == 0:
            raise ValueError(
                "The input dataset is empty"
            )

        # -----------------------------------------
        # 2. Extract normalized TF-IDF features
        # -----------------------------------------

        print("\n[2/5] Extracting TF-IDF features...")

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

        print("Featured profiles:", featured_count)

        print(
            f"Feature extraction time: "
            f"{feature_time:.2f}s"
        )

        # -----------------------------------------
        # 3. Train and compare K-Means models
        # -----------------------------------------

        print(
            "\n[3/5] Training and evaluating K-Means..."
        )

        clustering_start = perf_counter()

        result = run_clustering(
            featured_profiles,
            k_values=DEFAULT_K_VALUES,
            seed=DEFAULT_SEED
        )

        assignments = result["assignments"].cache()

        cluster_summary = (
            result["cluster_summary"].cache()
        )

        assigned_count = assignments.count()

        summary_rows = [
            row.asDict(recursive=True)
            for row in cluster_summary.collect()
        ]

        clustering_time = (
            perf_counter() - clustering_start
        )

        eligible_count = result["eligible_count"]

        excluded_count = (
            input_count - eligible_count
        )

        coverage = (
            100.0 * assigned_count / input_count
        )

        best_k = result["best_k"]
        best_score = result["silhouette_score"]

        print("\n===== MODEL COMPARISON =====")

        for metric in result["metrics"]:

            print(
                f"K={metric['k']} | "
                f"Status={metric['status']} | "
                f"Silhouette={metric['silhouette_score']} | "
                f"Training cost={metric['training_cost']}"
            )

        print("\nBest K:", best_k)

        print(
            f"Best silhouette score: "
            f"{best_score:.6f}"
        )

        # -----------------------------------------
        # 4. Validate assignments and summaries
        # -----------------------------------------

        print(
            "\n[4/5] Validating cluster assignments..."
        )

        unique_profiles = (
            assignments
            .select("profile_id")
            .distinct()
            .count()
        )

        invalid_assignments = assignments.filter(

            F.col("profile_id").isNull()

            | F.col("cluster_id").isNull()

            | (F.col("cluster_id") < 0)

            | (F.col("cluster_id") >= best_k)

            | F.col("cluster_label").isNull()

            | (F.trim(F.col("cluster_label")) == "")

            | F.col("cluster_size").isNull()

            | (F.col("cluster_size") <= 0)

        ).count()

        unknown_profiles = (
            assignments
            .select("profile_id")
            .join(
                profiles.select(
                    F.col("id").alias("profile_id")
                ),
                "profile_id",
                "left_anti"
            )
            .count()
        )

        assignment_counts = {
            row["cluster_id"]: row["count"]
            for row in (
                assignments
                .groupBy("cluster_id")
                .count()
                .collect()
            )
        }

        assert assigned_count == eligible_count, (
            "Assignment coverage mismatch"
        )

        print("Assignment coverage: PASSED")

        assert unique_profiles == assigned_count, (
            "Duplicate profile assignments"
        )

        print("Unique profile assignments: PASSED")

        assert len(summary_rows) == best_k, (
            "Unexpected cluster count"
        )

        print("Cluster count: PASSED")

        assert invalid_assignments == 0, (
            "Invalid cluster assignments"
        )

        print("Assignment validity: PASSED")

        assert unknown_profiles == 0, (
            "Unknown profile IDs"
        )

        print("Profile ID validation: PASSED")

        assert math.isfinite(best_score)

        assert -1.0 <= best_score <= 1.0

        print("Silhouette range: PASSED")

        assert sum(
            row["cluster_size"]
            for row in summary_rows
        ) == assigned_count

        for row in summary_rows:

            assert (
                row["cluster_size"]
                == assignment_counts.get(
                    row["cluster_id"], 0
                )
            )

        print("Cluster sizes: PASSED")

        # Validate category purity.

        total_dominant = 0

        for row in summary_rows:

            size = row["cluster_size"]

            dominant_count = (
                row["dominant_category_count"]
            )

            dominant_share = (
                row["dominant_category_share"]
            )

            assert 0 <= dominant_count <= size

            assert 0.0 <= dominant_share <= 1.0

            assert math.isclose(
                dominant_share,
                dominant_count / size,
                rel_tol=1e-9,
                abs_tol=1e-9
            )

            total_dominant += dominant_count

        weighted_purity = (
            total_dominant / assigned_count
        )

        assert 0.0 <= weighted_purity <= 1.0

        print("Category purity validation: PASSED")

        # Validate frequent terms.

        for row in summary_rows:

            top_terms = row["top_terms"]

            assert len(top_terms) <= TOP_TERMS

            assert len({
                term["term"]
                for term in top_terms
            }) == len(top_terms)

            expected_order = sorted(
                top_terms,
                key=lambda term: (
                    -term["profile_count"],
                    term["term"]
                )
            )

            assert top_terms == expected_order

            for rank, term in enumerate(
                top_terms,
                start=1
            ):

                assert term["term_rank"] == rank

                assert term["term"].strip()

                assert (
                    1 <= term["profile_count"]
                    <= row["cluster_size"]
                )

        print("Top terms validation: PASSED")

        # -----------------------------------------
        # Display interpretable cluster summaries
        # -----------------------------------------

        print("\n===== CLUSTER SUMMARY =====")

        for row in summary_rows:

            cluster_id = row["cluster_id"]
            size = row["cluster_size"]
            label = row["cluster_label"]

            purity = (
                row["dominant_category_share"]
            )

            print(
                f"\nCluster {cluster_id}: {label}"
            )

            print("Size:", size)

            print(
                f"Dataset share: "
                f"{100.0 * size / assigned_count:.2f}%"
            )

            print(
                "Dominant category:",
                row["dominant_category"]
            )

            print(f"Category purity: {purity:.2%}")

            print("Top terms:")

            for term in row["top_terms"]:

                count = term["profile_count"]

                print(
                    f"  {term['term']}: "
                    f"{count} "
                    f"({count / size:.2%})"
                )

        # -----------------------------------------
        # 5. Export experiment results
        # -----------------------------------------

        print(
            "\n[5/5] Exporting experiment results..."
        )

        output_dir.mkdir(
            parents=True,
            exist_ok=True
        )

        total_time = perf_counter() - total_start

        # Model comparison metrics.

        metrics_rows = []

        for metric in result["metrics"]:

            selected = (
                metric["status"] == "evaluated"
                and metric["k"] == best_k
            )

            metrics_rows.append({

                "data_revision": revision,

                "input_file": input_path.name,

                "input_profiles": input_count,

                "featured_profiles": featured_count,

                "eligible_profiles": eligible_count,

                "excluded_profiles": excluded_count,

                "assigned_profiles": assigned_count,

                "coverage_pct": round(
                    coverage, 6
                ),

                "seed": DEFAULT_SEED,

                "distance_measure": "euclidean",

                "silhouette_distance":
                    "squaredEuclidean",

                "k": metric["k"],

                "status": metric["status"],

                "silhouette_score":
                    metric["silhouette_score"],

                "actual_clusters":
                    metric["actual_clusters"],

                "training_cost":
                    metric["training_cost"],

                "selected": selected,

                "weighted_purity": (
                    round(weighted_purity, 6)
                    if selected else None
                ),

                "weighted_purity_pct": (
                    round(
                        100.0 * weighted_purity,
                        6
                    )
                    if selected else None
                ),

                "reason": metric["reason"],

                "feature_time_seconds": round(
                    feature_time, 6
                ),

                "clustering_time_seconds": round(
                    clustering_time, 6
                ),

                "elapsed_before_export_seconds":
                    round(total_time, 6)
            })

        metrics_path = (
            output_dir / "clustering_metrics.csv"
        )

        write_csv(
            metrics_path,
            list(metrics_rows[0].keys()),
            metrics_rows
        )

        # Individual profile assignments.

        results_path = (
            output_dir / "clustering_results.csv"
        )

        assignment_rows = (

            {
                "data_revision": revision,
                **row.asDict()
            }

            for row in (
                assignments
                .orderBy("profile_id")
                .toLocalIterator()
            )
        )

        write_csv(
            results_path,
            [
                "data_revision",
                "profile_id",
                "cluster_id",
                "cluster_label",
                "cluster_size"
            ],
            assignment_rows
        )

        # Detailed cluster summaries.

        summary_output = []

        for row in summary_rows:

            size = row["cluster_size"]

            summary_output.append({

                "data_revision": revision,

                "selected_k": best_k,

                "cluster_id": row["cluster_id"],

                "cluster_label":
                    row["cluster_label"],

                "cluster_size": size,

                "assigned_profiles":
                    assignment_counts[
                        row["cluster_id"]
                    ],

                "cluster_share_pct": round(
                    100.0 * size / assigned_count,
                    6
                ),

                "dominant_category":
                    row["dominant_category"],

                "dominant_category_count":
                    row["dominant_category_count"],

                "dominant_category_share": round(
                    row["dominant_category_share"],
                    6
                ),

                "purity_pct": round(
                    100.0
                    * row["dominant_category_share"],
                    6
                ),

                "top_terms": json.dumps(
                    row["top_terms"],
                    ensure_ascii=False
                )
            })

        summary_path = (
            output_dir / "clustering_summary.csv"
        )

        write_csv(
            summary_path,
            list(summary_output[0].keys()),
            summary_output
        )

        # Separate frequent-term results.

        term_rows = []

        for row in summary_rows:

            for term in row["top_terms"]:

                term_rows.append({

                    "data_revision": revision,

                    "selected_k": best_k,

                    "cluster_id":
                        row["cluster_id"],

                    "cluster_label":
                        row["cluster_label"],

                    "term_rank":
                        term["term_rank"],

                    "term":
                        term["term"],

                    "profile_count":
                        term["profile_count"],

                    "cluster_size":
                        row["cluster_size"],

                    "profile_share_pct": round(
                        100.0
                        * term["profile_count"]
                        / row["cluster_size"],
                        6
                    )
                })

        terms_path = (
            output_dir / "clustering_top_terms.csv"
        )

        write_csv(
            terms_path,
            [
                "data_revision",
                "selected_k",
                "cluster_id",
                "cluster_label",
                "term_rank",
                "term",
                "profile_count",
                "cluster_size",
                "profile_share_pct"
            ],
            term_rows
        )

        # -----------------------------------------
        # Final evaluation report
        # -----------------------------------------

        print("\n===== FINAL EVALUATION =====")

        print("Data revision:", revision)
        print("Input profiles:", input_count)
        print("Eligible profiles:", eligible_count)
        print("Excluded profiles:", excluded_count)
        print("Assigned profiles:", assigned_count)

        print(f"Coverage: {coverage:.2f}%")

        print("Selected K:", best_k)

        print(
            f"Silhouette score: {best_score:.6f}"
        )

        print(
            f"Weighted purity: {weighted_purity:.2%}"
        )

        print(
            f"Feature extraction time: "
            f"{feature_time:.2f}s"
        )

        print(
            f"Clustering time: "
            f"{clustering_time:.2f}s"
        )

        print(
            f"Total evaluation time: "
            f"{perf_counter() - total_start:.2f}s"
        )

        print("\nGenerated files:")

        print(metrics_path)
        print(results_path)
        print(summary_path)
        print(terms_path)

        print(
            "\nALL CLUSTERING VALIDATIONS PASSED!"
        )

    finally:

        if cluster_summary is not None:
            cluster_summary.unpersist()

        if assignments is not None:
            assignments.unpersist()

        if featured_profiles is not None:
            featured_profiles.unpersist()

        if profiles is not None:
            profiles.unpersist()

        spark.stop()


def main():

    parser = argparse.ArgumentParser(
        description=(
            "Evaluate business profile clustering"
        )
    )

    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_INPUT,
        help="Path to the versioned profile export"
    )

    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT,
        help="Directory for experiment CSV files"
    )

    args = parser.parse_args()

    evaluate(
        args.input.resolve(),
        args.output_dir.resolve()
    )


if __name__ == "__main__":
    main()
