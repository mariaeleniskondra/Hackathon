
import argparse

from pathlib import Path
from statistics import mean

from pyspark.sql import functions as F

from spark_config import create_spark_session
from data_loader import load_profiles
from preprocessing import preprocess_profiles
from feature_extraction import extract_features

from similarity import (
    calculate_similarity,
    get_top_k_similar_profiles
)


ROOT_DIR = Path(__file__).resolve().parents[1]

SAMPLE_PATH = (
    ROOT_DIR / ".venv" / "evaluation_data"
    / "sample_profiles.json"
)

MERGED_SAMPLE_PATH = (
    ROOT_DIR / "datasets" / "sample_profiles.json"
)

TOP_K = 5


# Expected similarity groups from expected_results.md
EXPECTED_GROUPS = {

    "Software and web development":
        list(range(1, 10)),

    "Digital marketing":
        list(range(10, 18)),

    "Design, branding and photography":
        list(range(18, 26)),

    "Agriculture, food and food logistics":
        list(range(26, 34)),

    "Accounting, legal and business consulting":
        list(range(34, 42))
}


def calculate_quality_metrics(
    recommendations,
    profile_names,
    k=TOP_K
):
    """Evaluates recommendations against expected groups."""

    grouped_recommendations = {}

    rows = recommendations.orderBy(
        "profile_id",
        "rank_position"
    ).collect()

    for row in rows:

        profile_id = row["profile_id"]

        grouped_recommendations.setdefault(
            profile_id, []
        ).append(
            row["similar_profile_id"]
        )

    all_metrics = []

    for group_name, group_ids in EXPECTED_GROUPS.items():

        group_metrics = []

        print("\n" + "=" * 70)
        print("GROUP:", group_name)
        print("=" * 70)

        for profile_id in group_ids:

            relevant_ids = set(group_ids) - {profile_id}

            predicted_ids = grouped_recommendations.get(
                profile_id, []
            )[:k]

            relevant_predictions = (
                set(predicted_ids) & relevant_ids
            )

            hits = len(relevant_predictions)

            precision = hits / k

            recall = hits / len(relevant_ids)

            hit_rate = int(hits > 0)

            majority_success = int(hits > k / 2)

            result = {
                "profile_id": profile_id,
                "group": group_name,
                "precision": precision,
                "recall": recall,
                "hit_rate": hit_rate,
                "majority_success": majority_success,
                "hits": hits
            }

            group_metrics.append(result)

            all_metrics.append(result)

            name = profile_names.get(
                profile_id, "Unknown"
            )

            status = (
                "PASS" if majority_success else "FAIL"
            )

            print(
                f"ID: {profile_id:2d} | "
                f"{name:25s} | "
                f"Hits: {hits}/{k} | "
                f"Precision: {precision:.2f} | "
                f"Recall: {recall:.2f} | "
                f"{status}"
            )

        print("\n--- GROUP SUMMARY ---")

        print(
            f"Precision@{k}: "
            f"{mean(m['precision'] for m in group_metrics):.4f}"
        )

        print(
            f"Recall@{k}: "
            f"{mean(m['recall'] for m in group_metrics):.4f}"
        )

        print(
            "Majority Success Rate: "
            f"{mean(m['majority_success'] for m in group_metrics) * 100:.2f}%"
        )

    return all_metrics


def evaluate_quality(spark, file_path, k=TOP_K):

    if k <= 0:
        raise ValueError("K must be greater than zero")

    # Load and preprocess profiles
    profiles = load_profiles(
        spark,
        file_path
    )

    processed = preprocess_profiles(
        profiles
    ).cache()

    profile_names = {
        row["id"]: row["name"] or "Unknown"
        for row in processed.select(
            "id", "name"
        ).collect()
    }

    profile_count = len(profile_names)

    expected_ids = {
        profile_id
        for group_ids in EXPECTED_GROUPS.values()
        for profile_id in group_ids
    }

    missing_ids = expected_ids - set(profile_names)

    if missing_ids:
        raise ValueError(
            f"Missing expected profiles: {sorted(missing_ids)}"
        )

    print("\n===== DATASET INFORMATION =====")

    print("Total profiles:", profile_count)

    print(
        "Profiles with expected groups:",
        len(expected_ids)
    )

    print("Number of groups:", len(EXPECTED_GROUPS))

    print("Top-K:", k)

    # Feature extraction
    featured, model = extract_features(
        processed
    )

    featured = featured.cache()

    featured.count()

    # Exact cosine similarity
    similarities = calculate_similarity(
        featured
    ).cache()

    similarities.count()

    # Top-K recommendations
    recommendations = get_top_k_similar_profiles(
        similarities,
        k
    ).cache()

    recommendation_count = recommendations.count()

    # Evaluate expected groups
    metrics = calculate_quality_metrics(
        recommendations,
        profile_names,
        k
    )

    # Overall quality metrics
    precision_at_k = mean(
        m["precision"] for m in metrics
    )

    recall_at_k = mean(
        m["recall"] for m in metrics
    )

    hit_rate = mean(
        m["hit_rate"] for m in metrics
    )

    majority_rate = mean(
        m["majority_success"] for m in metrics
    )

    max_possible_recall = mean(
        min(k, len(group_ids) - 1) /
        (len(group_ids) - 1)
        for group_ids in EXPECTED_GROUPS.values()
        for _ in group_ids
    )

    # Recommendation coverage
    recommended_ids = {
        row["profile_id"]
        for row in recommendations.select(
            "profile_id"
        ).distinct().collect()
    }

    missing_recommendations = (
        set(profile_names) - recommended_ids
    )

    coverage = (
        len(recommended_ids) / profile_count
    )

    # Profiles without recommendations
    print("\n===== PROFILES WITHOUT RECOMMENDATIONS =====")

    if missing_recommendations:

        for profile_id in sorted(missing_recommendations):

            print(
                f"ID: {profile_id} | "
                f"Name: {profile_names[profile_id]}"
            )

    else:
        print("All profiles have recommendations")

    # Evaluate different minimum similarity thresholds
    print("\n===== SIMILARITY THRESHOLD ANALYSIS =====")

    thresholds = [
        0.0,
        0.05,
        0.10,
        0.20,
        0.30,
        0.40,
        0.50
    ]

    recommendation_rows = recommendations.collect()

    for threshold in thresholds:

        filtered_rows = [
            row for row in recommendation_rows
            if row["similarity_score"] >= threshold
        ]

        covered_profiles = {
            row["profile_id"]
            for row in filtered_rows
        }

        threshold_coverage = (
            len(covered_profiles) / profile_count
        )

        print(
            f"Threshold: {threshold:.2f} | "
            f"Recommendations: {len(filtered_rows):3d} | "
            f"Coverage: {threshold_coverage * 100:.2f}%"
        )

    # Final evaluation summary
    print("\n" + "=" * 70)

    print("FINAL QUALITY EVALUATION SUMMARY")

    print("=" * 70)

    print("Total profiles:", profile_count)

    print("Evaluated profiles:", len(metrics))

    print("Total recommendations:", recommendation_count)

    print(
        f"Precision@{k}: "
        f"{precision_at_k * 100:.2f}%"
    )

    print(
        f"Recall@{k}: "
        f"{recall_at_k * 100:.2f}%"
    )

    print(
        f"Maximum possible Recall@{k}: "
        f"{max_possible_recall * 100:.2f}%"
    )

    print(
        f"Hit Rate@{k}: "
        f"{hit_rate * 100:.2f}%"
    )

    print(
        "Majority Success Rate: "
        f"{majority_rate * 100:.2f}%"
    )

    print(
        "Profiles passing majority criterion:",
        sum(m["majority_success"] for m in metrics),
        "/",
        len(metrics)
    )

    print(
        f"Recommendation Coverage: "
        f"{coverage * 100:.2f}%"
    )

    print("\nQUALITY EVALUATION COMPLETED SUCCESSFULLY!")

    recommendations.unpersist()
    similarities.unpersist()
    featured.unpersist()
    processed.unpersist()

    return metrics


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    default_path = (
        MERGED_SAMPLE_PATH
        if MERGED_SAMPLE_PATH.is_file()
        else SAMPLE_PATH
    )

    parser.add_argument(
        "--input",
        type=Path,
        default=default_path
    )

    parser.add_argument(
        "--k",
        type=int,
        default=TOP_K
    )

    args = parser.parse_args()

    spark = create_spark_session(
        "SmartHelixSimilarityQualityEvaluation"
    )

    try:

        evaluate_quality(
            spark,
            args.input,
            args.k
        )

    finally:
        spark.stop()
