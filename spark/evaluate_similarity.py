
import argparse
import time

from pathlib import Path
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

TOP_K = 5


def evaluate_similarity(spark, file_path, k=TOP_K):

    start_time = time.perf_counter()

    # Step 1: Load profiles
    profiles = load_profiles(
        spark,
        file_path
    ).cache()

    profile_count = profiles.count()

    print("\n===== DATASET INFORMATION =====")
    print("Number of profiles:", profile_count)

    profiles.groupBy("category").count().orderBy(
        F.col("count").desc()
    ).show(truncate=False)

    # Step 2: Preprocessing
    processed = preprocess_profiles(
        profiles
    ).cache()

    processed_count = processed.count()

    print("Processed profiles:", processed_count)

    if processed_count < 2:
        raise ValueError(
            "At least two valid profiles are required"
        )

    # Step 3: TF-IDF
    feature_start = time.perf_counter()

    featured, model = extract_features(processed)

    featured = featured.cache()

    featured.count()

    feature_time = (
        time.perf_counter() - feature_start
    )

    print("\n===== TF-IDF =====")
    print("Feature extraction completed")
    print(f"Execution time: {feature_time:.3f} seconds")

    # Step 4: Exact cosine similarity
    similarity_start = time.perf_counter()

    similarities = calculate_similarity(
        featured
    ).cache()

    pair_count = similarities.count()

    similarity_time = (
        time.perf_counter() - similarity_start
    )

    print("\n===== COSINE SIMILARITY =====")
    print("Valid compared pairs:", pair_count)
    print(
        f"Execution time: "
        f"{similarity_time:.3f} seconds"
    )

    # Step 5: Top-K recommendations
    ranking_start = time.perf_counter()

    recommendations = get_top_k_similar_profiles(
        similarities,
        k
    ).cache()

    recommendation_count = recommendations.count()

    ranking_time = (
        time.perf_counter() - ranking_start
    )

    print("\n===== TOP-K RECOMMENDATIONS =====")
    print("K:", k)
    print("Total recommendations:", recommendation_count)

    print(
        f"Ranking time: "
        f"{ranking_time:.3f} seconds"
    )

    # Step 6: Add profile names and categories
    profile_info = processed.select(
        F.col("id").alias("profile_id"),
        F.col("name").alias("profile_name"),
        F.col("category").alias("profile_category")
    )

    similar_info = processed.select(
        F.col("id").alias("similar_profile_id"),
        F.col("name").alias("similar_profile_name"),
        F.col("category").alias("similar_category")
    )

    readable_results = (
        recommendations
        .join(profile_info, "profile_id")
        .join(similar_info, "similar_profile_id")
    ).cache()

    print("\n===== READABLE RESULTS =====")

    readable_results.select(
        "profile_id",
        "profile_name",
        "similar_profile_id",
        "similar_profile_name",
        F.round(
            "similarity_score", 4
        ).alias("similarity_score"),
        "rank_position"
    ).orderBy(
        "profile_id",
        "rank_position"
    ).show(50, truncate=False)

    # Step 7: Strongest similarities
    print("\n===== TOP 10 STRONGEST MATCHES =====")

    readable_results.filter(
        F.col("profile_id") <
        F.col("similar_profile_id")
    ).orderBy(
        F.col("similarity_score").desc(),
        "profile_id",
        "similar_profile_id"
    ).select(
        "profile_name",
        "similar_profile_name",
        F.round(
            "similarity_score", 4
        ).alias("similarity_score")
    ).show(10, truncate=False)

    # Step 8: Score statistics
    print("\n===== SCORE STATISTICS =====")

    recommendations.agg(
        F.min("similarity_score").alias("min_score"),
        F.max("similarity_score").alias("max_score"),
        F.avg("similarity_score").alias("avg_score")
    ).show(truncate=False)

    # Step 9: Category agreement
    known_categories = readable_results.filter(
        F.col("profile_category").isNotNull() &
        F.col("similar_category").isNotNull() &
        (F.trim("profile_category") != "") &
        (F.trim("similar_category") != "")
    )

    known_count = known_categories.count()

    same_category_count = known_categories.filter(
        F.lower(F.trim("profile_category")) ==
        F.lower(F.trim("similar_category"))
    ).count()

    category_agreement = (
        same_category_count / known_count
        if known_count > 0 else None
    )

    print("\n===== CATEGORY AGREEMENT =====")

    print(
        "Recommendations with the same category:",
        same_category_count
    )

    print(
        "Recommendations with known categories:",
        known_count
    )

    if category_agreement is not None:

        print(
            f"Category agreement: "
            f"{category_agreement * 100:.2f}%"
        )

    else:
        print("Category agreement: N/A")

    # Step 10: Validation
    print("\n===== VALIDATION =====")

    assert recommendations.filter(
        F.col("profile_id") ==
        F.col("similar_profile_id")
    ).count() == 0

    print("No self-similarity: PASSED")

    assert recommendations.filter(
        F.col("similarity_score").isNull() |
        (F.col("similarity_score") <= 0) |
        (F.col("similarity_score") > 1)
    ).count() == 0

    print("Score range: PASSED")

    assert recommendations.groupBy(
        "profile_id",
        "similar_profile_id"
    ).count().filter(
        F.col("count") > 1
    ).count() == 0

    print("No duplicate recommendations: PASSED")

    assert recommendations.groupBy(
        "profile_id"
    ).count().filter(
        F.col("count") > k
    ).count() == 0

    print("Top-K limit: PASSED")

    coverage_count = recommendations.select(
        "profile_id"
    ).distinct().count()

    total_time = time.perf_counter() - start_time

    print("\n===== FINAL EVALUATION SUMMARY =====")

    print("Input profiles:", profile_count)
    print("Processed profiles:", processed_count)
    print("Valid compared pairs:", pair_count)
    print("Total recommendations:", recommendation_count)
    print("Profiles with recommendations:", coverage_count)
    print(
        f"Recommendation coverage: "
        f"{coverage_count / processed_count * 100:.2f}%"
    )
    print(f"Feature extraction time: {feature_time:.3f}s")
    print(f"Similarity time: {similarity_time:.3f}s")
    print(f"Ranking time: {ranking_time:.3f}s")
    print(f"Total evaluation time: {total_time:.3f}s")

    print("\nALL EVALUATION CHECKS PASSED!")

    return recommendations


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--input",
        type=Path,
        default=SAMPLE_PATH
    )

    parser.add_argument(
        "--k",
        type=int,
        default=TOP_K
    )

    args = parser.parse_args()

    spark = create_spark_session(
        "SmartHelixSimilarityEvaluation"
    )

    try:

        evaluate_similarity(
            spark,
            args.input,
            args.k
        )

    finally:
        spark.stop()
