
import math

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from pyspark.sql.window import Window

from spark_config import create_spark_session
from data_loader import load_profiles
from preprocessing import preprocess_profiles
from feature_extraction import extract_features


TOP_K = 5


def cosine_similarity(vector_a, vector_b):
    """Calculates cosine similarity between two vectors."""

    if vector_a is None or vector_b is None:
        return None

    norm_a = float(vector_a.norm(2))
    norm_b = float(vector_b.norm(2))

    if norm_a == 0.0 or norm_b == 0.0:
        return None

    dot_product = float(vector_a.dot(vector_b))

    score = dot_product / (norm_a * norm_b)

    return float(max(0.0, min(1.0, score)))


cosine_similarity_udf = F.udf(
    cosine_similarity,
    DoubleType()
)


def calculate_similarity(profiles):
    """Calculates exact cosine similarity between profiles."""

    left_profiles = profiles.select(
        F.col("id").alias("profile_id"),
        F.col("features").alias("features_a")
    )

    right_profiles = profiles.select(
        F.col("id").alias("similar_profile_id"),
        F.col("features").alias("features_b")
    )

    # Compare all profiles with each other
    pairs = left_profiles.crossJoin(right_profiles)

    # Exclude self-similarity
    pairs = pairs.filter(
        F.col("profile_id") != F.col("similar_profile_id")
    )

    # Calculate cosine similarity
    similarities = pairs.withColumn(
        "similarity_score",
        cosine_similarity_udf(
            F.col("features_a"),
            F.col("features_b")
        )
    )

    # Remove undefined similarities
    similarities = similarities.filter(
        F.col("similarity_score").isNotNull()
    )

    return similarities.select(
        "profile_id",
        "similar_profile_id",
        "similarity_score"
    )


def get_top_k_similar_profiles(similarities, k=TOP_K):
    """Returns the top K similar profiles for each profile."""

    if k <= 0:
        raise ValueError("K must be greater than zero")

    # Exclude profiles with zero similarity
    similarities = similarities.filter(
        F.col("similarity_score") > 0
    )

    # Sort profiles by similarity score
    ranking_window = Window.partitionBy(
        "profile_id"
    ).orderBy(
        F.col("similarity_score").desc(),
        F.col("similar_profile_id").asc()
    )

    recommendations = similarities.withColumn(
        "rank_position",
        F.row_number().over(ranking_window)
    )

    recommendations = recommendations.filter(
        F.col("rank_position") <= k
    )

    return recommendations.select(
        "profile_id",
        "similar_profile_id",
        "similarity_score",
        "rank_position"
    )


def find_similar_profiles(profiles, k=TOP_K):
    """Runs the complete similarity recommendation process."""

    similarities = calculate_similarity(profiles)

    recommendations = get_top_k_similar_profiles(
        similarities,
        k
    )

    return recommendations


if __name__ == "__main__":

    spark = create_spark_session(
        "SmartHelixSimilarity"
    )

    try:

        # Step 1: Load business profiles
        profiles = load_profiles(spark)

        # Step 2: Preprocessing
        processed_profiles = preprocess_profiles(
            profiles
        )

        # Step 3: TF-IDF feature extraction
        featured_profiles, model = extract_features(
            processed_profiles
        )

        featured_profiles = featured_profiles.cache()

        print("\n===== COSINE SIMILARITY =====")

        similarities = calculate_similarity(
            featured_profiles
        ).cache()

        similarities.orderBy(
            "profile_id",
            F.col("similarity_score").desc(),
            "similar_profile_id"
        ).show(25, truncate=False)

        # Step 4: Top-K recommendations
        recommendations = get_top_k_similar_profiles(
            similarities,
            TOP_K
        ).cache()

        print("\n===== TOP-K SIMILAR PROFILES =====")

        recommendations.orderBy(
            "profile_id",
            "rank_position"
        ).show(25, truncate=False)

        # Step 5: Add business names for display
        profile_names = profiles.select(
            F.col("id").alias("profile_id"),
            F.col("name").alias("profile_name")
        )

        similar_names = profiles.select(
            F.col("id").alias("similar_profile_id"),
            F.col("name").alias("similar_profile_name")
        )

        readable_results = (
            recommendations
            .join(profile_names, "profile_id")
            .join(similar_names, "similar_profile_id")
        )

        print("\n===== READABLE RECOMMENDATIONS =====")

        readable_results.select(
            "profile_id",
            "profile_name",
            "similar_profile_id",
            "similar_profile_name",
            F.round("similarity_score", 4).alias(
                "similarity_score"
            ),
            "rank_position"
        ).orderBy(
            "profile_id",
            "rank_position"
        ).show(25, truncate=False)

        # Step 6: Validation
        print("\n===== SIMILARITY VALIDATION =====")

        total_pairs = similarities.count()

        print("Number of compared pairs:", total_pairs)

        assert total_pairs == 20

        rows = recommendations.collect()

        assert len(rows) > 0

        grouped_results = {}
        seen_pairs = set()

        for row in rows:

            profile_id = row["profile_id"]
            similar_id = row["similar_profile_id"]
            score = row["similarity_score"]
            rank = row["rank_position"]

            assert profile_id != similar_id
            assert 0.0 < score <= 1.0
            assert 1 <= rank <= TOP_K

            pair = (profile_id, similar_id)

            assert pair not in seen_pairs

            seen_pairs.add(pair)

            grouped_results.setdefault(
                profile_id, []
            ).append(row)

        # Validate ranking
        for profile_id, results in grouped_results.items():

            assert len(results) <= TOP_K

            results.sort(
                key=lambda row: row["rank_position"]
            )

            for index, row in enumerate(results):

                assert row["rank_position"] == index + 1

                if index > 0:
                    previous_score = results[
                        index - 1
                    ]["similarity_score"]

                    assert previous_score >= row[
                        "similarity_score"
                    ]

        # Validate cosine symmetry
        pair_scores = {
            (row["profile_id"], row["similar_profile_id"]):
                row["similarity_score"]
            for row in similarities.collect()
        }

        for (profile_a, profile_b), score in pair_scores.items():

            assert math.isclose(
                score,
                pair_scores[(profile_b, profile_a)],
                abs_tol=1e-9
            )

        # Expected match for the sample dataset
        best_match = recommendations.filter(
            (F.col("profile_id") == 1) &
            (F.col("rank_position") == 1)
        ).first()

        assert best_match is not None
        assert best_match["similar_profile_id"] == 2

        print("No self-similarity: PASSED")
        print("Score range: PASSED")
        print("No duplicate recommendations: PASSED")
        print("Top-K ranking: PASSED")
        print("Cosine symmetry: PASSED")
        print("Expected similar profile: PASSED")

        print("\nALL SIMILARITY TESTS PASSED!")

    finally:
        spark.stop()
