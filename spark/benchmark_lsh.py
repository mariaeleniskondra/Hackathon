
import argparse
import time

from pathlib import Path
from statistics import mean, median

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from spark_config import create_spark_session
from data_loader import load_profiles
from preprocessing import preprocess_profiles
from feature_extraction import extract_features
from similarity import cosine_similarity

from lsh import (
    build_lsh_index,
    find_lsh_neighbors,
    BUCKET_LENGTH,
    NUM_HASH_TABLES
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

QUERY_IDS = [1, 10, 18, 26, 34]


def find_exact_neighbors(profiles, query_id, k=TOP_K):
    """Performs exact similarity search for one profile."""

    query = profiles.filter(
        F.col("id") == query_id
    ).select("features").first()

    if query is None:
        raise ValueError(f"Unknown query ID: {query_id}")

    query_vector = query["features"]

    def calculate_score(vector):
        return cosine_similarity(query_vector, vector)

    score_udf = F.udf(
        calculate_score,
        DoubleType()
    )

    results = (
        profiles
        .filter(F.col("id") != query_id)
        .withColumn(
            "similarity_score",
            score_udf(F.col("features"))
        )
        .filter(
            F.col("similarity_score") > 1e-12
        )
        .select(
            F.col("id").alias("similar_profile_id"),
            "similarity_score"
        )
        .orderBy(
            F.col("similarity_score").desc(),
            F.col("similar_profile_id").asc()
        )
        .limit(k)
    )

    return results


def calculate_recall(exact_rows, approximate_rows):
    """Calculates recall against exact positive neighbors."""

    exact_ids = {
        row["similar_profile_id"]
        for row in exact_rows
    }

    approximate_ids = {
        row["similar_profile_id"]
        for row in approximate_rows
    }

    if not exact_ids:
        return None

    common_ids = exact_ids & approximate_ids

    return len(common_ids) / len(exact_ids)


def timed_search(search_function):

    start = time.perf_counter()

    rows = search_function().collect()

    elapsed = time.perf_counter() - start

    return rows, elapsed


def run_benchmark(
    spark,
    file_path,
    query_ids,
    k,
    bucket_length,
    num_hash_tables
):

    # Load and preprocess profiles
    profiles = load_profiles(spark, file_path)

    processed = preprocess_profiles(profiles)

    featured, feature_model = extract_features(
        processed
    )

    featured = featured.cache()

    profile_count = featured.count()

    print("\n===== DATASET INFORMATION =====")

    print("Total profiles:", profile_count)
    print("Top-K:", k)
    print("Query IDs:", query_ids)

    # Build LSH model
    index_start = time.perf_counter()

    model, indexed_profiles = build_lsh_index(
        featured,
        bucket_length,
        num_hash_tables
    )

    indexed_profiles = indexed_profiles.cache()

    indexed_count = indexed_profiles.count()

    index_time = time.perf_counter() - index_start

    print("\n===== LSH INDEX =====")

    print("Indexed profiles:", indexed_count)
    print("Bucket length:", bucket_length)
    print("Hash tables:", num_hash_tables)
    print(f"Index build time: {index_time:.3f}s")

    results = []

    # Warm up both search methods
    warmup_id = query_ids[0]

    print("\nWarming up search methods...")

    find_exact_neighbors(
        indexed_profiles,
        warmup_id,
        k
    ).collect()

    find_lsh_neighbors(
        model,
        indexed_profiles,
        warmup_id,
        k
    ).collect()

    # Compare exact and approximate search
    for index, query_id in enumerate(query_ids):

        print("\n" + "=" * 60)
        print("QUERY PROFILE ID:", query_id)
        print("=" * 60)

        def exact_search():
            return find_exact_neighbors(
                indexed_profiles,
                query_id,
                k
            )

        def approximate_search():
            return find_lsh_neighbors(
                model,
                indexed_profiles,
                query_id,
                k
            )

        # Alternate execution order
        if index % 2 == 0:

            exact_rows, exact_time = timed_search(
                exact_search
            )

            lsh_rows, lsh_time = timed_search(
                approximate_search
            )

        else:

            lsh_rows, lsh_time = timed_search(
                approximate_search
            )

            exact_rows, exact_time = timed_search(
                exact_search
            )

        exact_ids = [
            row["similar_profile_id"]
            for row in exact_rows
        ]

        lsh_ids = [
            row["similar_profile_id"]
            for row in lsh_rows
        ]

        recall = calculate_recall(
            exact_rows,
            lsh_rows
        )

        speedup = (
            exact_time / lsh_time
            if lsh_time > 0 else None
        )

        # Validation
        assert query_id not in exact_ids
        assert query_id not in lsh_ids

        assert len(exact_ids) <= k
        assert len(lsh_ids) <= k

        assert len(set(exact_ids)) == len(exact_ids)
        assert len(set(lsh_ids)) == len(lsh_ids)

        if recall is not None:
            assert 0.0 <= recall <= 1.0

        print("Exact Top-K IDs:", exact_ids)
        print("LSH Top-K IDs:", lsh_ids)

        print(
            "Common neighbors:",
            len(set(exact_ids) & set(lsh_ids))
        )

        if recall is not None:
            print(f"Recall@{k}: {recall * 100:.2f}%")
        else:
            print(f"Recall@{k}: N/A")

        print(f"Exact search time: {exact_time:.3f}s")
        print(f"LSH search time: {lsh_time:.3f}s")

        if speedup is not None:
            print(f"Speedup: {speedup:.3f}x")

        results.append({
            "query_id": query_id,
            "recall": recall,
            "exact_time": exact_time,
            "lsh_time": lsh_time
        })

    # Overall benchmark statistics
    recall_values = [
        result["recall"]
        for result in results
        if result["recall"] is not None
    ]

    exact_times = [
        result["exact_time"]
        for result in results
    ]

    lsh_times = [
        result["lsh_time"]
        for result in results
    ]

    average_exact_time = mean(exact_times)
    average_lsh_time = mean(lsh_times)

    overall_speedup = (
        average_exact_time / average_lsh_time
    )

    print("\n" + "=" * 60)
    print("FINAL LSH BENCHMARK SUMMARY")
    print("=" * 60)

    print("Total profiles:", profile_count)
    print("Indexed profiles:", indexed_count)
    print("Number of queries:", len(results))
    print("Queries with defined recall:", len(recall_values))
    print("Top-K:", k)

    if recall_values:

        print(
            f"Average Recall@{k}: "
            f"{mean(recall_values) * 100:.2f}%"
        )

        print(
            f"Minimum Recall@{k}: "
            f"{min(recall_values) * 100:.2f}%"
        )

        print(
            f"Maximum Recall@{k}: "
            f"{max(recall_values) * 100:.2f}%"
        )

    print(
        f"Average exact time: "
        f"{average_exact_time:.3f}s"
    )

    print(
        f"Average LSH time: "
        f"{average_lsh_time:.3f}s"
    )

    print(
        f"Median exact time: "
        f"{median(exact_times):.3f}s"
    )

    print(
        f"Median LSH time: "
        f"{median(lsh_times):.3f}s"
    )

    print(f"Average speedup: {overall_speedup:.3f}x")

    print(f"Index build time: {index_time:.3f}s")

    print("\nLSH BENCHMARK COMPLETED SUCCESSFULLY!")

    indexed_profiles.unpersist()
    featured.unpersist()


def main():

    parser = argparse.ArgumentParser(
        description="SmartHelix Exact vs LSH Benchmark"
    )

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

    parser.add_argument(
        "--query-ids",
        type=int,
        nargs="+",
        default=QUERY_IDS
    )

    parser.add_argument(
        "--bucket-length",
        type=float,
        default=BUCKET_LENGTH
    )

    parser.add_argument(
        "--num-hash-tables",
        type=int,
        default=NUM_HASH_TABLES
    )

    args = parser.parse_args()

    if args.k <= 0:
        parser.error("--k must be positive")

    if args.bucket_length <= 0:
        parser.error("--bucket-length must be positive")

    if args.num_hash_tables <= 0:
        parser.error("--num-hash-tables must be positive")

    spark = create_spark_session(
        "SmartHelixLSHBenchmark"
    )

    try:

        run_benchmark(
            spark,
            args.input,
            args.query_ids,
            args.k,
            args.bucket_length,
            args.num_hash_tables
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
