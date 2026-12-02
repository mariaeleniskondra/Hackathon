
import argparse
import random
import time

import numpy as np

from statistics import mean, median
from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.sql import functions as F

from spark_config import create_spark_session

from lsh import (
    build_lsh_index,
    find_lsh_neighbors
)

from benchmark_lsh import (
    find_exact_neighbors,
    calculate_recall,
    timed_search
)


VECTOR_DIMENSIONS = 128
NUM_CLUSTERS = 20
RANDOM_SEED = 42

TOP_K = 5
NUM_QUERIES = 5

BUCKET_LENGTH = 0.02
NUM_HASH_TABLES = 12


def generate_vectors(spark, count):
    """Generates reproducible normalized synthetic vectors."""

    rng = np.random.default_rng(RANDOM_SEED)

    # Generate cluster centers
    centers = rng.random(
        (NUM_CLUSTERS, VECTOR_DIMENSIONS)
    )

    centers = centers ** 4

    def create_vector(profile_id):

        cluster_id = profile_id % NUM_CLUSTERS

        local_rng = np.random.default_rng(
            RANDOM_SEED + profile_id
        )

        noise = local_rng.random(
            VECTOR_DIMENSIONS
        ) * 0.30

        vector = centers[cluster_id] + noise

        norm = np.linalg.norm(vector)

        vector = vector / norm

        return Vectors.dense(vector.tolist())

    vector_udf = F.udf(
        create_vector,
        VectorUDT()
    )

    profiles = (
        spark.range(
            1,
            count + 1,
            numPartitions=8
        )
        .withColumn(
            "name",
            F.concat(
                F.lit("Synthetic Profile "),
                F.col("id").cast("string")
            )
        )
        .withColumn(
            "features",
            vector_udf(F.col("id"))
        )
    )

    return profiles


def run_scaling_benchmark(spark, count):

    print("\n===== DATASET GENERATION =====")

    generation_start = time.perf_counter()

    profiles = generate_vectors(
        spark,
        count
    ).cache()

    actual_count = profiles.count()

    generation_time = (
        time.perf_counter() - generation_start
    )

    assert actual_count == count

    print("Generated vectors:", actual_count)
    print("Vector dimensions:", VECTOR_DIMENSIONS)
    print("Synthetic clusters:", NUM_CLUSTERS)
    print("Random seed:", RANDOM_SEED)

    print(
        f"Generation time: {generation_time:.3f}s"
    )

    # Validate sample vectors
    sample = profiles.select(
        "features"
    ).take(10)

    for row in sample:

        vector = row["features"]

        assert vector.size == VECTOR_DIMENSIONS

        assert np.isclose(
            float(vector.norm(2)),
            1.0,
            atol=1e-6
        )

    print("Vector validation: PASSED")

    # Build LSH model
    print("\n===== LSH INDEX CREATION =====")

    index_start = time.perf_counter()

    model, indexed_profiles = build_lsh_index(
        profiles,
        BUCKET_LENGTH,
        NUM_HASH_TABLES
    )

    indexed_profiles = indexed_profiles.cache()

    indexed_count = indexed_profiles.count()

    index_time = (
        time.perf_counter() - index_start
    )

    assert indexed_count == count

    print("Indexed vectors:", indexed_count)
    print("Bucket length:", BUCKET_LENGTH)
    print("Hash tables:", NUM_HASH_TABLES)
    print(f"Index build time: {index_time:.3f}s")

    # Select reproducible random queries
    query_ids = random.Random(
        RANDOM_SEED
    ).sample(
        range(1, count + 1),
        NUM_QUERIES
    )

    print("\nQuery IDs:", query_ids)

    # Warm up both methods
    print("\n===== WARMUP =====")

    warmup_id = query_ids[0]

    find_exact_neighbors(
        indexed_profiles,
        warmup_id,
        TOP_K
    ).collect()

    find_lsh_neighbors(
        model,
        indexed_profiles,
        warmup_id,
        TOP_K
    ).collect()

    # Benchmark results
    recalls = []
    exact_times = []
    lsh_times = []

    for index, query_id in enumerate(query_ids):

        print("\n" + "=" * 60)
        print("QUERY ID:", query_id)
        print("=" * 60)

        def exact_search():

            return find_exact_neighbors(
                indexed_profiles,
                query_id,
                TOP_K
            )

        def approximate_search():

            return find_lsh_neighbors(
                model,
                indexed_profiles,
                query_id,
                TOP_K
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

        # Validate results
        assert query_id not in exact_ids
        assert query_id not in lsh_ids

        assert len(exact_ids) == TOP_K
        assert len(lsh_ids) <= TOP_K

        assert len(set(exact_ids)) == len(exact_ids)
        assert len(set(lsh_ids)) == len(lsh_ids)

        assert recall is not None
        assert 0.0 <= recall <= 1.0

        recalls.append(recall)

        exact_times.append(exact_time)
        lsh_times.append(lsh_time)

        print("Exact Top-K:", exact_ids)
        print("LSH Top-K:", lsh_ids)

        print(f"Recall@{TOP_K}: {recall * 100:.2f}%")

        print(f"Exact time: {exact_time:.3f}s")
        print(f"LSH time: {lsh_time:.3f}s")

        print(
            f"Speedup: {exact_time / lsh_time:.3f}x"
        )

    # Final statistics
    average_exact = mean(exact_times)
    average_lsh = mean(lsh_times)

    speedup = average_exact / average_lsh

    print("\n" + "=" * 60)
    print("FINAL SCALING BENCHMARK SUMMARY")
    print("=" * 60)

    print("Total vectors:", count)
    print("Indexed vectors:", indexed_count)
    print("Dimensions:", VECTOR_DIMENSIONS)
    print("Number of queries:", NUM_QUERIES)
    print("Top-K:", TOP_K)

    print("Bucket length:", BUCKET_LENGTH)
    print("Hash tables:", NUM_HASH_TABLES)

    print(
        f"Average Recall@{TOP_K}: "
        f"{mean(recalls) * 100:.2f}%"
    )

    print(
        f"Minimum Recall@{TOP_K}: "
        f"{min(recalls) * 100:.2f}%"
    )

    print(
        f"Maximum Recall@{TOP_K}: "
        f"{max(recalls) * 100:.2f}%"
    )

    print(f"Average exact time: {average_exact:.3f}s")
    print(f"Average LSH time: {average_lsh:.3f}s")

    print(f"Median exact time: {median(exact_times):.3f}s")
    print(f"Median LSH time: {median(lsh_times):.3f}s")

    print(f"Average speedup: {speedup:.3f}x")
    print(f"Dataset generation time: {generation_time:.3f}s")
    print(f"Index build time: {index_time:.3f}s")

    print("\nSCALING BENCHMARK COMPLETED SUCCESSFULLY!")

    indexed_profiles.unpersist()
    profiles.unpersist()


def main():

    parser = argparse.ArgumentParser(
        description="SmartHelix LSH Scaling Benchmark"
    )

    parser.add_argument(
        "--count",
        type=int,
        default=1000
    )

    args = parser.parse_args()

    if args.count <= TOP_K:
        parser.error("--count must be greater than Top-K")

    spark = create_spark_session(
        "SmartHelixLSHScaling"
    )

    try:

        run_scaling_benchmark(
            spark,
            args.count
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
