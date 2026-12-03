
import argparse
import time

from pathlib import Path

from pyspark.ml.feature import BucketedRandomProjectionLSH
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType

from spark_config import create_spark_session
from data_loader import load_profiles
from preprocessing import preprocess_profiles
from feature_extraction import extract_features


ROOT_DIR = Path(__file__).resolve().parents[1]

SAMPLE_PATH = (
    ROOT_DIR / ".venv" / "evaluation_data"
    / "sample_profiles.json"
)

MERGED_SAMPLE_PATH = (
    ROOT_DIR / "datasets" / "sample_profiles.json"
)

TOP_K = 5
BUCKET_LENGTH = 0.02
NUM_HASH_TABLES = 6
RANDOM_SEED = 42


# Check if a feature vector is non-zero
def check_nonzero_vector(vector):

    if vector is None:
        return False

    return bool(float(vector.norm(2)) > 0.0)


is_nonzero_vector = F.udf(
    check_nonzero_vector,
    BooleanType()
)


def build_lsh_index(
    featured_profiles,
    bucket_length=BUCKET_LENGTH,
    num_hash_tables=NUM_HASH_TABLES
):
    """Builds an LSH model for normalized feature vectors."""

    if bucket_length <= 0:
        raise ValueError(
            "Bucket length must be greater than zero"
        )

    if num_hash_tables <= 0:
        raise ValueError(
            "Number of hash tables must be positive"
        )

    valid_profiles = featured_profiles.select(
        "id",
        "name",
        "features"
    ).filter(
        is_nonzero_vector(F.col("features"))
    )

    if not valid_profiles.take(1):
        raise ValueError("No valid feature vectors found")

    lsh = BucketedRandomProjectionLSH(
        inputCol="features",
        outputCol="hashes",
        bucketLength=bucket_length,
        numHashTables=num_hash_tables,
        seed=RANDOM_SEED
    )

    model = lsh.fit(valid_profiles)

    hashed_profiles = model.transform(
        valid_profiles
    )

    return model, hashed_profiles


def find_lsh_neighbors(
    model,
    hashed_profiles,
    query_id,
    k=TOP_K
):
    """Returns approximate Top-K similar profiles."""

    if k <= 0:
        raise ValueError("K must be greater than zero")

    query = hashed_profiles.filter(
        F.col("id") == query_id
    ).select(
        "id",
        "features"
    ).first()

    if query is None:
        raise ValueError(
            f"Profile {query_id} has no valid vector"
        )

    query_vector = query["features"]

    # Exclude the query profile itself
    candidates = hashed_profiles.filter(
        F.col("id") != query_id
    )

    # Approximate nearest neighbor search
    neighbors = model.approxNearestNeighbors(
        candidates,
        query_vector,
        max(k, 25),
        distCol="euclidean_distance"
    )

    # Convert Euclidean distance to cosine similarity
    cosine_score = (
        F.lit(1.0)
        - F.pow(F.col("euclidean_distance"), 2)
        / F.lit(2.0)
    )

    neighbors = neighbors.withColumn(
        "similarity_score",
        F.greatest(
            F.lit(0.0),
            F.least(F.lit(1.0), cosine_score)
        )
    )

    # Remove zero and numerical-noise similarities
    neighbors = neighbors.filter(
        F.col("similarity_score") > 1e-12
    )

    results = neighbors.select(
        F.lit(query_id).cast("long").alias("profile_id"),
        F.col("id").alias("similar_profile_id"),
        F.col("name").alias("similar_profile_name"),
        "euclidean_distance",
        "similarity_score"
    ).orderBy(
        F.col("similarity_score").desc(),
        F.col("similar_profile_id").asc()
    ).limit(k)

    return results


def main():

    parser = argparse.ArgumentParser(
        description="SmartHelix LSH Similarity Search"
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
        "--query-id",
        type=int,
        default=1
    )

    parser.add_argument(
        "--k",
        type=int,
        default=TOP_K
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
        "SmartHelixLSH"
    )

    try:

        print("\n===== DATA LOADING =====")

        profiles = load_profiles(
            spark,
            args.input
        )

        print("Input profiles:", profiles.count())

        # Preprocessing
        processed = preprocess_profiles(
            profiles
        )

        # TF-IDF
        featured, feature_model = extract_features(
            processed
        )

        featured = featured.cache()
        featured.count()

        # LSH index creation
        print("\n===== LSH INDEX CREATION =====")

        index_start = time.perf_counter()

        model, hashed_profiles = build_lsh_index(
            featured,
            args.bucket_length,
            args.num_hash_tables
        )

        hashed_profiles = hashed_profiles.cache()

        indexed_count = hashed_profiles.count()

        index_time = (
            time.perf_counter() - index_start
        )

        print("Indexed profiles:", indexed_count)
        print("Bucket length:", args.bucket_length)
        print("Hash tables:", args.num_hash_tables)
        print("Random seed:", RANDOM_SEED)
        print(f"Index build time: {index_time:.3f}s")

        # Approximate search
        print("\n===== LSH NEAREST NEIGHBORS =====")

        query_start = time.perf_counter()

        neighbors = find_lsh_neighbors(
            model,
            hashed_profiles,
            args.query_id,
            args.k
        )

        rows = neighbors.collect()

        query_time = (
            time.perf_counter() - query_start
        )

        for rank, row in enumerate(rows, start=1):

            print(
                f"Rank: {rank} | "
                f"ID: {row['similar_profile_id']} | "
                f"{row['similar_profile_name']} | "
                f"Similarity: "
                f"{row['similarity_score']:.4f}"
            )

        # Validation
        assert len(rows) <= args.k

        assert all(
            row["similar_profile_id"] != args.query_id
            for row in rows
        )

        assert all(
            0.0 < row["similarity_score"] <= 1.0
            for row in rows
        )

        assert len({
            row["similar_profile_id"]
            for row in rows
        }) == len(rows)

        for previous, current in zip(rows, rows[1:]):

            assert (
                previous["similarity_score"]
                >= current["similarity_score"]
            )

        print("\n===== FINAL LSH SUMMARY =====")

        print("Indexed profiles:", indexed_count)
        print("Query profile ID:", args.query_id)
        print("Requested neighbors:", args.k)
        print("Returned neighbors:", len(rows))
        print(f"Index build time: {index_time:.3f}s")
        print(f"Query response time: {query_time:.3f}s")

        print("\nALL LSH VALIDATION CHECKS PASSED!")

        hashed_profiles.unpersist()
        featured.unpersist()

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
