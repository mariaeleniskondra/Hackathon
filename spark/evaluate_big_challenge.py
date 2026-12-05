"""Reproducible Exact vs LSH benchmark for Smart Helix."""

import argparse
import csv
import json
import platform
import random
import sys
from pathlib import Path
from statistics import mean, median
from time import perf_counter

import numpy as np

from spark_config import create_spark_session
from data_loader import load_export
from preprocessing import preprocess_profiles
from feature_extraction import extract_features

from benchmark_lsh import (
    find_exact_neighbors,
    calculate_recall,
    timed_search,
)

from lsh import (
    build_lsh_index,
    find_lsh_neighbors,
    BUCKET_LENGTH,
    NUM_HASH_TABLES,
    RANDOM_SEED,
)


ROOT_DIR = Path(__file__).resolve().parents[1]


def write_csv(path, rows):
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def validate_neighbors(rows, query_id, k):
    ids = [row["similar_profile_id"] for row in rows]

    assert query_id not in ids
    assert len(ids) <= k
    assert len(ids) == len(set(ids))

    assert all(
        0 < row["similarity_score"] <= 1
        for row in rows
    )

    return ids


def run_benchmark(spark, args):
    featured = None
    indexed = None

    try:
        profiles, revision = load_export(spark, args.input)

        input_count = profiles.count()

        feature_start = perf_counter()

        processed = preprocess_profiles(profiles)
        featured, _ = extract_features(processed)

        featured = featured.cache()
        featured_count = featured.count()

        feature_time = perf_counter() - feature_start

        index_start = perf_counter()

        model, indexed = build_lsh_index(
            featured,
            args.bucket_length,
            args.num_hash_tables,
        )

        indexed = indexed.cache()
        indexed_count = indexed.count()

        index_time = perf_counter() - index_start

        valid_ids = sorted(
            row["id"]
            for row in indexed.select("id").collect()
        )

        if len(valid_ids) < args.queries:
            raise ValueError("Not enough valid query profiles")

        if len(valid_ids) <= args.k:
            raise ValueError("Not enough candidate profiles")

        query_ids = random.Random(args.seed).sample(
            valid_ids,
            args.queries,
        )

        print("Data revision:", revision)
        print("Input profiles:", input_count)
        print("Featured profiles:", featured_count)
        print("Indexed profiles:", indexed_count)
        print("Query IDs:", query_ids)
        print("Top-K:", args.k)
        print("Repetitions:", args.repeats)

        warmup_id = query_ids[0]

        print("Warming up both search methods...")

        find_exact_neighbors(
            indexed, warmup_id, args.k
        ).collect()

        find_lsh_neighbors(
            model, indexed, warmup_id, args.k
        ).collect()

        results = []

        for repetition in range(1, args.repeats + 1):
            for position, query_id in enumerate(query_ids):

                def exact_search():
                    return find_exact_neighbors(
                        indexed, query_id, args.k
                    )

                def lsh_search():
                    return find_lsh_neighbors(
                        model, indexed, query_id, args.k
                    )

                if (position + repetition) % 2 == 0:
                    order = "exact_first"
                    exact_rows, exact_time = timed_search(
                        exact_search
                    )
                    lsh_rows, lsh_time = timed_search(
                        lsh_search
                    )
                else:
                    order = "lsh_first"
                    lsh_rows, lsh_time = timed_search(
                        lsh_search
                    )
                    exact_rows, exact_time = timed_search(
                        exact_search
                    )

                exact_ids = validate_neighbors(
                    exact_rows, query_id, args.k
                )

                lsh_ids = validate_neighbors(
                    lsh_rows, query_id, args.k
                )

                recall = calculate_recall(
                    exact_rows, lsh_rows
                )

                if recall is not None:
                    assert 0 <= recall <= 1

                common_count = len(
                    set(exact_ids) & set(lsh_ids)
                )

                results.append({
                    "data_revision": revision,
                    "query_id": query_id,
                    "repetition": repetition,
                    "k": args.k,
                    "execution_order": order,
                    "exact_count": len(exact_ids),
                    "lsh_count": len(lsh_ids),
                    "common_count": common_count,
                    "recall_at_k": recall,
                    "exact_latency_ms": exact_time * 1000,
                    "lsh_latency_ms": lsh_time * 1000,
                    "exact_ids": json.dumps(exact_ids),
                    "lsh_ids": json.dumps(lsh_ids),
                })

                print(
                    f"Repeat {repetition}/{args.repeats} | "
                    f"Query {position + 1}/{args.queries} | "
                    f"ID={query_id} | "
                    f"Recall={recall} | "
                    f"Exact={exact_time:.3f}s | "
                    f"LSH={lsh_time:.3f}s",
                    flush=True,
                )

        exact_times = [
            row["exact_latency_ms"] for row in results
        ]

        lsh_times = [
            row["lsh_latency_ms"] for row in results
        ]

        recalls = [
            row["recall_at_k"]
            for row in results
            if row["recall_at_k"] is not None
        ]

        summary = {
            "data_revision": revision,
            "input_profiles": input_count,
            "featured_profiles": featured_count,
            "indexed_profiles": indexed_count,
            "k": args.k,
            "query_count": args.queries,
            "repetitions": args.repeats,
            "measurement_count": len(results),
            "defined_recall_count": len(recalls),
            "undefined_recall_count": len(results) - len(recalls),
            "query_seed": args.seed,
            "lsh_seed": RANDOM_SEED,
            "bucket_length": args.bucket_length,
            "num_hash_tables": args.num_hash_tables,
            "mean_recall": mean(recalls) if recalls else None,
            "min_recall": min(recalls) if recalls else None,
            "max_recall": max(recalls) if recalls else None,
            "exact_mean_ms": mean(exact_times),
            "exact_median_ms": median(exact_times),
            "exact_p95_ms": float(np.percentile(exact_times, 95)),
            "lsh_mean_ms": mean(lsh_times),
            "lsh_median_ms": median(lsh_times),
            "lsh_p95_ms": float(np.percentile(lsh_times, 95)),
            "speedup": mean(exact_times) / mean(lsh_times),
            "feature_time_seconds": feature_time,
            "index_time_seconds": index_time,
            "spark_version": spark.version,
            "spark_master": spark.sparkContext.master,
            "python_version": platform.python_version(),
            "platform": platform.platform(),
        }

        args.output_dir.mkdir(parents=True, exist_ok=True)

        write_csv(
            args.output_dir / "bc_exact_results.csv",
            results,
        )

        write_csv(
            args.output_dir / "bc_comparison.csv",
            [summary],
        )

        print("\n===== BIG CHALLENGE SUMMARY =====")
        print(json.dumps(summary, indent=2))
        print("\nBENCHMARK COMPLETED SUCCESSFULLY")

    finally:
        if indexed is not None:
            indexed.unpersist()

        if featured is not None:
            featured.unpersist()


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--input",
        type=Path,
        default=ROOT_DIR / "datasets/export/profiles_local.json",
    )

    parser.add_argument(
        "--output-dir",
        type=Path,
        default=ROOT_DIR / "experiments/big_challenge",
    )

    parser.add_argument("--k", type=int, default=10)
    parser.add_argument("--queries", type=int, default=30)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--seed", type=int, default=42)

    parser.add_argument(
        "--bucket-length",
        type=float,
        default=BUCKET_LENGTH,
    )

    parser.add_argument(
        "--num-hash-tables",
        type=int,
        default=NUM_HASH_TABLES,
    )

    args = parser.parse_args()

    if min(args.k, args.queries, args.repeats) <= 0:
        parser.error("K, queries and repeats must be positive")

    if args.bucket_length <= 0 or args.num_hash_tables <= 0:
        parser.error("LSH parameters must be positive")

    spark = create_spark_session(
        "SmartHelixBigChallenge"
    )

    try:
        run_benchmark(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
