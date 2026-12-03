
import argparse
import json
import time

from pathlib import Path
from datetime import datetime, timezone

from spark_config import create_spark_session
from data_loader import load_export
from preprocessing import preprocess_profiles
from feature_extraction import extract_features
from similarity import find_similar_profiles


ROOT_DIR = Path(__file__).resolve().parents[1]

DEFAULT_INPUT = (
    ROOT_DIR / "tests" / "fixtures" / "export_sample.json"
)

DEFAULT_OUTPUT = (
    ROOT_DIR / ".venv" / "ml_results" / "similarity_results.json"
)

TOP_K = 5


def run_similarity_pipeline(profiles, k=TOP_K):
    """Runs preprocessing, TF-IDF and similarity."""

    if k <= 0:
        raise ValueError("K must be greater than zero")

    # Preprocessing
    processed = preprocess_profiles(profiles)

    # TF-IDF feature extraction
    featured, model = extract_features(processed)

    # Cosine Similarity and Top-K recommendations
    recommendations = find_similar_profiles(
        featured,
        k
    )

    return recommendations


def save_local_results(
    recommendations,
    output_path,
    data_revision,
    profile_count,
    k
):
    """Saves similarity results locally for testing."""

    output_path = Path(output_path).resolve()

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    rows = recommendations.orderBy(
        "profile_id",
        "rank_position"
    ).collect()

    results = [
        row.asDict(recursive=True)
        for row in rows
    ]

    output_data = {
        "metadata": {
            "format_version": 1,
            "data_revision": data_revision,
            "computed_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "profile_count": profile_count,
            "recommendation_count": len(results),
            "top_k": k,
            "algorithm": "TF-IDF + Cosine Similarity"
        },
        "similar_profiles": results
    }

    temporary_path = output_path.with_suffix(
        ".json.tmp"
    )

    with open(
        temporary_path,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            output_data,
            file,
            indent=4,
            ensure_ascii=False
        )

    temporary_path.replace(output_path)

    return len(results)


def main():

    parser = argparse.ArgumentParser(
        description="SmartHelix Similarity Pipeline"
    )

    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_INPUT
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT
    )

    parser.add_argument(
        "--k",
        type=int,
        default=TOP_K
    )

    args = parser.parse_args()

    if args.k <= 0:
        parser.error("--k must be greater than zero")

    if args.input.resolve() == args.output.resolve():
        parser.error("Input and output must be different files")

    spark = create_spark_session(
        "SmartHelixSimilarityPipeline"
    )

    start_time = time.perf_counter()

    try:

        print("\n===== SMARTHELIX SIMILARITY PIPELINE =====")

        # Load versioned export
        profiles, data_revision = load_export(
            spark,
            args.input
        )

        profiles = profiles.cache()

        profile_count = profiles.count()

        if profile_count == 0:
            raise ValueError("The export contains no profiles")

        print("\n===== INPUT DATA =====")

        print("Input file:", args.input)
        print("Data revision:", data_revision)
        print("Number of profiles:", profile_count)

        # Run ML pipeline
        print("\n===== RUNNING ML PIPELINE =====")

        recommendations = run_similarity_pipeline(
            profiles,
            args.k
        ).cache()

        recommendation_count = recommendations.count()

        print("Recommendations:", recommendation_count)

        # Display results
        print("\n===== SIMILAR PROFILES =====")

        recommendations.orderBy(
            "profile_id",
            "rank_position"
        ).show(25, truncate=False)

        # Save results locally
        print("\n===== SAVING RESULTS =====")

        saved_count = save_local_results(
            recommendations,
            args.output,
            data_revision,
            profile_count,
            args.k
        )

        assert saved_count == recommendation_count

        elapsed = time.perf_counter() - start_time

        # Final summary
        print("\n===== FINAL PIPELINE SUMMARY =====")

        print("Data revision:", data_revision)
        print("Input profiles:", profile_count)
        print("Top-K:", args.k)
        print("Saved recommendations:", saved_count)
        print("Output file:", args.output)

        print(
            f"Total execution time: "
            f"{elapsed:.3f} seconds"
        )

        print("\nSIMILARITY PIPELINE COMPLETED SUCCESSFULLY!")

        recommendations.unpersist()
        profiles.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
