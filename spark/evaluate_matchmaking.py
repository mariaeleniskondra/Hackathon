
import csv
import json
from pathlib import Path
from time import perf_counter

from pyspark.sql import functions as F

from spark_config import create_spark_session
from data_loader import load_export
from matchmaking import compute_partners


ROOT = Path(__file__).resolve().parents[1]
EXPORT_PATH = ROOT / "datasets" / "export" / "profiles.json"
EXPERIMENTS_DIR = ROOT / "experiments"


def main():
    EXPERIMENTS_DIR.mkdir(parents=True, exist_ok=True)

    spark = create_spark_session("MatchmakingEvaluation")
    profiles = None
    results = None

    try:
        profiles, revision = load_export(spark, EXPORT_PATH)
        profiles = profiles.cache()
        profile_count = profiles.count()

        start = perf_counter()

        results = compute_partners(profiles).cache()
        recommendation_count = results.count()

        elapsed = perf_counter() - start

        recommended_profiles = (
            results.select("profile_id").distinct().count()
        )

        score_stats = results.agg(
            F.min("match_score").alias("min_score"),
            F.avg("match_score").alias("mean_score"),
            F.max("match_score").alias("max_score"),
        ).first()

        self_matches = results.filter(
            F.col("profile_id") == F.col("partner_id")
        ).count()

        duplicate_pairs = (
            results.groupBy("profile_id", "partner_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        top_k_violations = (
            results.groupBy("profile_id")
            .count()
            .filter(F.col("count") > 5)
            .count()
        )

        invalid_scores = results.filter(
            F.col("match_score").isNull()
            | F.isnan("match_score")
            | (F.col("match_score") < 0)
            | (F.col("match_score") > 1)
        ).count()

        metrics = {
            "data_revision": revision,
            "input_profiles": profile_count,
            "total_recommendations": recommendation_count,
            "profiles_with_recommendations": recommended_profiles,
            "profiles_without_recommendations": (
                profile_count - recommended_profiles
            ),
            "profile_coverage_pct": round(
                100 * recommended_profiles / profile_count, 2
            ) if profile_count else 0,
            "mean_partners_per_profile": round(
                recommendation_count / profile_count, 4
            ) if profile_count else 0,
            "min_score": score_stats.min_score,
            "mean_score": score_stats.mean_score,
            "max_score": score_stats.max_score,
            "self_matches": self_matches,
            "duplicate_pairs": duplicate_pairs,
            "top_k_violations": top_k_violations,
            "invalid_scores": invalid_scores,
            "compute_time_seconds": round(elapsed, 4),
        }

        print("\n=== MATCHMAKING EVALUATION ===")

        for key, value in metrics.items():
            print(f"{key}: {value}")

        assert self_matches == 0, "Self-matches detected"
        assert duplicate_pairs == 0, "Duplicate pairs detected"
        assert top_k_violations == 0, "Top-5 violations detected"
        assert invalid_scores == 0, "Invalid scores detected"

        results_path = (
            EXPERIMENTS_DIR / "matchmaking_results.csv"
        )

        columns = results.columns

        with results_path.open(
            "w", encoding="utf-8", newline=""
        ) as file:
            writer = csv.DictWriter(file, fieldnames=columns)
            writer.writeheader()

            for row in results.orderBy(
                "profile_id", "rank_position"
            ).toLocalIterator():
                record = row.asDict()

                record["matched_skills"] = json.dumps(
                    record["matched_skills"],
                    ensure_ascii=False,
                )

                writer.writerow(record)

        metrics_path = (
            EXPERIMENTS_DIR / "matchmaking_metrics.csv"
        )

        with metrics_path.open(
            "w", encoding="utf-8", newline=""
        ) as file:
            writer = csv.DictWriter(
                file, fieldnames=list(metrics.keys())
            )
            writer.writeheader()
            writer.writerow(metrics)

        print("\n=== SAMPLE RECOMMENDATIONS ===")
        results.orderBy(
            "profile_id", "rank_position"
        ).show(10, truncate=False)

        print("\n=== VALIDATION PASSED ===")
        print(f"Results saved to: {results_path}")
        print(f"Metrics saved to: {metrics_path}")

    finally:
        if results is not None:
            results.unpersist()

        if profiles is not None:
            profiles.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
