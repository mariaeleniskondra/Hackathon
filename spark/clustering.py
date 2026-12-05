
"""Business profile clustering using normalized TF-IDF features."""

import math

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType
from pyspark.sql.window import Window


DEFAULT_K_VALUES = (3, 5, 8)
DEFAULT_SEED = 42
MAX_ITER = 30
TOP_TERMS = 5
DOMINANT_CATEGORY_THRESHOLD = 0.5


def has_nonzero_features(vector):
    """Check whether a vector is suitable for clustering."""

    if vector is None:
        return False

    norm = float(vector.norm(2))

    return math.isfinite(norm) and norm > 0.0


has_nonzero_features_udf = F.udf(
    has_nonzero_features,
    BooleanType()
)


def prepare_clustering_profiles(featured_profiles):
    """Remove invalid IDs and invalid feature vectors."""

    return (
        featured_profiles
        .filter(F.col("id").isNotNull())
        .dropDuplicates(["id"])
        .filter(
            has_nonzero_features_udf(F.col("features"))
        )
    )


def build_cluster_labels(predictions):
    """Describe clusters using their dominant business categories."""

    cluster_sizes = (
        predictions
        .groupBy("cluster_id")
        .agg(F.count("*").alias("cluster_size"))
    )

    categories = (
        predictions
        .withColumn(
            "clean_category",
            F.lower(F.trim(F.col("category")))
        )
        .filter(
            F.col("clean_category").isNotNull()
            & (F.col("clean_category") != "")
        )
        .groupBy("cluster_id", "clean_category")
        .agg(F.count("*").alias("category_count"))
    )

    category_window = Window.partitionBy(
        "cluster_id"
    ).orderBy(
        F.col("category_count").desc(),
        F.col("clean_category").asc()
    )

    dominant_categories = (
        categories
        .withColumn(
            "category_rank",
            F.row_number().over(category_window)
        )
        .filter(F.col("category_rank") == 1)
        .select(
            "cluster_id",
            "clean_category",
            "category_count"
        )
    )

    summaries = cluster_sizes.join(
        dominant_categories,
        "cluster_id",
        "left"
    )

    summaries = summaries.withColumn(
        "dominant_category_count",
        F.coalesce(
            F.col("category_count"),
            F.lit(0)
        )
    )

    summaries = summaries.withColumn(
        "dominant_category_share",
        F.col("dominant_category_count")
        / F.col("cluster_size")
    )

    summaries = summaries.withColumn(
        "dominant_category",
        F.initcap(F.col("clean_category"))
    )

    summaries = summaries.withColumn(
        "cluster_label",
        F.when(
            F.col("clean_category").isNull(),
            F.lit("Mixed Business Profiles")
        ).when(
            F.col("dominant_category_share")
            >= DOMINANT_CATEGORY_THRESHOLD,
            F.col("dominant_category")
        ).otherwise(
            F.concat(
                F.lit("Mixed - "),
                F.col("dominant_category")
            )
        )
    )

    return summaries.select(
        "cluster_id",
        "cluster_label",
        "cluster_size",
        "dominant_category",
        "dominant_category_count",
        "dominant_category_share"
    )


def extract_cluster_terms(predictions, top_n=TOP_TERMS):
    """Find the most frequent business terms in each cluster."""

    if (
        not isinstance(top_n, int)
        or isinstance(top_n, bool)
        or top_n < 1
    ):
        raise ValueError("top_n must be a positive integer")

    empty_array = F.array().cast("array<string>")

    term_arrays = []

    for field in ("skills", "services", "products"):

        if field in predictions.columns:
            term_arrays.append(
                F.coalesce(
                    F.col(field),
                    empty_array
                )
            )
        else:
            term_arrays.append(empty_array)

    profile_terms = predictions.select(
        "id",
        "cluster_id",
        F.concat(*term_arrays).alias("all_terms")
    )

    profile_terms = profile_terms.withColumn(
        "normalized_terms",
        F.transform(
            F.col("all_terms"),
            lambda term: F.lower(F.trim(term))
        )
    )

    profile_terms = profile_terms.withColumn(
        "normalized_terms",
        F.array_distinct(
            F.filter(
                F.col("normalized_terms"),
                lambda term: (
                    term.isNotNull() & (term != "")
                )
            )
        )
    )

    term_counts = (
        profile_terms
        .select(
            "id",
            "cluster_id",
            F.explode(
                "normalized_terms"
            ).alias("term")
        )
        .groupBy("cluster_id", "term")
        .agg(
            F.countDistinct("id").alias("profile_count")
        )
    )

    term_window = Window.partitionBy(
        "cluster_id"
    ).orderBy(
        F.col("profile_count").desc(),
        F.col("term").asc()
    )

    ranked_terms = (
        term_counts
        .withColumn(
            "term_rank",
            F.row_number().over(term_window)
        )
        .filter(F.col("term_rank") <= top_n)
    )

    return (
        ranked_terms
        .groupBy("cluster_id")
        .agg(
            F.sort_array(
                F.collect_list(
                    F.struct(
                        "term_rank",
                        "term",
                        "profile_count"
                    )
                )
            ).alias("top_terms")
        )
    )


def build_cluster_summary(predictions):
    """Combine cluster labels, category purity and frequent terms."""

    labels = build_cluster_labels(predictions)

    terms = extract_cluster_terms(predictions)

    empty_terms = F.array().cast(
        "array<struct<"
        "term_rank:int,"
        "term:string,"
        "profile_count:bigint"
        ">>"
    )

    return (
        labels
        .join(terms, "cluster_id", "left")
        .withColumn(
            "top_terms",
            F.coalesce(
                F.col("top_terms"),
                empty_terms
            )
        )
        .orderBy("cluster_id")
    )


def run_clustering(
    featured_profiles,
    k_values=DEFAULT_K_VALUES,
    seed=DEFAULT_SEED
):
    """Evaluate K-Means models and return the best assignments."""

    k_values = list(k_values)

    if not k_values:
        raise ValueError("At least one K value is required")

    if any(
        not isinstance(k, int)
        or isinstance(k, bool)
        or k < 2
        for k in k_values
    ):
        raise ValueError(
            "K values must be integers greater than 1"
        )

    k_values = sorted(set(k_values))

    eligible = prepare_clustering_profiles(
        featured_profiles
    ).cache()

    metrics = []
    best_model = None
    best_k = None
    best_score = float("-inf")

    try:

        eligible_count = eligible.count()

        if eligible_count < 3:
            raise ValueError(
                "At least three eligible profiles are required"
            )

        evaluator = ClusteringEvaluator(
            featuresCol="features",
            predictionCol="cluster_id",
            metricName="silhouette",
            distanceMeasure="squaredEuclidean"
        )

        for k in k_values:

            if k >= eligible_count:
                metrics.append({
                    "k": k,
                    "status": "skipped",
                    "silhouette_score": None,
                    "actual_clusters": None,
                    "training_cost": None,
                    "reason": "Insufficient eligible profiles"
                })
                continue

            estimator = KMeans(
                k=k,
                seed=seed,
                maxIter=MAX_ITER,
                featuresCol="features",
                predictionCol="cluster_id",
                distanceMeasure="euclidean",
                initMode="k-means||"
            )

            model = estimator.fit(eligible)

            training_cost = float(
                model.summary.trainingCost
            )

            predictions = model.transform(
                eligible
            ).cache()

            try:

                actual_clusters = (
                    predictions
                    .select("cluster_id")
                    .distinct()
                    .count()
                )

                if (
                    actual_clusters != k
                    or actual_clusters < 2
                    or actual_clusters >= eligible_count
                ):
                    metrics.append({
                        "k": k,
                        "status": "skipped",
                        "silhouette_score": None,
                        "actual_clusters": actual_clusters,
                        "training_cost": training_cost,
                        "reason": "Invalid cluster distribution"
                    })
                    continue

                silhouette = float(
                    evaluator.evaluate(predictions)
                )

                if (
                    not math.isfinite(silhouette)
                    or not -1.0 <= silhouette <= 1.0
                    or not math.isfinite(training_cost)
                    or training_cost < 0.0
                ):
                    metrics.append({
                        "k": k,
                        "status": "skipped",
                        "silhouette_score": None,
                        "actual_clusters": actual_clusters,
                        "training_cost": (
                            training_cost
                            if math.isfinite(training_cost)
                            else None
                        ),
                        "reason": "Invalid evaluation metrics"
                    })
                    continue

                metrics.append({
                    "k": k,
                    "status": "evaluated",
                    "silhouette_score": silhouette,
                    "actual_clusters": actual_clusters,
                    "training_cost": training_cost,
                    "reason": None
                })

                # Prefer the smaller K when scores are equal.
                if silhouette > best_score:
                    best_score = silhouette
                    best_k = k
                    best_model = model

            finally:
                predictions.unpersist()

        if best_model is None:
            raise ValueError(
                "No valid clustering model could be selected"
            )

        best_predictions = best_model.transform(eligible)

        cluster_summary = build_cluster_summary(
            best_predictions
        )

        assignments = (
            best_predictions
            .join(
                cluster_summary.select(
                    "cluster_id",
                    "cluster_label",
                    "cluster_size"
                ),
                "cluster_id",
                "inner"
            )
            .select(
                F.col("id").alias("profile_id"),
                "cluster_id",
                "cluster_label",
                "cluster_size"
            )
        )

        return {
            "assignments": assignments,
            "cluster_summary": cluster_summary,
            "model": best_model,
            "best_k": best_k,
            "silhouette_score": best_score,
            "eligible_count": eligible_count,
            "metrics": metrics
        }

    finally:
        eligible.unpersist()
