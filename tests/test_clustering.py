
"""Automated tests for business profile clustering."""

import math
import os
import sys
from pathlib import Path

import pytest

from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    IntegerType,
    StringType,
    ArrayType
)


ROOT = Path(__file__).resolve().parents[1]
SPARK_DIR = ROOT / "spark"

if str(SPARK_DIR) not in sys.path:
    sys.path.insert(0, str(SPARK_DIR))

# Make project modules available to Spark Python workers.
python_paths = os.environ.get(
    "PYTHONPATH", ""
).split(os.pathsep)

if str(SPARK_DIR) not in python_paths:
    python_paths.insert(0, str(SPARK_DIR))

os.environ["PYTHONPATH"] = os.pathsep.join(
    path for path in python_paths if path
)

from clustering import (
    has_nonzero_features,
    prepare_clustering_profiles,
    build_cluster_labels,
    extract_cluster_terms,
    build_cluster_summary,
    run_clustering
)


@pytest.fixture(scope="module")
def spark():

    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("SmartHelixClusteringTests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


FEATURE_SCHEMA = StructType([
    StructField("id", LongType(), True),
    StructField("category", StringType(), True),
    StructField("features", VectorUDT(), True)
])


PREDICTION_SCHEMA = StructType([
    StructField("id", LongType(), False),
    StructField("cluster_id", IntegerType(), False),
    StructField("category", StringType(), True),
    StructField("skills", ArrayType(StringType()), True),
    StructField("services", ArrayType(StringType()), True),
    StructField("products", ArrayType(StringType()), True)
])


@pytest.fixture(scope="module")
def predictions(spark):

    rows = [
        (
            1, 0, "Technology",
            ["Python", "SQL", "python"],
            ["Python"],
            []
        ),
        (
            2, 0, " technology ",
            ["SQL", "Java"],
            [],
            ["Python"]
        ),
        (
            3, 0, "TECHNOLOGY",
            ["Java"],
            ["Cloud Computing"],
            []
        ),
        (
            4, 1, "Design",
            ["Figma", "Photoshop"],
            ["Graphic Design"],
            []
        ),
        (
            5, 1, "Design",
            ["Figma"],
            [],
            []
        ),
        (
            6, 1, "Marketing",
            ["Branding"],
            [],
            []
        ),
        (
            7, 2, None,
            None,
            None,
            None
        ),
        (
            8, 2, "   ",
            [],
            [],
            []
        ),
        (
            9, 3, "Technology",
            ["Python"],
            [],
            []
        ),
        (
            10, 3, "Design",
            ["Figma"],
            [],
            []
        ),
        (
            11, 3, "Marketing",
            ["Branding"],
            [],
            []
        )
    ]

    return spark.createDataFrame(
        rows,
        schema=PREDICTION_SCHEMA
    )


@pytest.fixture(scope="module")
def separated_profiles(spark):

    rows = [
        (
            1, "Technology",
            Vectors.dense([1.0, 0.0])
        ),
        (
            2, "Technology",
            Vectors.dense([0.999, 0.04])
        ),
        (
            3, "Technology",
            Vectors.dense([0.998, 0.06])
        ),
        (
            4, "Design",
            Vectors.dense([0.0, 1.0])
        ),
        (
            5, "Design",
            Vectors.dense([0.04, 0.999])
        ),
        (
            6, "Design",
            Vectors.dense([0.06, 0.998])
        )
    ]

    return spark.createDataFrame(
        rows,
        schema=FEATURE_SCHEMA
    )


@pytest.fixture(scope="module")
def clustering_result(separated_profiles):

    result = run_clustering(
        separated_profiles,
        k_values=(2, 3, 8),
        seed=42
    )

    result["assignments"] = (
        result["assignments"].cache()
    )

    result["cluster_summary"] = (
        result["cluster_summary"].cache()
    )

    result["assignments"].count()
    result["cluster_summary"].count()

    yield result

    result["assignments"].unpersist()
    result["cluster_summary"].unpersist()


# -----------------------------------------
# Feature validation
# -----------------------------------------


@pytest.mark.parametrize(
    "vector, expected",
    [
        (None, False),
        (Vectors.dense([0.0, 0.0]), False),
        (Vectors.dense([1.0, 0.0]), True),
        (Vectors.sparse(3, {1: 2.0}), True),
        (Vectors.sparse(3, {}), False),
        (Vectors.dense([float("nan"), 1.0]), False),
        (Vectors.dense([float("inf"), 1.0]), False),
        (Vectors.dense([-1.0, 0.0]), True)
    ]
)
def test_feature_vector_validation(vector, expected):

    assert has_nonzero_features(vector) == expected


def test_prepare_clustering_profiles(spark):

    rows = [
        (1, "Technology", Vectors.dense([1.0, 0.0])),
        (1, "Technology", Vectors.dense([1.0, 0.0])),
        (2, "Design", Vectors.dense([0.0, 0.0])),
        (3, "Design", None),
        (4, "Marketing", Vectors.dense([0.0, 1.0])),
        (None, "Technology", Vectors.dense([1.0, 0.0])),
        (5, "Technology", Vectors.dense([float("nan"), 1.0])),
        (6, "Technology", Vectors.dense([float("inf"), 1.0]))
    ]

    profiles = spark.createDataFrame(
        rows,
        schema=FEATURE_SCHEMA
    )

    result = prepare_clustering_profiles(profiles)

    ids = {
        row["id"]
        for row in result.collect()
    }

    assert ids == {1, 4}
    assert result.count() == 2


# -----------------------------------------
# Cluster labels and category purity
# -----------------------------------------


def test_category_normalization(predictions):

    rows = {
        row["cluster_id"]: row
        for row in build_cluster_labels(
            predictions
        ).collect()
    }

    cluster = rows[0]

    assert cluster["cluster_label"] == "Technology"
    assert cluster["cluster_size"] == 3
    assert cluster["dominant_category_count"] == 3
    assert cluster["dominant_category_share"] == 1.0


def test_dominant_category_label(predictions):

    rows = {
        row["cluster_id"]: row
        for row in build_cluster_labels(
            predictions
        ).collect()
    }

    cluster = rows[1]

    assert cluster["cluster_label"] == "Design"
    assert cluster["cluster_size"] == 3
    assert cluster["dominant_category_count"] == 2

    assert cluster[
        "dominant_category_share"
    ] == pytest.approx(2 / 3)


def test_missing_categories(predictions):

    rows = {
        row["cluster_id"]: row
        for row in build_cluster_labels(
            predictions
        ).collect()
    }

    cluster = rows[2]

    assert (
        cluster["cluster_label"]
        == "Mixed Business Profiles"
    )

    assert cluster["dominant_category"] is None
    assert cluster["dominant_category_count"] == 0
    assert cluster["dominant_category_share"] == 0.0


def test_category_tie_breaking(predictions):

    rows = {
        row["cluster_id"]: row
        for row in build_cluster_labels(
            predictions
        ).collect()
    }

    cluster = rows[3]

    assert cluster["dominant_category"] == "Design"

    assert (
        cluster["cluster_label"]
        == "Mixed - Design"
    )

    assert cluster[
        "dominant_category_share"
    ] == pytest.approx(1 / 3)


def test_exact_dominant_category_threshold(spark):

    rows = [
        (1, 0, "Design", [], [], []),
        (2, 0, "Technology", [], [], [])
    ]

    data = spark.createDataFrame(
        rows,
        schema=PREDICTION_SCHEMA
    )

    result = build_cluster_labels(data).first()

    assert result["dominant_category_share"] == 0.5
    assert result["cluster_label"] == "Design"


def test_business_services_label(spark):

    rows = [
        (1, 0, "Business Services", [], [], []),
        (2, 0, "Business Services", [], [], [])
    ]

    data = spark.createDataFrame(
        rows,
        schema=PREDICTION_SCHEMA
    )

    result = build_cluster_labels(data).first()

    assert result["cluster_label"] == "Business Services"


# -----------------------------------------
# Frequent business terms
# -----------------------------------------


def test_term_deduplication(predictions):

    rows = {
        row["cluster_id"]: row
        for row in extract_cluster_terms(
            predictions
        ).collect()
    }

    terms = {
        term["term"]: term["profile_count"]
        for term in rows[0]["top_terms"]
    }

    assert terms["python"] == 2
    assert terms["sql"] == 2
    assert terms["java"] == 2
    assert terms["cloud computing"] == 1


def test_term_tie_breaking(predictions):

    rows = {
        row["cluster_id"]: row
        for row in extract_cluster_terms(
            predictions
        ).collect()
    }

    terms = rows[0]["top_terms"]

    assert [
        term["term"]
        for term in terms
    ] == [
        "java",
        "python",
        "sql",
        "cloud computing"
    ]

    assert [
        term["term_rank"]
        for term in terms
    ] == [1, 2, 3, 4]


def test_top_n_limit(predictions):

    rows = {
        row["cluster_id"]: row
        for row in extract_cluster_terms(
            predictions,
            top_n=2
        ).collect()
    }

    assert len(rows[0]["top_terms"]) == 2

    assert [
        term["term"]
        for term in rows[0]["top_terms"]
    ] == ["java", "python"]


@pytest.mark.parametrize(
    "top_n",
    [0, -1, 1.5, True, "5"]
)
def test_invalid_top_n(predictions, top_n):

    with pytest.raises(ValueError):

        extract_cluster_terms(
            predictions,
            top_n=top_n
        )


def test_empty_terms_in_summary(predictions):

    rows = {
        row["cluster_id"]: row
        for row in build_cluster_summary(
            predictions
        ).collect()
    }

    assert rows[2]["top_terms"] == []
    assert rows[2]["cluster_size"] == 2


def test_missing_term_columns(spark):

    data = spark.createDataFrame(
        [
            (1, 0, "Technology"),
            (2, 0, "Technology")
        ],
        ["id", "cluster_id", "category"]
    )

    result = build_cluster_summary(data).first()

    assert result["top_terms"] == []
    assert result["cluster_label"] == "Technology"


def test_blank_and_null_terms(spark):

    rows = [
        (
            1, 0, "Technology",
            [None, "", "   ", " Python "],
            ["PYTHON", None],
            []
        )
    ]

    data = spark.createDataFrame(
        rows,
        schema=PREDICTION_SCHEMA
    )

    result = build_cluster_summary(data).first()

    terms = result["top_terms"]

    assert len(terms) == 1
    assert terms[0]["term"] == "python"
    assert terms[0]["profile_count"] == 1


def test_weighted_purity(predictions):

    rows = build_cluster_summary(
        predictions
    ).collect()

    total_dominant = sum(
        row["dominant_category_count"]
        for row in rows
    )

    total_profiles = sum(
        row["cluster_size"]
        for row in rows
    )

    assert total_profiles == 11

    assert (
        total_dominant / total_profiles
        == pytest.approx(6 / 11)
    )


# -----------------------------------------
# K-Means model validation
# -----------------------------------------


@pytest.mark.parametrize(
    "k_values",
    [
        (),
        (1,),
        (0,),
        (-2,),
        (2.5,),
        (True,),
        ("3",),
        (2, "3")
    ]
)
def test_invalid_k_values(
    separated_profiles,
    k_values
):

    with pytest.raises(ValueError):

        run_clustering(
            separated_profiles,
            k_values=k_values
        )


def test_insufficient_profiles(spark):

    data = spark.createDataFrame(
        [
            (
                1, "Technology",
                Vectors.dense([1.0, 0.0])
            ),
            (
                2, "Design",
                Vectors.dense([0.0, 1.0])
            )
        ],
        schema=FEATURE_SCHEMA
    )

    with pytest.raises(
        ValueError,
        match="At least three eligible profiles"
    ):

        run_clustering(
            data,
            k_values=(2,)
        )


def test_empty_dataset(spark):

    data = spark.createDataFrame(
        [],
        schema=FEATURE_SCHEMA
    )

    with pytest.raises(
        ValueError,
        match="At least three eligible profiles"
    ):

        run_clustering(data)


def test_best_k_selection(clustering_result):

    assert clustering_result["best_k"] == 2


def test_silhouette_validity(clustering_result):

    score = clustering_result["silhouette_score"]

    assert math.isfinite(score)
    assert -1.0 <= score <= 1.0
    assert score > 0.9


def test_large_k_is_skipped(clustering_result):

    metrics = {
        metric["k"]: metric
        for metric in clustering_result["metrics"]
    }

    assert metrics[8]["status"] == "skipped"

    assert (
        metrics[8]["reason"]
        == "Insufficient eligible profiles"
    )

    assert metrics[8]["silhouette_score"] is None


def test_assignment_coverage(clustering_result):

    rows = clustering_result[
        "assignments"
    ].collect()

    assert len(rows) == 6

    assert {
        row["profile_id"]
        for row in rows
    } == {1, 2, 3, 4, 5, 6}

    assert clustering_result["eligible_count"] == 6


def test_separated_groups(clustering_result):

    rows = {
        row["profile_id"]: row
        for row in clustering_result[
            "assignments"
        ].collect()
    }

    technology_clusters = {
        rows[profile_id]["cluster_id"]
        for profile_id in (1, 2, 3)
    }

    design_clusters = {
        rows[profile_id]["cluster_id"]
        for profile_id in (4, 5, 6)
    }

    assert len(technology_clusters) == 1
    assert len(design_clusters) == 1

    assert technology_clusters != design_clusters


def test_cluster_sizes(clustering_result):

    rows = clustering_result[
        "cluster_summary"
    ].collect()

    assert len(rows) == 2

    assert sorted(
        row["cluster_size"]
        for row in rows
    ) == [3, 3]


def test_selected_model_purity(clustering_result):

    rows = clustering_result[
        "cluster_summary"
    ].collect()

    assert all(
        row["dominant_category_share"] == 1.0
        for row in rows
    )

    assert {
        row["cluster_label"]
        for row in rows
    } == {"Technology", "Design"}


def test_assignment_schema(clustering_result):

    assert clustering_result[
        "assignments"
    ].columns == [
        "profile_id",
        "cluster_id",
        "cluster_label",
        "cluster_size"
    ]


def test_no_valid_candidate(separated_profiles):

    with pytest.raises(
        ValueError,
        match="No valid clustering model"
    ):

        run_clustering(
            separated_profiles,
            k_values=(8, 10)
        )
