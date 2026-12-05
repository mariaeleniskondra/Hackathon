"""Tests for the clustering pipeline and CLI."""

import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest


ROOT_DIR = Path(__file__).resolve().parents[1]
SPARK_DIR = ROOT_DIR / "spark"

if str(SPARK_DIR) not in sys.path:
    sys.path.insert(0, str(SPARK_DIR))

import run_clustering_pipeline as pipeline


# ==================================================
# Fixtures
# ==================================================

@pytest.fixture
def fake_pipeline(monkeypatch):

    metadata = {
        "format_version": 1,
        "data_revision": 2,
        "exported_at": "2026-12-04T18:00:00Z",
        "profile_count": 10,
    }

    spark = MagicMock(name="spark")

    profiles = MagicMock(name="profiles")
    profiles.cache.return_value = profiles
    profiles.count.return_value = 10

    processed = MagicMock(name="processed")

    featured = MagicMock(name="featured")
    featured.cache.return_value = featured
    featured.count.return_value = 10

    feature_model = MagicMock(name="feature_model")

    assignments = MagicMock(name="assignments")
    assignments.cache.return_value = assignments
    assignments.count.return_value = 10

    result = {
        "assignments": assignments,
        "cluster_summary": MagicMock(),
        "model": MagicMock(),
        "best_k": 5,
        "silhouette_score": 0.65,
        "eligible_count": 10,
        "metrics": [
            {
                "k": 3,
                "status": "evaluated",
                "silhouette_score": 0.40,
                "training_cost": 8.0,
                "actual_clusters": 3,
                "reason": None,
            },
            {
                "k": 5,
                "status": "evaluated",
                "silhouette_score": 0.65,
                "training_cost": 5.0,
                "actual_clusters": 5,
                "reason": None,
            },
            {
                "k": 8,
                "status": "evaluated",
                "silhouette_score": 0.45,
                "training_cost": 2.0,
                "actual_clusters": 8,
                "reason": None,
            },
        ],
    }

    publication = {
        "data_revision": 2,
        "assignment_count": 10,
        "eligible_count": 10,
        "input_profile_count": 10,
        "selected_k": 5,
        "silhouette_score": 0.65,
        "coverage_pct": 100.0,
        "computed_at": "2026-12-04T18:01:00Z",
    }

    mocks = {
        "prepare_snapshot": MagicMock(
            return_value=metadata
        ),
        "create_spark_session": MagicMock(
            return_value=spark
        ),
        "load_export": MagicMock(
            return_value=(profiles, 2)
        ),
        "preprocess_profiles": MagicMock(
            return_value=processed
        ),
        "extract_features": MagicMock(
            return_value=(featured, feature_model)
        ),
        "run_clustering": MagicMock(
            return_value=result
        ),
        "publish_clusters": MagicMock(
            return_value=publication
        ),
    }

    for name, mock in mocks.items():
        monkeypatch.setattr(pipeline, name, mock)

    return {
        **mocks,
        "metadata": metadata,
        "spark": spark,
        "profiles": profiles,
        "processed": processed,
        "featured": featured,
        "feature_model": feature_model,
        "assignments": assignments,
        "result": result,
        "publication": publication,
    }


def assert_full_cleanup(fake):

    fake["assignments"].unpersist.assert_called_once()

    fake["featured"].unpersist.assert_called_once()

    fake["profiles"].unpersist.assert_called_once()

    fake["spark"].stop.assert_called_once()


# ==================================================
# CLI tests
# ==================================================

def test_cli_help():

    assert pipeline.main(["--help"]) == 0


def test_cli_invalid_argument():

    assert pipeline.main(["--invalid-argument"]) == 1


@pytest.mark.parametrize(
    "arguments, expected_input",
    [
        ([], None),
        (
            ["--input", "profiles.json"],
            Path("profiles.json"),
        ),
    ],
)
def test_cli_passes_input(
    monkeypatch, arguments, expected_input
):

    execute = MagicMock()

    monkeypatch.setattr(
        pipeline,
        "execute_pipeline",
        execute,
    )

    assert pipeline.main(arguments) == 0

    execute.assert_called_once_with(expected_input)


@pytest.mark.parametrize(
    "error, expected_code",
    [
        (pipeline.StaleRevisionError("Stale"), 3),
        (pipeline.SyncBusyError("Busy"), 3),
        (RuntimeError("Failure"), 1),
        (ValueError("Invalid input"), 1),
        (FileNotFoundError("Missing export"), 1),
    ],
)
def test_cli_exit_codes(
    monkeypatch, error, expected_code
):

    execute = MagicMock(side_effect=error)

    monkeypatch.setattr(
        pipeline,
        "execute_pipeline",
        execute,
    )

    assert pipeline.main([]) == expected_code


# ==================================================
# Snapshot protection tests
# ==================================================

def test_missing_input(tmp_path, monkeypatch):

    create_spark = MagicMock()
    publish = MagicMock()

    monkeypatch.setattr(
        pipeline,
        "create_spark_session",
        create_spark,
    )

    monkeypatch.setattr(
        pipeline,
        "publish_clusters",
        publish,
    )

    missing = tmp_path / "missing.json"

    assert pipeline.main(
        ["--input", str(missing)]
    ) == 1

    create_spark.assert_not_called()
    publish.assert_not_called()


def test_fixture_protection(monkeypatch):

    create_spark = MagicMock()
    publish = MagicMock()

    monkeypatch.setattr(
        pipeline,
        "create_spark_session",
        create_spark,
    )

    monkeypatch.setattr(
        pipeline,
        "publish_clusters",
        publish,
    )

    fixture = (
        ROOT_DIR
        / "tests"
        / "fixtures"
        / "export_sample.json"
    )

    assert fixture.is_file()

    assert pipeline.main(
        ["--input", str(fixture)]
    ) == 1

    create_spark.assert_not_called()
    publish.assert_not_called()


@pytest.mark.parametrize(
    "error, expected_code",
    [
        (pipeline.StaleRevisionError("Stale"), 3),
        (pipeline.SyncBusyError("Busy"), 3),
        (ValueError("Tampered snapshot"), 1),
        (RuntimeError("Failed sync"), 1),
    ],
)
def test_snapshot_failure_prevents_computation(
    fake_pipeline, error, expected_code
):

    fake = fake_pipeline

    fake["prepare_snapshot"].side_effect = error

    assert pipeline.main([]) == expected_code

    fake["create_spark_session"].assert_not_called()

    fake["run_clustering"].assert_not_called()

    fake["publish_clusters"].assert_not_called()


# ==================================================
# Successful execution tests
# ==================================================

def test_standalone_pipeline_success(fake_pipeline):

    fake = fake_pipeline

    summary = pipeline.execute_pipeline()

    assert summary["status"] == "success"
    assert summary["input_mode"] == "database_snapshot"
    assert summary["data_revision"] == 2

    assert summary["input_profiles"] == 10
    assert summary["featured_profiles"] == 10
    assert summary["eligible_profiles"] == 10
    assert summary["excluded_profiles"] == 0
    assert summary["assigned_profiles"] == 10
    assert summary["stored_assignments"] == 10

    assert summary["profile_coverage_pct"] == 100.0
    assert summary["selected_k"] == 5
    assert summary["silhouette_score"] == 0.65
    assert summary["seed"] == pipeline.DEFAULT_SEED

    assert summary["computed_at"] == (
        fake["publication"]["computed_at"]
    )

    args = fake["prepare_snapshot"].call_args.args

    assert args[0] is None
    assert args[1].name == "profiles.json"

    fake["create_spark_session"].assert_called_once_with(
        "SmartHelixClusteringPipeline"
    )

    assert_full_cleanup(fake)


def test_supplied_export_success(
    fake_pipeline, tmp_path
):

    fake = fake_pipeline

    source = tmp_path / "source.json"

    source.write_text(
        "{}",
        encoding="utf-8",
    )

    summary = pipeline.execute_pipeline(source)

    assert summary["status"] == "success"
    assert summary["input_mode"] == "supplied_export"

    args = fake["prepare_snapshot"].call_args.args

    assert args[0] == source

    private_path = args[1]

    assert private_path != source
    assert private_path.name == "profiles.json"

    assert source.is_file()
    assert not private_path.parent.exists()

    fake["load_export"].assert_called_once_with(
        fake["spark"],
        private_path,
    )

    assert_full_cleanup(fake)


def test_feature_extraction_contract(fake_pipeline):

    fake = fake_pipeline

    pipeline.execute_pipeline()

    fake["preprocess_profiles"].assert_called_once_with(
        fake["profiles"]
    )

    fake["extract_features"].assert_called_once_with(
        fake["processed"]
    )

    fake["run_clustering"].assert_called_once_with(
        fake["featured"],
        k_values=pipeline.DEFAULT_K_VALUES,
        seed=pipeline.DEFAULT_SEED,
    )


def test_publication_contract(fake_pipeline):

    fake = fake_pipeline

    pipeline.execute_pipeline()

    fake["publish_clusters"].assert_called_once_with(
        assignments=fake["assignments"],
        data_revision=2,
        selected_k=5,
        silhouette_score=0.65,
        eligible_count=10,
        input_profile_count=10,
    )


def test_partial_coverage(fake_pipeline):

    fake = fake_pipeline

    fake["result"]["eligible_count"] = 8

    fake["assignments"].count.return_value = 8

    fake["publication"].update({
        "assignment_count": 8,
        "eligible_count": 8,
        "coverage_pct": 80.0,
    })

    summary = pipeline.execute_pipeline()

    assert summary["input_profiles"] == 10
    assert summary["eligible_profiles"] == 8
    assert summary["excluded_profiles"] == 2
    assert summary["assigned_profiles"] == 8
    assert summary["stored_assignments"] == 8
    assert summary["profile_coverage_pct"] == 80.0

    fake["publish_clusters"].assert_called_once_with(
        assignments=fake["assignments"],
        data_revision=2,
        selected_k=5,
        silhouette_score=0.65,
        eligible_count=8,
        input_profile_count=10,
    )

    assert_full_cleanup(fake)


def test_execution_timings(fake_pipeline):

    summary = pipeline.execute_pipeline()

    for field in [
        "feature_time_seconds",
        "clustering_time_seconds",
        "publication_time_seconds",
        "total_time_seconds",
    ]:

        assert isinstance(summary[field], float)
        assert summary[field] >= 0


# ==================================================
# Input validation tests
# ==================================================

def test_export_profile_count_mismatch(fake_pipeline):

    fake = fake_pipeline

    fake["profiles"].count.return_value = 9

    with pytest.raises(
        RuntimeError,
        match="Export profile count mismatch",
    ):

        pipeline.execute_pipeline()

    fake["preprocess_profiles"].assert_not_called()

    fake["publish_clusters"].assert_not_called()

    fake["profiles"].unpersist.assert_called_once()
    fake["spark"].stop.assert_called_once()


def test_export_revision_mismatch(fake_pipeline):

    fake = fake_pipeline

    fake["load_export"].return_value = (
        fake["profiles"],
        1,
    )

    with pytest.raises(
        RuntimeError,
        match="Export data revision mismatch",
    ):

        pipeline.execute_pipeline()

    fake["preprocess_profiles"].assert_not_called()

    fake["publish_clusters"].assert_not_called()

    fake["profiles"].unpersist.assert_called_once()
    fake["spark"].stop.assert_called_once()


@pytest.mark.parametrize("count", [0, 1, 2])
def test_insufficient_input_profiles(
    fake_pipeline, count
):

    fake = fake_pipeline

    fake["metadata"]["profile_count"] = count

    fake["profiles"].count.return_value = count

    with pytest.raises(
        ValueError,
        match="At least three input profiles",
    ):

        pipeline.execute_pipeline()

    fake["preprocess_profiles"].assert_not_called()

    fake["run_clustering"].assert_not_called()

    fake["publish_clusters"].assert_not_called()

    fake["profiles"].unpersist.assert_called_once()
    fake["spark"].stop.assert_called_once()


@pytest.mark.parametrize("count", [0, 1, 2])
def test_insufficient_featured_profiles(
    fake_pipeline, count
):

    fake = fake_pipeline

    fake["featured"].count.return_value = count

    with pytest.raises(
        ValueError,
        match="Insufficient featured profiles",
    ):

        pipeline.execute_pipeline()

    fake["run_clustering"].assert_not_called()

    fake["publish_clusters"].assert_not_called()

    fake["featured"].unpersist.assert_called_once()

    fake["profiles"].unpersist.assert_called_once()

    fake["spark"].stop.assert_called_once()


def test_featured_count_exceeds_input(fake_pipeline):

    fake = fake_pipeline

    fake["featured"].count.return_value = 11

    with pytest.raises(
        RuntimeError,
        match="Featured profile count exceeds",
    ):

        pipeline.execute_pipeline()

    fake["run_clustering"].assert_not_called()

    fake["publish_clusters"].assert_not_called()

    fake["featured"].unpersist.assert_called_once()

    fake["profiles"].unpersist.assert_called_once()

    fake["spark"].stop.assert_called_once()


# ==================================================
# Computation failure tests
# ==================================================

def test_spark_creation_failure(fake_pipeline):

    fake = fake_pipeline

    fake["create_spark_session"].side_effect = (
        RuntimeError("Spark startup failed")
    )

    with pytest.raises(
        RuntimeError,
        match="Spark startup failed",
    ):

        pipeline.execute_pipeline()

    fake["load_export"].assert_not_called()

    fake["publish_clusters"].assert_not_called()


def test_load_export_failure(fake_pipeline):

    fake = fake_pipeline

    fake["load_export"].side_effect = (
        RuntimeError("Loading failed")
    )

    with pytest.raises(
        RuntimeError,
        match="Loading failed",
    ):

        pipeline.execute_pipeline()

    fake["preprocess_profiles"].assert_not_called()

    fake["publish_clusters"].assert_not_called()

    fake["spark"].stop.assert_called_once()


def test_preprocessing_failure(fake_pipeline):

    fake = fake_pipeline

    fake["preprocess_profiles"].side_effect = (
        RuntimeError("Preprocessing failed")
    )

    with pytest.raises(
        RuntimeError,
        match="Preprocessing failed",
    ):

        pipeline.execute_pipeline()

    fake["extract_features"].assert_not_called()

    fake["publish_clusters"].assert_not_called()

    fake["profiles"].unpersist.assert_called_once()

    fake["spark"].stop.assert_called_once()


def test_feature_extraction_failure(fake_pipeline):

    fake = fake_pipeline

    fake["extract_features"].side_effect = (
        RuntimeError("Feature extraction failed")
    )

    with pytest.raises(
        RuntimeError,
        match="Feature extraction failed",
    ):

        pipeline.execute_pipeline()

    fake["run_clustering"].assert_not_called()

    fake["publish_clusters"].assert_not_called()

    fake["profiles"].unpersist.assert_called_once()

    fake["spark"].stop.assert_called_once()


@pytest.mark.parametrize(
    "error",
    [
        ValueError("Insufficient eligible profiles"),
        ValueError("No valid clustering model"),
        RuntimeError("K-Means failed"),
    ],
)
def test_clustering_failure(fake_pipeline, error):

    fake = fake_pipeline

    fake["run_clustering"].side_effect = error

    with pytest.raises(type(error)):

        pipeline.execute_pipeline()

    fake["publish_clusters"].assert_not_called()

    fake["featured"].unpersist.assert_called_once()

    fake["profiles"].unpersist.assert_called_once()

    fake["spark"].stop.assert_called_once()


def test_assignment_count_mismatch(fake_pipeline):

    fake = fake_pipeline

    fake["assignments"].count.return_value = 9

    with pytest.raises(
        RuntimeError,
        match="Assignment count does not match",
    ):

        pipeline.execute_pipeline()

    fake["publish_clusters"].assert_not_called()

    assert_full_cleanup(fake)


def test_eligible_count_exceeds_featured(fake_pipeline):

    fake = fake_pipeline

    fake["result"]["eligible_count"] = 11

    fake["assignments"].count.return_value = 11

    with pytest.raises(
        RuntimeError,
        match="Eligible profile count exceeds",
    ):

        pipeline.execute_pipeline()

    fake["publish_clusters"].assert_not_called()

    assert_full_cleanup(fake)


# ==================================================
# Publication failure tests
# ==================================================

@pytest.mark.parametrize(
    "error, expected_code",
    [
        (pipeline.StaleRevisionError("Stale"), 3),
        (pipeline.SyncBusyError("Busy"), 3),
        (RuntimeError("Database failure"), 1),
        (ValueError("Invalid assignments"), 1),
    ],
)
def test_publication_failure(
    fake_pipeline, error, expected_code
):

    fake = fake_pipeline

    fake["publish_clusters"].side_effect = error

    assert pipeline.main([]) == expected_code

    fake["publish_clusters"].assert_called_once()

    assert_full_cleanup(fake)


def test_published_count_mismatch(fake_pipeline):

    fake = fake_pipeline

    fake["publication"]["assignment_count"] = 9

    with pytest.raises(
        RuntimeError,
        match="Published assignment count mismatch",
    ):

        pipeline.execute_pipeline()

    assert_full_cleanup(fake)


def test_published_revision_mismatch(fake_pipeline):

    fake = fake_pipeline

    fake["publication"]["data_revision"] = 1

    with pytest.raises(
        RuntimeError,
        match="Published revision mismatch",
    ):

        pipeline.execute_pipeline()

    assert_full_cleanup(fake)


# ==================================================
# Resource cleanup tests
# ==================================================

def test_cleanup_after_success(fake_pipeline):

    pipeline.execute_pipeline()

    assert_full_cleanup(fake_pipeline)


def test_cleanup_after_assignment_count_failure(
    fake_pipeline
):

    fake = fake_pipeline

    fake["assignments"].count.side_effect = (
        RuntimeError("Count failed")
    )

    with pytest.raises(
        RuntimeError,
        match="Count failed",
    ):

        pipeline.execute_pipeline()

    fake["publish_clusters"].assert_not_called()

    assert_full_cleanup(fake)


@pytest.mark.parametrize(
    "resource",
    ["assignments", "featured", "profiles"],
)
def test_cleanup_continues_after_unpersist_failure(
    fake_pipeline, resource
):

    fake = fake_pipeline

    fake[resource].unpersist.side_effect = (
        RuntimeError("Cleanup failed")
    )

    with pytest.raises(
        RuntimeError,
        match="Cleanup failed",
    ):

        pipeline.execute_pipeline()

    assert_full_cleanup(fake)


def test_private_snapshot_removed_after_failure(
    fake_pipeline
):

    fake = fake_pipeline

    fake["run_clustering"].side_effect = (
        RuntimeError("Clustering failed")
    )

    with pytest.raises(
        RuntimeError,
        match="Clustering failed",
    ):

        pipeline.execute_pipeline()

    private_path = (
        fake["prepare_snapshot"].call_args.args[1]
    )

    assert not private_path.parent.exists()

    fake["publish_clusters"].assert_not_called()