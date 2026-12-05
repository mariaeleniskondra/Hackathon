"""Integration tests for the three-pipeline ML orchestrator."""

import pytest

from connectors import run_ml
from tests import test_run_ml_db as helpers
from tests.conftest import TEST_DB


NAMES = ("similarity", "matchmaking", "clustering")


@pytest.fixture(autouse=True)
def clean(conn, tmp_path, monkeypatch):
    assert conn.database == TEST_DB

    monkeypatch.setattr(helpers, "NAMES", NAMES)

    # Isolate server-wide named locks from production.
    sync_lock = "smart_helix_test_cluster_orch_sync"

    monkeypatch.setattr(run_ml, "SYNC_LOCK_NAME", sync_lock)
    monkeypatch.setattr(helpers, "SYNC_LOCK", sync_lock)
    monkeypatch.setattr(
        run_ml,
        "LOCK_NAME",
        "smart_helix_test_cluster_orch_ml",
    )

    helpers.clean.__wrapped__(conn, tmp_path)


@pytest.fixture
def pipelines(tmp_path):
    return helpers.pipelines.__wrapped__(tmp_path)


def test_clustering_registered():
    spec = run_ml.PIPELINES["clustering"]

    assert spec["state_table"] == "clustering_state"
    assert spec["script"].name == "run_clustering_pipeline.py"
    assert spec["script"].is_file()


def test_all_three_share_one_export(conn, pipelines):
    runner = helpers.FakeRunner()

    result = run_ml.run_ml(conn, pipelines, runner)

    assert result["status"] == "success"
    assert result["exit_code"] == 0
    assert runner.names == list(NAMES)
    assert len({call[1] for call in runner.calls}) == 1
    assert all(
        call[2]["data_revision"] == 1
        for call in runner.calls
    )
    assert all(call[3] == 1 for call in runner.calls)
    assert result["computed_revision"] == 1
    assert not runner.calls[0][1].exists()


def test_only_clustering_is_stale(conn, pipelines):
    helpers._publish("similarity", 1)
    helpers._publish("matchmaking", 1)

    runner = helpers.FakeRunner()

    result = run_ml.run_ml(conn, pipelines, runner)

    assert runner.names == ["clustering"]
    assert result["status"] == "success"
    assert helpers._statuses(result) == {
        "similarity": "up_to_date",
        "matchmaking": "up_to_date",
        "clustering": "success",
    }
    assert result["computed_revision"] == 1


def test_all_three_current(conn, pipelines):
    for name in NAMES:
        helpers._publish(name, 1)

    runner = helpers.FakeRunner()

    result = run_ml.run_ml(conn, pipelines, runner)

    assert result["status"] == "up_to_date"
    assert result["exit_code"] == 0
    assert runner.calls == []
    assert result["computed_revision"] == 1


def test_clustering_failure_does_not_block_others(
    conn, pipelines
):
    runner = helpers.FakeRunner(
        codes={"clustering": 1}
    )

    result = run_ml.run_ml(conn, pipelines, runner)

    assert result["status"] == "partial"
    assert result["exit_code"] == 1
    assert helpers._statuses(result) == {
        "similarity": "success",
        "matchmaking": "success",
        "clustering": "failed",
    }
    assert result["computed_revision"] == 0


def test_similarity_failure_does_not_block_clustering(
    conn, pipelines
):
    runner = helpers.FakeRunner(
        codes={"similarity": 1}
    )

    result = run_ml.run_ml(conn, pipelines, runner)

    assert result["status"] == "partial"
    assert runner.names == list(NAMES)
    assert result["pipelines"]["clustering"]["status"] == "success"
    assert result["computed_revision"] == 0


def test_clustering_busy(conn, pipelines):
    runner = helpers.FakeRunner(
        codes={"clustering": 3}
    )

    result = run_ml.run_ml(conn, pipelines, runner)

    assert result["status"] == "busy"
    assert result["exit_code"] == 3
    assert result["pipelines"]["clustering"]["status"] == "busy"
    assert result["computed_revision"] == 0


def test_clustering_must_publish_revision(conn, pipelines):
    runner = helpers.FakeRunner(
        silent=("clustering",)
    )

    result = run_ml.run_ml(conn, pipelines, runner)

    assert result["status"] == "partial"
    assert result["pipelines"]["clustering"]["status"] == "failed"
    assert "did not publish" in (
        result["pipelines"]["clustering"]["detail"]
    )
    assert result["computed_revision"] == 0


def test_missing_clustering_table(conn, pipelines):
    pipelines["clustering"]["state_table"] = (
        "missing_clustering_state"
    )

    runner = helpers.FakeRunner()

    result = run_ml.run_ml(conn, pipelines, runner)

    assert runner.names == ["similarity", "matchmaking"]
    assert result["pipelines"]["clustering"]["status"] == "unavailable"
    assert result["computed_revision"] == 0


def test_common_revision_waits_for_clustering(
    conn, pipelines
):
    run_ml.run_ml(
        conn, pipelines, helpers.FakeRunner()
    )

    assert helpers._common() == 1

    helpers._execute(
        conn,
        "UPDATE ml_state SET data_revision = 2 WHERE id = 1",
    )

    runner = helpers.FakeRunner(
        codes={"clustering": 1}
    )

    result = run_ml.run_ml(conn, pipelines, runner)

    assert result["status"] == "partial"
    assert result["computed_revision"] == 1
    assert helpers._common() == 1

    retry = helpers.FakeRunner()

    result = run_ml.run_ml(conn, pipelines, retry)

    assert retry.names == ["clustering"]
    assert result["status"] == "success"
    assert result["computed_revision"] == 2
    assert helpers._common() == 2


def test_new_revision_triggers_all_three(conn, pipelines):
    run_ml.run_ml(
        conn, pipelines, helpers.FakeRunner()
    )

    helpers._execute(
        conn,
        "UPDATE ml_state SET data_revision = 2 WHERE id = 1",
    )

    runner = helpers.FakeRunner()

    result = run_ml.run_ml(conn, pipelines, runner)

    assert runner.names == list(NAMES)
    assert result["status"] == "success"
    assert result["computed_revision"] == 2
    assert all(
        call[2]["data_revision"] == 2
        for call in runner.calls
    )


def test_retry_runs_only_failed_clustering(conn, pipelines):
    run_ml.run_ml(
        conn,
        pipelines,
        helpers.FakeRunner(codes={"clustering": 1}),
    )

    runner = helpers.FakeRunner()

    result = run_ml.run_ml(conn, pipelines, runner)

    assert runner.names == ["clustering"]
    assert result["status"] == "success"
    assert result["computed_revision"] == 1