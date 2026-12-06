"""run_ml.py against a real (throw-away) MySQL database with FAKE pipelines
(no Spark). Skipped without MySQL."""
import json
import threading

import pytest

from connectors import connector_a, run_ml
from connectors import database_connection as dbc
from connectors.repository import import_records
from connectors.sync import LOCK_NAME as SYNC_LOCK

from tests.conftest import TEST_DB

NAMES = ("similarity", "matchmaking")


def _execute(conn, *statements):
    cur = conn.cursor()
    for statement in statements:
        cur.execute(statement)
    conn.commit()
    cur.close()


def _value(sql, params=()):
    """Read through a separate connection, like another process would."""
    other = dbc.get_connection(database=TEST_DB)
    cur = other.cursor()
    cur.execute(sql, params)
    value = cur.fetchone()[0]
    cur.close()
    other.close()
    return value


def _publish(name, revision):
    other = dbc.get_connection(database=TEST_DB)
    _execute(other, f"REPLACE INTO {name}_state (id, computed_revision) "
                    f"VALUES (1, {int(revision)})")
    other.close()


@pytest.fixture(autouse=True)
def clean(conn, tmp_path):
    _execute(conn, "DELETE FROM sync_logs", "DELETE FROM profiles",
             "UPDATE ml_state SET data_revision = 0, computed_revision = 0, "
             "computed_at = NULL WHERE id = 1")
    for name in NAMES:
        _execute(conn, f"DROP TABLE IF EXISTS {name}_state",
                 f"CREATE TABLE {name}_state (id TINYINT PRIMARY KEY, "
                 "computed_revision BIGINT UNSIGNED NULL)")
    record = {"company_id": "SME001", "company_name": "Good Co",
              "last_modified": "2026-11-20T10:00:00Z"}
    import_records(conn, "Platform A", [record], connector_a.prepare_record,
                   rejected_path=tmp_path / "rejected.jsonl")


@pytest.fixture
def pipelines(tmp_path):
    specs = {}
    for name in NAMES:
        script = tmp_path / f"{name}.py"
        script.write_text("")
        specs[name] = {"script": script, "state_table": f"{name}_state"}
    return specs


class FakeRunner:
    def __init__(self, codes=None, silent=()):
        self.codes = codes or {}
        self.silent = silent  # exit 0 but publish nothing
        self.calls = []

    def __call__(self, script, export_path):
        name = script.stem
        export = json.loads(export_path.read_text(encoding="utf-8"))
        self.calls.append((name, export_path, export["metadata"],
                           _value("SELECT IS_FREE_LOCK(%s)", (SYNC_LOCK,))))
        code = self.codes.get(name, 0)
        if code == 0 and name not in self.silent:
            _publish(name, export["metadata"]["data_revision"])
        return code, None

    @property
    def names(self):
        return [call[0] for call in self.calls]


def _statuses(result):
    return {name: p["status"] for name, p in result["pipelines"].items()}


def test_stale_pipelines_share_one_export(conn, pipelines):
    runner = FakeRunner()
    result = run_ml.run_ml(conn, pipelines, runner)
    assert (result["status"], result["exit_code"]) == ("success", 0)
    assert result["data_revision"] == 1
    assert runner.names == list(NAMES)
    assert runner.calls[0][1] == runner.calls[1][1]
    assert runner.calls[0][2]["profile_count"] == 1
    assert all(call[3] == 1 for call in runner.calls)  # sync lock released
    assert not runner.calls[0][1].exists()  # temporary export removed


def test_nothing_runs_when_results_are_current(conn, pipelines):
    run_ml.run_ml(conn, pipelines, FakeRunner())
    runner = FakeRunner()
    result = run_ml.run_ml(conn, pipelines, runner)
    assert (result["status"], result["exit_code"]) == ("up_to_date", 0)
    assert runner.calls == []


def test_only_the_stale_pipeline_runs(conn, pipelines):
    _publish("similarity", 1)
    runner = FakeRunner()
    result = run_ml.run_ml(conn, pipelines, runner)
    assert runner.names == ["matchmaking"]
    assert _statuses(result) == {"similarity": "up_to_date",
                                 "matchmaking": "success"}


def test_one_failure_does_not_stop_the_other(conn, pipelines):
    runner = FakeRunner(codes={"similarity": 1})
    result = run_ml.run_ml(conn, pipelines, runner)
    assert (result["status"], result["exit_code"]) == ("partial", 1)
    assert _statuses(result) == {"similarity": "failed", "matchmaking": "success"}


def test_busy_pipeline(conn, pipelines):
    result = run_ml.run_ml(conn, pipelines, FakeRunner(codes={"matchmaking": 3}))
    assert (result["status"], result["exit_code"]) == ("busy", 3)
    assert _statuses(result)["matchmaking"] == "busy"


def test_exit_zero_without_publishing_is_a_failure(conn, pipelines):
    result = run_ml.run_ml(conn, pipelines, FakeRunner(silent=NAMES))
    assert (result["status"], result["exit_code"]) == ("failed", 1)
    assert "did not publish" in result["pipelines"]["similarity"]["detail"]


def test_missing_script_or_table_is_unavailable(conn, pipelines):
    pipelines["similarity"]["state_table"] = "no_such_state"
    runner = FakeRunner()
    result = run_ml.run_ml(conn, pipelines, runner)
    assert runner.names == ["matchmaking"] and result["status"] == "partial"
    assert _statuses(result)["similarity"] == "unavailable"

    pipelines["matchmaking"]["script"].unlink()
    result = run_ml.run_ml(conn, pipelines, FakeRunner())
    assert (result["status"], result["exit_code"]) == ("unavailable", 1)


@pytest.mark.parametrize("lock", [SYNC_LOCK, run_ml.LOCK_NAME])
def test_busy_while_a_sync_or_another_run_holds_its_lock(conn, pipelines, lock):
    other = dbc.get_connection(database=TEST_DB)
    cur = other.cursor()
    cur.execute("SELECT GET_LOCK(%s, 0)", (lock,))
    assert cur.fetchone()[0] == 1
    try:
        runner = FakeRunner()
        result = run_ml.run_ml(conn, pipelines, runner)
        assert (result["status"], result["exit_code"]) == ("busy", 3)
        assert runner.calls == []
    finally:
        cur.close()
        other.close()


def test_failed_last_sync_blocks_the_run(conn, pipelines):
    _execute(conn, "INSERT INTO sync_logs (source_id, mode, status, started_at) "
                   "VALUES (1, 'full', 'failed', UTC_TIMESTAMP())")
    runner = FakeRunner()
    result = run_ml.run_ml(conn, pipelines, runner)
    assert (result["status"], result["exit_code"]) == ("blocked", 1)
    assert runner.calls == []


def test_empty_database_runs_nothing(conn, pipelines):
    _execute(conn, "DELETE FROM profiles")
    runner = FakeRunner()
    result = run_ml.run_ml(conn, pipelines, runner)
    assert (result["status"], result["exit_code"]) == ("empty", 0)
    assert runner.calls == []


@pytest.mark.parametrize("lock", [SYNC_LOCK, run_ml.LOCK_NAME])
def test_a_waiting_run_continues_when_the_lock_is_released(conn, pipelines, lock):
    other = dbc.get_connection(database=TEST_DB)
    cur = other.cursor()
    cur.execute("SELECT GET_LOCK(%s, 0)", (lock,))
    assert cur.fetchone()[0] == 1

    def release():
        cur.execute("SELECT RELEASE_LOCK(%s)", (lock,))
        cur.fetchone()

    timer = threading.Timer(1.0, release)
    timer.start()
    try:
        runner = FakeRunner()
        result = run_ml.run_ml(conn, pipelines, runner, wait_seconds=20)
        assert result["status"] == "success"
        assert runner.names == list(NAMES)
    finally:
        timer.join()
        cur.close()
        other.close()


def test_waiting_gives_up_after_the_limit(conn, pipelines):
    other = dbc.get_connection(database=TEST_DB)
    cur = other.cursor()
    cur.execute("SELECT GET_LOCK(%s, 0)", (run_ml.LOCK_NAME,))
    assert cur.fetchone()[0] == 1
    try:
        result = run_ml.run_ml(conn, pipelines, FakeRunner(), wait_seconds=1)
        assert result["status"] == "busy"
    finally:
        cur.close()
        other.close()


def _common():
    """ml_state.computed_revision: the revision every pipeline has reached."""
    return _value("SELECT computed_revision FROM ml_state WHERE id = 1")


def test_common_revision_is_set_when_every_pipeline_has_published(conn, pipelines):
    result = run_ml.run_ml(conn, pipelines, FakeRunner())
    assert result["computed_revision"] == 1
    assert _common() == 1
    assert _value("SELECT computed_at FROM ml_state WHERE id = 1") is not None


def test_common_revision_follows_the_slowest_pipeline(conn, pipelines):
    run_ml.run_ml(conn, pipelines, FakeRunner())
    _execute(conn, "UPDATE ml_state SET data_revision = 2 WHERE id = 1")
    result = run_ml.run_ml(conn, pipelines, FakeRunner(codes={"matchmaking": 1}))
    assert result["computed_revision"] == 1
    assert _common() == 1
    run_ml.run_ml(conn, pipelines, FakeRunner())
    assert _common() == 2


def test_common_revision_waits_for_a_pipeline_that_never_published(conn, pipelines):
    run_ml.run_ml(conn, pipelines, FakeRunner(codes={"matchmaking": 1}))
    assert _common() == 0


def test_common_revision_waits_for_an_unavailable_pipeline(conn, pipelines):
    pipelines["matchmaking"]["state_table"] = "no_such_state"
    result = run_ml.run_ml(conn, pipelines, FakeRunner())
    assert result["status"] == "partial"
    assert result["exit_code"] == 1
    assert _common() == 0


def test_common_revision_catches_up_after_manual_pipeline_runs(conn, pipelines):
    for name in NAMES:  # published by hand, without run_ml
        _publish(name, 1)
    result = run_ml.run_ml(conn, pipelines, FakeRunner())
    assert result["status"] == "up_to_date"
    assert _common() == 1
