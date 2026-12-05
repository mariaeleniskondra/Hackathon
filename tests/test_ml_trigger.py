"""When and how run_ml.py is started after a sync. No MySQL, no Spark."""
import json
import subprocess
import sys
import time
from pathlib import Path

import pytest

from connectors import database_connection, ml_trigger, sync

ROOT = Path(__file__).resolve().parents[1]
LOG = ROOT / "logs" / "ml" / "x.log"


@pytest.fixture(autouse=True)
def enabled(monkeypatch):
    monkeypatch.setenv("ML_AUTO_RUN", "1")


class Starter:
    calls = 0

    def __call__(self):
        self.calls += 1
        return LOG


@pytest.mark.parametrize("status", ["success", "partial"])
def test_a_finished_sync_starts_a_run(status):
    start = Starter()
    outcome = ml_trigger.trigger_after_sync({"status": status}, start)
    assert start.calls == 1
    assert outcome == {"started": True, "log": "logs/ml/x.log"}


@pytest.mark.parametrize("status", ["failed", "busy"])
def test_a_failed_or_busy_sync_starts_nothing(status):
    start = Starter()
    assert ml_trigger.trigger_after_sync({"status": status}, start) is None
    assert start.calls == 0


@pytest.mark.parametrize("value", [None, "", "0", "false"])
def test_off_unless_enabled(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("ML_AUTO_RUN")
    else:
        monkeypatch.setenv("ML_AUTO_RUN", value)
    start = Starter()
    assert ml_trigger.trigger_after_sync({"status": "success"}, start) is None
    assert start.calls == 0


def test_a_start_problem_does_not_break_the_sync():
    def broken():
        raise OSError("no disk space")

    outcome = ml_trigger.trigger_after_sync({"status": "success"}, broken)
    assert outcome == {"started": False, "error": "no disk space"}


def test_the_caller_does_not_wait_for_the_run(tmp_path):
    """The API reads the sync's output until every process holding the pipe has
    closed it, so the background run must not inherit it."""
    done = tmp_path / "done.txt"
    slow = tmp_path / "slow.py"
    slow.write_text("import pathlib, sys, time\n"
                    "print('args', *sys.argv[1:], flush=True)\n"
                    "time.sleep(5)\n"
                    f"pathlib.Path({str(done)!r}).write_text('ok')\n")
    parent = ("from connectors import ml_trigger\n"
              f"print(ml_trigger.start_ml_run({str(slow)!r}, {str(tmp_path / 'logs')!r}))")

    started = time.monotonic()
    out = subprocess.run([sys.executable, "-c", parent], cwd=ROOT, check=True,
                         capture_output=True, text=True, timeout=30)
    assert time.monotonic() - started < 4
    assert not done.exists()

    deadline = time.monotonic() + 30
    while not done.exists() and time.monotonic() < deadline:
        time.sleep(0.2)
    assert done.exists()
    assert "args --wait 3600" in Path(out.stdout.strip()).read_text()


def test_the_sync_command_reports_the_started_run(monkeypatch, capsys):
    class Connection:
        def close(self):
            pass

    monkeypatch.setattr(database_connection, "get_connection", Connection)
    monkeypatch.setattr(sync, "run_sync",
                        lambda *args: {"status": "success", "exit_code": 0})
    monkeypatch.setattr(sync, "trigger_after_sync",
                        lambda result: {"started": True, "log": "logs/ml/x.log"})
    monkeypatch.setattr(sys, "argv",
                        ["sync.py", "--source", "platform_a", "--mode", "full"])
    with pytest.raises(SystemExit) as stop:
        sync.main()
    assert stop.value.code == 0
    assert json.loads(capsys.readouterr().out)["ml_run"]["started"] is True


def test_a_profile_change_starts_a_run():
    start = Starter()
    assert ml_trigger.trigger(start) == {"started": True, "log": "logs/ml/x.log"}
    assert start.calls == 1


def test_a_profile_change_starts_nothing_when_off(monkeypatch):
    monkeypatch.setenv("ML_AUTO_RUN", "0")
    start = Starter()
    assert ml_trigger.trigger(start) is None
    assert start.calls == 0


def test_the_api_command_prints_json(monkeypatch, capsys):
    """The API runs `python connectors/ml_trigger.py` and reads its JSON."""
    monkeypatch.setattr(ml_trigger, "start_ml_run", lambda: LOG)
    ml_trigger.main()
    assert json.loads(capsys.readouterr().out) == {
        "ml_run": {"started": True, "log": "logs/ml/x.log"}}
