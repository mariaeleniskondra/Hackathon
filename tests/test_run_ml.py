"""run_ml.run_script: how a pipeline process is started. No MySQL, no Spark."""
import pytest

from connectors import run_ml


@pytest.fixture(autouse=True)
def own_environment(monkeypatch):
    """A developer's .env (ML_PYTHON for Spark) must not change these tests."""
    monkeypatch.delenv("ML_PYTHON", raising=False)
    monkeypatch.delenv("ML_TIMEOUT_SECONDS", raising=False)


def _script(tmp_path, body):
    path = tmp_path / "pipeline.py"
    path.write_text(body, encoding="utf-8")
    return path


def test_passes_the_export_and_returns_the_exit_code(tmp_path):
    seen = tmp_path / "args.txt"
    script = _script(tmp_path, "import sys, pathlib\n"
                     f"pathlib.Path({str(seen)!r}).write_text(' '.join(sys.argv[1:]))\n"
                     "sys.exit(3)\n")
    code, detail = run_ml.run_script(script, tmp_path / "profiles.json")
    assert (code, detail) == (3, None)
    assert seen.read_text() == f"--input {tmp_path / 'profiles.json'}"


def test_timeout_is_a_failure(tmp_path, monkeypatch):
    monkeypatch.setenv("ML_TIMEOUT_SECONDS", "1")
    script = _script(tmp_path, "import time\ntime.sleep(20)\n")
    code, detail = run_ml.run_script(script, tmp_path / "x.json")
    assert code == run_ml.EXIT_FAILED and "timed out" in detail


def test_missing_python_is_a_failure(tmp_path, monkeypatch):
    monkeypatch.setenv("ML_PYTHON", str(tmp_path / "no-such-python"))
    code, detail = run_ml.run_script(_script(tmp_path, ""), tmp_path / "x.json")
    assert code == run_ml.EXIT_FAILED and "could not start" in detail


@pytest.mark.parametrize("status, pipeline_statuses, expected, code", [
    ("success", ["success", "unavailable"], "partial", 1),
    ("up_to_date", ["up_to_date", "unavailable"], "partial", 1),
    ("empty", ["unavailable"], "unavailable", 1),
    ("success", ["success", "success"], "success", 0),
    ("busy", ["busy", "unavailable"], "busy", 3),
    ("up_to_date", ["up_to_date", "up_to_date"], "up_to_date", 0),
])
def test_overall_pipeline_availability(
    status, pipeline_statuses, expected, code
):
    pipelines = {
        str(i): {"status": value}
        for i, value in enumerate(pipeline_statuses)
    }

    result = run_ml._result(status, pipelines=pipelines)

    assert result["status"] == expected
    assert result["exit_code"] == code
