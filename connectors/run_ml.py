"""Run the ML pipelines whose stored results are older than the data.

  python3 connectors/run_ml.py
  python3 connectors/run_ml.py --wait 3600   # queue behind a sync or a run

A pipeline is STALE when computed_revision in its own state table differs from
ml_state.data_revision, so changes from sync AND from the CRUD API count.
All stale pipelines get the SAME export.

Contract for a pipeline script (see PIPELINES):
  python <script> --input <export.json>
  - publishes its results to MySQL and writes computed_revision in the row
    id = 1 of its state table
  - exit code 0 success, 3 busy or stale input (try again), other = failure
A pipeline whose script or state table does not exist yet is reported as
"unavailable" and left alone.

ml_state.computed_revision is written only here: it is the revision that EVERY
pipeline has published, so it does not move while one of them is unavailable
or has never published. The pipelines write their own state table only.

Optional environment variables:
  ML_PYTHON           interpreter for the pipelines (default: this one)
  ML_TIMEOUT_SECONDS  limit per pipeline (default: 1800)

Prints a JSON result (pipeline output goes to stderr) and exits with:
  0  success, up_to_date or empty
  1  failed, partial, blocked or unavailable
  3  busy
"""
import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:  # allow `python3 connectors/run_ml.py`
    sys.path.insert(0, str(ROOT_DIR))

from connectors.export_for_spark import write_export  # noqa: E402
from connectors.sync import LOCK_NAME as SYNC_LOCK_NAME  # noqa: E402

# Table names are a fixed whitelist (never user input).
PIPELINES = {
    "similarity": {
        "script": ROOT_DIR / "spark" / "run_similarity_pipeline.py",
        "state_table": "similarity_state",
    },
    "matchmaking": {
        "script": ROOT_DIR / "spark" / "run_matchmaking_pipeline.py",
        "state_table": "matchmaking_state",
    },
    "clustering": {
        "script": ROOT_DIR / "spark" / "run_clustering_pipeline.py",
        "state_table": "clustering_state",
    },
}

LOCK_NAME = "smart_helix_ml"
EXIT_OK, EXIT_FAILED, EXIT_BUSY = 0, 1, 3
EXIT_CODES = {"success": EXIT_OK, "up_to_date": EXIT_OK, "empty": EXIT_OK,
              "busy": EXIT_BUSY}  # every other status: EXIT_FAILED


def run_script(script, export_path):
    """Run one pipeline process. Returns (exit_code, detail)."""
    python = os.getenv("ML_PYTHON") or sys.executable
    timeout = int(os.getenv("ML_TIMEOUT_SECONDS", "1800"))
    try:
        # stdout=2: pipeline logs go to stderr, our stdout stays pure JSON.
        done = subprocess.run(
            [python, str(script), "--input", str(export_path)],
            cwd=ROOT_DIR, timeout=timeout, stdout=2)
    except subprocess.TimeoutExpired:
        return EXIT_FAILED, f"timed out after {timeout}s"
    except OSError as exc:
        return EXIT_FAILED, f"could not start: {exc}"
    return done.returncode, None


def _scalar(conn, sql, params=()):
    """One value, read from a fresh snapshot (the commit ends the previous one,
    otherwise we would not see what a pipeline has just published)."""
    conn.commit()
    cur = conn.cursor(buffered=True)
    try:
        cur.execute(sql, params)
        row = cur.fetchone()
    finally:
        cur.close()
    return row[0] if row else None


def _get_lock(conn, name, wait_seconds=0):
    return _scalar(conn, "SELECT GET_LOCK(%s, %s)", (name, wait_seconds)) == 1


def _release_lock(conn, name):
    _scalar(conn, "SELECT RELEASE_LOCK(%s)", (name,))


def _table_exists(conn, table):
    return bool(_scalar(
        conn, "SELECT COUNT(*) FROM information_schema.tables "
              "WHERE table_schema = DATABASE() AND table_name = %s", (table,)))


def _computed_revision(conn, table):
    return _scalar(conn, f"SELECT computed_revision FROM {table} WHERE id = 1")


def _export_snapshot(conn, out_path, wait_seconds):
    """Export while no sync is running. Returns (metadata, problem), where
    problem is None or (status, detail). The sync lock is released before the
    pipelines start: they take it themselves when they publish."""
    if not _get_lock(conn, SYNC_LOCK_NAME, wait_seconds):
        return None, ("busy", "a sync is running")
    try:
        last = _scalar(conn, "SELECT status FROM sync_logs ORDER BY id DESC LIMIT 1")
        if last in ("running", "failed"):
            return None, ("blocked", "the latest sync did not finish; run it "
                                     "again successfully first")
        return write_export(conn, out_path), None
    finally:
        _release_lock(conn, SYNC_LOCK_NAME)


def _result(status, data_revision=None, pipelines=None, detail=None):
    # A missing pipeline must not be reported as overall success.
    statuses = {p["status"] for p in (pipelines or {}).values()}

    if status in ("success", "up_to_date", "empty") and "unavailable" in statuses:
        status = "partial" if statuses & {"success", "up_to_date"} else "unavailable"

    result = {"status": status, "data_revision": data_revision,
              "pipelines": pipelines or {},
              "exit_code": EXIT_CODES.get(status, EXIT_FAILED)}
    if detail:
        result["detail"] = detail
    return result


def _overall(statuses):
    if "failed" in statuses:
        return "partial" if "success" in statuses else "failed"
    return "busy" if "busy" in statuses else "success"


def _run_one(conn, spec, export_path, revision, runner):
    code, detail = runner(spec["script"], export_path)
    computed = _computed_revision(conn, spec["state_table"])
    if code == EXIT_BUSY:
        status = "busy"
    elif code != EXIT_OK:
        status, detail = "failed", detail or f"exit code {code}"
    elif computed is None or computed < revision:
        status = "failed"
        detail = f"finished but did not publish revision {revision}"
    else:
        status = "success"
    outcome = {"status": status, "computed_revision": computed}
    if detail:
        outcome["detail"] = detail
    return outcome


def _run_stale(conn, pipelines, runner, wait_seconds):
    revision = _scalar(conn, "SELECT data_revision FROM ml_state WHERE id = 1")
    report, stale = {}, []
    for name, spec in pipelines.items():
        if not spec["script"].is_file():
            report[name] = {"status": "unavailable",
                            "detail": f"script not found: {spec['script'].name}"}
        elif not _table_exists(conn, spec["state_table"]):
            report[name] = {"status": "unavailable",
                            "detail": f"table not found: {spec['state_table']}"}
        else:
            computed = _computed_revision(conn, spec["state_table"])
            if computed == revision:
                report[name] = {"status": "up_to_date",
                                "computed_revision": computed}
            else:
                stale.append(name)

    if not stale:
        current = any(p["status"] == "up_to_date" for p in report.values())
        return _result("up_to_date" if current else "unavailable", revision, report)

    with TemporaryDirectory(prefix="smarthelix_ml_") as tmp:
        export_path = Path(tmp) / "profiles.json"
        metadata, problem = _export_snapshot(conn, export_path, wait_seconds)
        if problem:
            return _result(problem[0], revision, report, problem[1])
        revision = metadata["data_revision"]
        if metadata["profile_count"] == 0:
            return _result("empty", revision, report, "there are no profiles")
        for name in stale:
            report[name] = _run_one(conn, pipelines[name], export_path,
                                    revision, runner)

    return _result(_overall([report[n]["status"] for n in stale]), revision, report)


def _update_common_revision(conn, pipelines):
    """Set ml_state.computed_revision to the lowest revision among the pipeline
    state tables, if all of them have one. Returns the stored value."""
    computed = [
        _computed_revision(conn, spec["state_table"])
        if spec["script"].is_file()
        and _table_exists(conn, spec["state_table"]) else None
        for spec in pipelines.values()
    ]
    if computed and None not in computed:
        common = min(computed)
        cur = conn.cursor()
        try:
            cur.execute(
                "UPDATE ml_state SET computed_revision = %s, "
                "computed_at = UTC_TIMESTAMP() "
                "WHERE id = 1 AND computed_revision <> %s", (common, common))
            conn.commit()
        finally:
            cur.close()
    return _scalar(conn, "SELECT computed_revision FROM ml_state WHERE id = 1")


def run_ml(conn, pipelines=None, runner=run_script, wait_seconds=0):
    """Run every stale pipeline. Pipeline problems are returned as statuses.

    wait_seconds: how long to wait for a running sync or ML run before giving
    up with "busy"."""
    if not _get_lock(conn, LOCK_NAME, wait_seconds):
        return _result("busy", detail="another ML run is in progress")
    pipelines = PIPELINES if pipelines is None else pipelines
    try:
        result = _run_stale(conn, pipelines, runner, wait_seconds)
        result["computed_revision"] = _update_common_revision(conn, pipelines)
        return result
    finally:
        _release_lock(conn, LOCK_NAME)


def main():
    parser = argparse.ArgumentParser(
        description="Run the ML pipelines with outdated results.")
    parser.add_argument("--wait", type=int, default=0, metavar="SECONDS",
                        help="wait this long for a running sync or ML run")
    args = parser.parse_args()
    if args.wait < 0:  # MySQL would wait for ever
        parser.error("--wait must not be negative")

    from connectors.database_connection import get_connection
    conn = get_connection()
    try:
        result = run_ml(conn, wait_seconds=args.wait)
    finally:
        conn.close()
    print(json.dumps(result, indent=2, default=str))
    sys.exit(result["exit_code"])


if __name__ == "__main__":
    main()
