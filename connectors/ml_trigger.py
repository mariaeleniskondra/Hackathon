"""Start run_ml.py in the background after a sync or a profile change.

Off by default: set ML_AUTO_RUN=1 in .env to turn it on.

Every successful or partial sync starts a run. The API starts one too, a few
seconds after the last profile create / update / delete, by running this file:

  python3 connectors/ml_trigger.py     # prints a JSON result, exits 0

run_ml.py itself decides whether anything is outdated, so Spark only starts
when the data is newer than the stored results (this also covers data left
over from an earlier failed sync). Runs that overlap wait for each other
(--wait), so two runs never compute at the same time.

Neither the sync nor the API waits for the run; its output goes to logs/ml/."""
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
RUN_ML = ROOT_DIR / "connectors" / "run_ml.py"
LOG_DIR = ROOT_DIR / "logs" / "ml"
WAIT_SECONDS = 3600
TRIGGER_STATUSES = ("success", "partial")


def auto_run_enabled():
    return os.getenv("ML_AUTO_RUN", "").strip().lower() in ("1", "true", "yes")


def start_ml_run(script=RUN_ML, log_dir=LOG_DIR):
    """Start a detached run_ml.py. Returns the path of its log file."""
    log_dir = Path(log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    log_path = log_dir / f"run_ml_{stamp}.log"
    if os.name == "nt":
        detach = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP
                  | subprocess.CREATE_NO_WINDOW}
    else:
        detach = {"start_new_session": True}
    # No shared pipes: the API reads the sync's output until they are closed.
    with log_path.open("w", encoding="utf-8") as log:
        subprocess.Popen(
            [sys.executable, str(script), "--wait", str(WAIT_SECONDS)],
            cwd=ROOT_DIR, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
            **detach)
    return log_path


def trigger_after_sync(sync_result, start=start_ml_run):
    """Start a run if one is due. Returns what happened, or None if nothing was
    started. Never raises: a sync that succeeded must stay successful."""
    if sync_result["status"] not in TRIGGER_STATUSES:
        return None
    return trigger(start)


def trigger(start=start_ml_run):
    """Start a run if ML_AUTO_RUN is on. Returns what happened, or None if it
    is off. Never raises."""
    if not auto_run_enabled():
        return None
    try:
        log_path = Path(start())
    except Exception as exc:
        return {"started": False, "error": str(exc)}
    if log_path.is_relative_to(ROOT_DIR):  # no local paths in API responses
        log_path = log_path.relative_to(ROOT_DIR)
    return {"started": True, "log": log_path.as_posix()}


def main():
    """Entry point for the API (after profile changes)."""
    from dotenv import load_dotenv
    load_dotenv(ROOT_DIR / ".env")  # ML_AUTO_RUN lives in the root .env
    print(json.dumps({"ml_run": trigger(start_ml_run)}))


if __name__ == "__main__":
    main()
