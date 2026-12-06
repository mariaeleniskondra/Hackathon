"""One entry point for synchronising a source into the database.

  python3 connectors/sync.py --source platform_a --mode full
  python3 connectors/sync.py --source platform_a --mode incremental

Prints a JSON result and exits with:
  0  success or partial (the import finished; see status / counters)
  1  failed
  3  another sync is already running
(argparse itself exits with 2 for an unknown source or mode)

Only sources registered in SOURCES can run (allowlist).

Input: --file reads that file. Without it, the source's REST API is used when
PLATFORM_A_API_URL / PLATFORM_B_API_URL is set (see docs/mock_sources_api.md),
otherwise the default dataset file.
"""
import argparse
import json
import os
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:  # allow `python3 connectors/sync.py`
    sys.path.insert(0, str(ROOT_DIR))

from connectors import connector_a, connector_b # noqa: E402
from connectors.ml_trigger import trigger_after_sync  # noqa: E402
from connectors.repository import MODES, get_source_id  # noqa: E402

# source key -> display name in `sources` table and the function that runs it.
# run(conn, path, mode, rejected_path) -> stats dict
SOURCES = {
    "platform_a": {
        "name": connector_a.SOURCE_NAME,
        "run": connector_a.run,
        "default_file": connector_a.DEFAULT_FILE,
        "url_env": "PLATFORM_A_API_URL",
    },
    "platform_b": {
        "name": connector_b.SOURCE_NAME,
        "run": connector_b.run,
        "default_file": connector_b.DEFAULT_FILE,
        "url_env": "PLATFORM_B_API_URL",
    },
}

LOCK_NAME = "smart_helix_sync"


def resolve_input(source, path=None, environ=None):
    """Where a source is read from: --file wins, then the source's REST API
    (environment variable `url_env`, e.g. PLATFORM_A_API_URL), then the
    default file. Returns {"path": ...} or {"url": ...}."""
    if path:
        return {"path": path}
    url = (os.environ if environ is None else environ).get(source["url_env"], "").strip()
    if url:
        return {"url": url}
    return {"path": source["default_file"]}
EXIT_OK, EXIT_FAILED, EXIT_BUSY = 0, 1, 3


def _final_status(stats):
    succeeded = stats["inserted"] + stats["updated"] + stats["skipped"]
    if stats["failed"] and not succeeded:
        return "failed"
    return "partial" if stats["failed"] else "success"


def run_sync(conn, source_key, mode, path=None):
    """Run one sync and record it in sync_logs. Never raises for import
    problems: the outcome is returned (and stored) as status + exit_code."""
    if source_key not in SOURCES:
        raise ValueError(f"unknown source {source_key!r}; allowed: {sorted(SOURCES)}")
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}")
    source = SOURCES[source_key]

    cur = conn.cursor(buffered=True)
    # Session-level lock: only one sync per database, and it is released
    # automatically if the process dies.
    cur.execute("SELECT GET_LOCK(%s, 0)", (LOCK_NAME,))
    if cur.fetchone()[0] != 1:
        cur.close()
        return {"status": "busy", "exit_code": EXIT_BUSY,
                "error": "another sync is already running"}

    log_id = None
    try:
        # We hold the lock, so any row still 'running' belongs to a dead process.
        cur.execute(
            "UPDATE sync_logs SET status = 'failed', finished_at = UTC_TIMESTAMP(), "
            "error_summary = 'interrupted: process ended before finishing' "
            "WHERE status = 'running'")
        source_id = get_source_id(cur, source["name"])
        cur.execute(
            "INSERT INTO sync_logs (source_id, mode, status, started_at) "
            "VALUES (%s, %s, 'running', UTC_TIMESTAMP())", (source_id, mode))
        log_id = cur.lastrowid
        conn.commit()  # visible to the API while the sync runs

        stats, error, saved = None, None, None
        try:
            inp = resolve_input(source, path)
            if "url" in inp:
                stats = source["run"](conn, None, mode, url=inp["url"])
            else:
                stats = source["run"](conn, inp["path"], mode)
        except Exception as exc:  # whole import failed (file missing, DB down ...)
            saved = getattr(exc, "committed_stats", None)
            error = f"{type(exc).__name__}: {exc}"
            conn.rollback()

        if error:
            # Batches committed before the failure stay saved: report them.
            status = "failed"
            counters = saved or {"inserted": 0, "updated": 0,
                                 "skipped": 0, "failed": 0}
            summary = error
            if counters["inserted"] or counters["updated"]:
                summary = (f"{counters['inserted']} inserted and "
                           f"{counters['updated']} updated were committed "
                           f"before the failure. {error}")
            summary = summary[:2000]
        else:
            status = _final_status(stats)
            counters = stats
            summary = None
            if stats["failed"]:
                summary = (f"{stats['failed']} record(s) rejected"
                           + (f"; details in {stats['rejected_path']}"
                              if stats.get("rejected_path") else ""))

        cur.execute(
            "UPDATE sync_logs SET status = %s, inserted = %s, updated = %s, "
            "skipped = %s, failed = %s, finished_at = UTC_TIMESTAMP(), "
            "error_summary = %s WHERE id = %s",
            (status, counters["inserted"], counters["updated"],
             counters["skipped"], counters["failed"], summary, log_id))
        conn.commit()

        result = {"status": status, "log_id": log_id, "mode": mode,
                  "source": source["name"], "inserted": counters["inserted"],
                  "updated": counters["updated"], "skipped": counters["skipped"],
                  "failed": counters["failed"],
                  "exit_code": EXIT_FAILED if status == "failed" else EXIT_OK}
        if summary:
            result["error_summary"] = summary
        return result
    finally:
        cur.execute("SELECT RELEASE_LOCK(%s)", (LOCK_NAME,))
        cur.fetchone()
        cur.close()


def main():
    parser = argparse.ArgumentParser(description="Synchronise a data source.")
    parser.add_argument("--source", required=True, choices=sorted(SOURCES))
    parser.add_argument("--mode", required=True, choices=MODES)
    parser.add_argument("--file", help="override the source file (testing)")
    args = parser.parse_args()

    from connectors.database_connection import get_connection
    conn = get_connection()
    try:
        result = run_sync(conn, args.source, args.mode, args.file)
    finally:
        conn.close()
    ml_run = trigger_after_sync(result)  # after the sync lock is released
    if ml_run:
        result["ml_run"] = ml_run
    print(json.dumps(result, indent=2, default=str))
    sys.exit(result["exit_code"])


if __name__ == "__main__":
    main()
