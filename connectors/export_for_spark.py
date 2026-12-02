"""Export a consistent snapshot of all profiles for the Spark pipeline.

  python3 connectors/export_for_spark.py
  python3 connectors/export_for_spark.py --out datasets/export/profiles.json

Output format:
  {
    "metadata": {"format_version": 1, "data_revision": 3,
                 "exported_at": "2026-11-30T16:00:00Z", "profile_count": 478},
    "profiles": [ { 16 common fields ..., "canonical_terms": {...} }, ... ]
  }

* The 16 common fields have exactly the names of PROFILE_SCHEMA in
  spark/data_loader.py. Arrays are always lists (possibly empty).
* `canonical_terms` is an EXTRA field (ignored by loaders that do not list
  it): the same four lists, but only terms with is_canonical = 1. Unknown
  terms stay in the normal lists and are left out here, so matchmaking can
  ignore them as agreed.
* profiles, terms and data_revision are read in ONE consistent-snapshot
  transaction, so they always belong together.
* The file is written to a temporary name and renamed at the end, so a
  reader never sees a half-written file.
"""
import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:  # allow `python3 connectors/export_for_spark.py`
    sys.path.insert(0, str(ROOT_DIR))

from connectors.repository import ROLE_TABLES  # noqa: E402

DEFAULT_OUT = ROOT_DIR / "datasets" / "export" / "profiles.json"
FORMAT_VERSION = 1

PROFILE_FIELDS = (
    "id", "external_id", "name", "type", "description", "category",
    "skills", "services", "products", "needs", "location", "source_id",
    "source", "source_url", "profile_url", "updated_at",
)


def _iso(value):
    return value.strftime("%Y-%m-%dT%H:%M:%SZ") if value else None


def build_export(conn):
    """Read everything in one consistent snapshot and return the export dict."""
    if conn.in_transaction:
        conn.commit()
    conn.start_transaction(consistent_snapshot=True)
    cur = conn.cursor()
    try:
        cur.execute("SELECT data_revision FROM ml_state WHERE id = 1")
        data_revision = cur.fetchone()[0]

        cur.execute(
            "SELECT p.id, p.external_id, p.name, p.type, p.description, "
            "p.category, p.location, p.profile_url, p.updated_at, "
            "s.source_id, s.name, s.source_url "
            "FROM profiles p JOIN sources s ON s.source_id = p.source_id "
            "ORDER BY p.id")
        profiles = {}
        for (pid, ext, name, ptype, desc, cat, loc, url, updated,
             sid, sname, surl) in cur.fetchall():
            profiles[pid] = {
                "id": pid, "external_id": ext, "name": name, "type": ptype,
                "description": desc, "category": cat,
                "skills": [], "services": [], "products": [], "needs": [],
                "location": loc, "source_id": sid, "source": sname,
                "source_url": surl, "profile_url": url, "updated_at": _iso(updated),
                "canonical_terms": {role: [] for role in ROLE_TABLES},
            }

        for role, table in ROLE_TABLES.items():
            cur.execute(
                f"SELECT x.profile_id, t.name, t.is_canonical FROM {table} x "
                "JOIN terms t ON t.term_id = x.term_id "
                "ORDER BY x.profile_id, t.name")
            for profile_id, term, is_canonical in cur.fetchall():
                profile = profiles.get(profile_id)
                if profile is None:
                    continue
                profile[role].append(term)
                if is_canonical:
                    profile["canonical_terms"][role].append(term)
    finally:
        cur.close()
        conn.commit()  # ends the read-only snapshot transaction

    return {
        "metadata": {
            "format_version": FORMAT_VERSION,
            "data_revision": data_revision,
            "exported_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "profile_count": len(profiles),
        },
        "profiles": list(profiles.values()),
    }


def write_export(conn, out_path=DEFAULT_OUT):
    """Build the snapshot and write it atomically. Returns the metadata."""
    export = build_export(conn)
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name(out.name + ".tmp")
    tmp.write_text(json.dumps(export, ensure_ascii=False, indent=2) + "\n",
                   encoding="utf-8")
    os.replace(tmp, out)
    return export["metadata"]


def main():
    parser = argparse.ArgumentParser(description="Export profiles for Spark.")
    parser.add_argument("--out", default=str(DEFAULT_OUT))
    args = parser.parse_args()

    from connectors.database_connection import get_connection
    conn = get_connection()
    try:
        metadata = write_export(conn, args.out)
    finally:
        conn.close()
    print(json.dumps({"out": str(args.out), **metadata}, indent=2))


if __name__ == "__main__":
    main()
