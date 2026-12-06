"""Connector A: Platform A (JSON, SMEs).

Maps Platform A's own field names to the common profile, then hands the
records to the shared importer in repository.py.

  company_id        -> external_id        offered_services  -> services
  company_name      -> name               required_services -> needs
  industry          -> category           expertise         -> skills
  about             -> description        city              -> location
  last_modified     -> updated_at         (all records are type SME)

Run:  python3 connectors/connector_a.py --file datasets/platform_a.json --mode full
"""
import argparse
import json
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:  # allow `python3 connectors/connector_a.py`
    sys.path.insert(0, str(ROOT_DIR))

from connectors.normalizer import (  # noqa: E402
    clean_text, normalize_location, normalize_term_list, normalize_type)
from connectors.http_source import fetch_records  # noqa: E402
from connectors.repository import import_records  # noqa: E402

SOURCE_NAME = "Platform A"
SOURCE_URL = "https://platform-a.example"
DEFAULT_FILE = ROOT_DIR / "datasets" / "platform_a.json"


def prepare_record(raw):
    """Raw Platform A record -> (profile, terms). No database access.
    Raises ValueError if the record is not an object."""
    if not isinstance(raw, dict):
        raise ValueError("record is not an object")

    external_id = clean_text(raw.get("company_id"))
    terms = {
        "skills": normalize_term_list(raw.get("expertise")),
        "services": normalize_term_list(raw.get("offered_services")),
        "products": [],
        "needs": normalize_term_list(raw.get("required_services")),
    }
    profile = {
        "external_id": external_id,
        "name": clean_text(raw.get("company_name")),
        "type": normalize_type("SME"),
        "description": clean_text(raw.get("about")) or None,
        "category": clean_text(raw.get("industry")) or None,
        "location": normalize_location(raw.get("city")),
        "source": SOURCE_NAME,
        "source_url": SOURCE_URL,
        "profile_url": (f"{SOURCE_URL}/profile/{external_id}" if external_id else None),
        "updated_at": clean_text(raw.get("last_modified")) or None,
    }
    for role, role_terms in terms.items():
        profile[role] = [t.name for t in role_terms]
    return profile, terms


def load_records(path):
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise ValueError("Platform A file must contain a JSON list")
    return data


def run(conn, path=DEFAULT_FILE, mode="incremental", rejected_path=None,
        url=None, since=None):
    """Import from the source's REST API when `url` is given, else from the file."""
    records = fetch_records(url, since=since) if url else load_records(path)
    return import_records(conn, SOURCE_NAME, records, prepare_record,
                          mode=mode, rejected_path=rejected_path)


def main():
    parser = argparse.ArgumentParser(description="Import Platform A data.")
    parser.add_argument("--file", default=str(DEFAULT_FILE))
    parser.add_argument("--url", help="read the source's REST API instead of the file")
    parser.add_argument("--updated-since", help="with --url: only records changed since this ISO 8601 time")
    parser.add_argument("--mode", choices=("full", "incremental"), default="full")
    args = parser.parse_args()

    from connectors.database_connection import get_connection
    conn = get_connection()
    try:
        stats = run(conn, args.file, args.mode, url=args.url, since=args.updated_since)
    finally:
        conn.close()
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
