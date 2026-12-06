"""Connector B: Platform B (CSV, Freelancers and Young Entrepreneurs).

Maps Platform B's own column names to the common profile, then hands the
records to the shared importer in repository.py (same upsert as Connector A).

  freelancer_id -> external_id     skills    -> skills
  full_name     -> name            services  -> services
  profile_kind  -> type            products  -> products
  profession    -> category        needs     -> needs
  description   -> description     city      -> location
  profile_url   -> profile_url     updated_at-> updated_at

List cells are separated by ";". Rows with an unknown profile_kind are
rejected by the validator (type is required).

Run:  python connectors/connector_b.py --file datasets/platform_b.csv --mode full
"""
import argparse
import csv
import json
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:  # allow `python connectors/connector_b.py`
    sys.path.insert(0, str(ROOT_DIR))

from connectors.normalizer import (  # noqa: E402
    clean_text, normalize_location, normalize_term_list, normalize_type)
from connectors.http_source import fetch_records  # noqa: E402
from connectors.repository import import_records  # noqa: E402

SOURCE_NAME = "Platform B"
SOURCE_URL = "https://platform-b.example"
DEFAULT_FILE = ROOT_DIR / "datasets" / "platform_b.csv"
REQUIRED_COLUMNS = {"freelancer_id", "full_name", "profile_kind"}

# Profession (Platform B) -> category name used by Platform A.
# Matched case-insensitively; an unknown profession is kept as it is.
PROFESSION_TO_CATEGORY = {
    "software developer": "Technology",
    "data analyst": "Data & Analytics",
    "marketing specialist": "Marketing",
    "designer": "Design",
    "business consultant": "Business Services",
}


def map_category(profession):
    text = clean_text(profession)
    if not text:
        return None
    return PROFESSION_TO_CATEGORY.get(text.casefold(), text)


def prepare_record(raw):
    """Raw Platform B row (dict of strings) -> (profile, terms). No database access."""
    if not isinstance(raw, dict):
        raise ValueError("record is not an object")

    external_id = clean_text(raw.get("freelancer_id"))
    terms = {
        "skills": normalize_term_list(raw.get("skills")),
        "services": normalize_term_list(raw.get("services")),
        "products": normalize_term_list(raw.get("products"), log=False),
        "needs": normalize_term_list(raw.get("needs")),
    }
    profile_url = clean_text(raw.get("profile_url"))
    if not profile_url and external_id:
        profile_url = f"{SOURCE_URL}/u/{external_id}"

    profile = {
        "external_id": external_id,
        "name": clean_text(raw.get("full_name")),
        "type": normalize_type(raw.get("profile_kind")),
        "description": clean_text(raw.get("description")) or None,
        "category": map_category(raw.get("profession")),
        "location": normalize_location(raw.get("city")),
        "source": SOURCE_NAME,
        "source_url": SOURCE_URL,
        "profile_url": profile_url or None,
        "updated_at": clean_text(raw.get("updated_at")) or None,
    }
    for role, role_terms in terms.items():
        profile[role] = [t.name for t in role_terms]
    return profile, terms


def load_records(path):
    """Read the CSV into a list of dicts. utf-8-sig also accepts files saved by Excel."""
    with Path(path).open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        missing = REQUIRED_COLUMNS - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"Platform B CSV is missing columns: {sorted(missing)}")
        return list(reader)


def run(conn, path=DEFAULT_FILE, mode="incremental", rejected_path=None,
        url=None, since=None):
    """Import from the source's REST API when `url` is given, else from the file."""
    records = fetch_records(url, since=since) if url else load_records(path)
    return import_records(conn, SOURCE_NAME, records, prepare_record,
                          mode=mode, rejected_path=rejected_path)


def main():
    parser = argparse.ArgumentParser(description="Import Platform B data.")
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