"""Shared persistence layer for all connectors (A, B, CRUD).

One upsert, one hash, one import loop, so every source behaves the same.

A connector only supplies `prepare(raw) -> (profile, terms)`:
  profile : dict with the common profile fields (no source_id needed)
  terms   : {"skills": [NormalizedTerm], "services": [...],
             "products": [...], "needs": [...]}
"""
import hashlib
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from connectors.validator import validate_profile

ROOT_DIR = Path(__file__).resolve().parents[1]
REJECTED_DIR = ROOT_DIR / "logs" / "rejected"

# Table names are a fixed whitelist (never user input).
ROLE_TABLES = {
    "skills": "profile_skills",
    "services": "profile_services",
    "products": "profile_products",
    "needs": "profile_needs",
}
MODES = ("full", "incremental")


def parse_iso(value):
    """ISO 8601 string -> naive UTC datetime (what MySQL DATETIME stores).
    Empty or None -> None."""
    if not value:
        return None
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


def compute_content_hash(profile):
    """SHA-256 of the canonical JSON of the profile content.

    Sorted keys, sorted unique term lists. Insert timestamps and the
    source's own updated_at are NOT part of the hash: it describes content."""
    payload = {
        "name": profile.get("name"),
        "type": profile.get("type"),
        "description": profile.get("description"),
        "category": profile.get("category"),
        "location": profile.get("location"),
        "profile_url": profile.get("profile_url"),
    }
    for role in ROLE_TABLES:
        payload[role] = sorted(set(profile.get(role) or []), key=str.casefold)
    text = json.dumps(payload, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def get_source_id(cur, source_name):
    cur.execute("SELECT source_id FROM sources WHERE name = %s", (source_name,))
    row = cur.fetchone()
    if row is None:
        raise LookupError(f"Unknown source {source_name!r}. Did you run seed.sql?")
    return row[0]


def get_term_id(cur, name, is_canonical):
    """Id of a term, creating it if needed. An existing term keeps its
    is_canonical flag."""
    cur.execute(
        "INSERT INTO terms (name, is_canonical) VALUES (%s, %s) "
        "ON DUPLICATE KEY UPDATE term_id = LAST_INSERT_ID(term_id)",
        (name, 1 if is_canonical else 0),
    )
    return cur.lastrowid


def replace_terms(cur, profile_id, terms):
    for role, table in ROLE_TABLES.items():
        cur.execute(f"DELETE FROM {table} WHERE profile_id = %s", (profile_id,))
        for term in terms.get(role, []):
            term_id = get_term_id(cur, term.name, term.is_canonical)
            cur.execute(
                f"INSERT IGNORE INTO {table} (profile_id, term_id) VALUES (%s, %s)",
                (profile_id, term_id),
            )


def upsert_profile(cur, profile, terms, mode="incremental"):
    """Insert or update one profile (+ its terms). Returns
    'inserted', 'updated' or 'skipped'. The caller owns the transaction.

    - same content hash            -> skipped (no real change, both modes)
    - incremental + older source
      timestamp than stored        -> skipped (never overwrite newer data)
    - full                         -> source wins, timestamp rule ignored
    """
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}")

    source_id = profile["source_id"]
    external_id = profile["external_id"]
    new_hash = compute_content_hash(profile)
    incoming_updated = parse_iso(profile.get("updated_at"))

    cur.execute(
        "SELECT id, content_hash, updated_at FROM profiles "
        "WHERE source_id = %s AND external_id = %s",
        (source_id, external_id),
    )
    row = cur.fetchone()

    fields = (
        profile["name"], profile["type"], profile.get("description"),
        profile.get("category"), profile.get("location"),
        profile.get("profile_url"), new_hash, incoming_updated,
    )

    if row is None:
        cur.execute(
            "INSERT INTO profiles (source_id, external_id, name, type, "
            "description, category, location, profile_url, content_hash, "
            "updated_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (source_id, external_id) + fields,
        )
        replace_terms(cur, cur.lastrowid, terms)
        return "inserted"

    profile_id, old_hash, old_updated = row
    if old_hash == new_hash:
        return "skipped"
    if (mode == "incremental" and incoming_updated and old_updated
            and incoming_updated < old_updated):
        return "skipped"

    cur.execute(
        "UPDATE profiles SET name = %s, type = %s, description = %s, "
        "category = %s, location = %s, profile_url = %s, content_hash = %s, "
        "updated_at = %s WHERE id = %s",
        fields + (profile_id,),
    )
    replace_terms(cur, profile_id, terms)
    return "updated"


def bump_data_revision(cur):
    cur.execute("UPDATE ml_state SET data_revision = data_revision + 1 WHERE id = 1")


class _RejectedWriter:
    """Writes rejected records (with the reason) to a JSONL file, lazily."""

    def __init__(self, path, source_name):
        self.path = Path(path) if path else None
        self.source_name = source_name
        self.count = 0
        self._handle = None

    def write(self, index, raw, errors):
        if self._handle is None:
            if self.path is None:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                slug = self.source_name.lower().replace(" ", "_")
                self.path = REJECTED_DIR / f"{slug}_{stamp}.jsonl"
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._handle = self.path.open("a", encoding="utf-8")
        entry = {"index": index, "source": self.source_name,
                 "errors": errors, "record": raw}
        self._handle.write(json.dumps(entry, ensure_ascii=False, default=str) + "\n")
        self.count += 1

    def close(self):
        if self._handle:
            self._handle.close()


def import_records(conn, source_name, raw_records, prepare,
                   mode="incremental", rejected_path=None, batch_size=100):
    """Import raw records from one source.

    One transaction per batch, one savepoint per record: a bad record is
    rolled back and written to the rejected file, the import continues.
    Every batch that changes data raises data_revision in the SAME
    transaction, so saved profiles and the revision cannot disagree, even if
    the import dies half-way.
    Returns a dict of counters. If the import itself fails, the exception is
    re-raised with `committed_stats`: the counters of what was already saved."""
    if mode not in MODES:
        raise ValueError(f"mode must be one of {MODES}")

    cur = conn.cursor(buffered=True)
    rejected = _RejectedWriter(rejected_path, source_name)
    stats = {"total": 0, "inserted": 0, "updated": 0, "skipped": 0, "failed": 0}
    committed = dict(stats)

    def commit_batch():
        written = stats["inserted"] + stats["updated"]
        if written > committed["inserted"] + committed["updated"]:
            bump_data_revision(cur)
        conn.commit()
        committed.update(stats)

    try:
        source_id = get_source_id(cur, source_name)

        for index, raw in enumerate(raw_records):
            # Checked before the record, so a rejected one cannot skip it.
            if index and index % batch_size == 0:
                commit_batch()
            stats["total"] += 1

            try:
                profile, terms = prepare(raw)
                profile["source_id"] = source_id
                ok, errors = validate_profile(profile)
            except Exception as exc:  # unreadable record
                ok, errors = False, [f"could not read record: {exc}"]
            if not ok:
                stats["failed"] += 1
                rejected.write(index, raw, errors)
                continue

            cur.execute("SAVEPOINT record_sp")
            try:
                result = upsert_profile(cur, profile, terms, mode)
                cur.execute("RELEASE SAVEPOINT record_sp")
                stats[result] += 1
            except Exception as exc:
                cur.execute("ROLLBACK TO SAVEPOINT record_sp")
                stats["failed"] += 1
                rejected.write(index, raw, [f"database error: {exc}"])

        commit_batch()
    except Exception as exc:
        exc.committed_stats = dict(committed)
        try:
            conn.rollback()
        except Exception:  # connection already lost: keep the original error
            logging.getLogger(__name__).warning("rollback failed", exc_info=True)
        raise
    finally:
        rejected.close()
        cur.close()

    stats["rejected_path"] = str(rejected.path) if rejected.count else None
    return stats
