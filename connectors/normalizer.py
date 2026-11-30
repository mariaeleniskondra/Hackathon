"""Text / term / type / location normalization shared by all connectors.

Everything that enters the database goes through these functions, so
Connector A, Connector B and the CRUD API agree on canonical values.
"""
import csv
import json
import os
import re
from collections import namedtuple
from functools import lru_cache
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
TAXONOMY_PATH = ROOT_DIR / "datasets" / "taxonomy.json"
UNMAPPED_LOG = ROOT_DIR / "logs" / "unmapped_terms.csv"

# Agreed list separators for string inputs (CSV cells etc.).
DEFAULT_SEPARATORS = (";", "|")

VALID_TYPES = ("SME", "Young Entrepreneur", "Freelancer")

NormalizedTerm = namedtuple("NormalizedTerm", ["name", "is_canonical"])

_TYPE_ALIASES = {
    "sme": "SME",
    "small business": "SME",
    "small and medium enterprise": "SME",
    "small and medium sized enterprise": "SME",
    "company": "SME",
    "young entrepreneur": "Young Entrepreneur",
    "young entrepreneurs": "Young Entrepreneur",
    "entrepreneur": "Young Entrepreneur",
    "startup": "Young Entrepreneur",
    "freelancer": "Freelancer",
    "freelance": "Freelancer",
    "freelancers": "Freelancer",
    "self employed": "Freelancer",
    "independent": "Freelancer",
}

_LOCATION_ALIASES = {
    "patra": "Patras",
    "patras": "Patras",
    "πάτρα": "Patras",
    "πατρα": "Patras",
    "athina": "Athens",
    "athens": "Athens",
    "αθήνα": "Athens",
    "αθηνα": "Athens",
    "thessaloniki": "Thessaloniki",
    "salonica": "Thessaloniki",
    "thessalonica": "Thessaloniki",
    "θεσσαλονίκη": "Thessaloniki",
    "θεσσαλονικη": "Thessaloniki",
}

_logged_unmapped = set()


def clean_text(value):
    """Trim and collapse repeated whitespace. None -> empty string."""
    if value is None:
        return ""
    return re.sub(r"\s+", " ", str(value)).strip()


def split_list(value, separators=DEFAULT_SEPARATORS):
    """Turn a list or a separated string into a list of cleaned,
    non-empty strings (order kept). None -> []."""
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        items = [clean_text(v) for v in value]
    else:
        pattern = "[" + re.escape("".join(separators)) + "]"
        items = [clean_text(part) for part in re.split(pattern, str(value))]
    return [item for item in items if item]


@lru_cache(maxsize=1)
def _load_term_map(path=str(TAXONOMY_PATH)):
    """casefolded canonical name / synonym -> canonical name."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    mapping = {}
    for term in data["terms"]:
        canonical = term["canonical"]
        mapping[canonical.casefold()] = canonical
        for synonym in term.get("synonyms", []):
            mapping.setdefault(synonym.casefold(), canonical)
    return mapping


def log_unmapped_term(term, log_path=None):
    """Append an unknown term to logs/unmapped_terms.csv (once per run)."""
    path = Path(log_path or os.getenv("UNMAPPED_LOG") or UNMAPPED_LOG)
    key = (str(path), term.casefold())
    if key in _logged_unmapped:
        return
    _logged_unmapped.add(key)
    path.parent.mkdir(parents=True, exist_ok=True)
    new_file = not path.exists()
    with path.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        if new_file:
            writer.writerow(["term"])
        writer.writerow([term])


def normalize_term(raw, log=True):
    """Map a raw term to its canonical form.

    Returns NormalizedTerm(name, is_canonical); None for empty input.
    Unknown terms keep their cleaned text with is_canonical=False and are
    logged: they are stored but excluded from matchmaking."""
    text = clean_text(raw)
    if not text:
        return None
    canonical = _load_term_map().get(text.casefold())
    if canonical:
        return NormalizedTerm(canonical, True)
    if log:
        log_unmapped_term(text)
    return NormalizedTerm(text, False)


def normalize_term_list(values, separators=DEFAULT_SEPARATORS, log=True):
    """Split, normalize and de-duplicate (case-insensitive) a list of terms.
    Result is sorted by name, so equal profiles give equal lists/hashes."""
    seen = {}
    for item in split_list(values, separators):
        term = normalize_term(item, log=log)
        if term and term.name.casefold() not in seen:
            seen[term.name.casefold()] = term
    return sorted(seen.values(), key=lambda t: t.name.casefold())


def normalize_type(value):
    """Return one of the three exact types, or None if unrecognised."""
    text = re.sub(r"[_\-]+", " ", clean_text(value)).casefold()
    return _TYPE_ALIASES.get(text)


def normalize_location(value):
    """Canonical city name (e.g. Patra -> Patras). Empty -> None."""
    text = clean_text(value)
    if not text:
        return None
    known = _LOCATION_ALIASES.get(text.casefold())
    if known:
        return known
    if text.islower() or text.isupper():
        return text.title()
    return text
