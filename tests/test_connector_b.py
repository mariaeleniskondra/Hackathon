"""Connector B without a database: CSV reading, mapping, normalization, validation."""
import csv
import json
from pathlib import Path

import pytest

from connectors.connector_b import load_records, prepare_record
from connectors.repository import compute_content_hash
from connectors.validator import validate_profile

DATASETS = Path(__file__).resolve().parents[1] / "datasets"
SAMPLE = DATASETS / "platform_b_sample.csv"


def _raw(**over):
    base = {
        "freelancer_id": "FR001", "full_name": "Anna Demo",
        "profile_kind": "Freelancer", "profession": "Designer",
        "skills": "figma design; PHOTOSHOP", "services": "ux design",
        "products": "Icon Pack", "needs": "web dev ;  online marketing",
        "city": "Patra", "description": "Freelance designer.",
        "profile_url": "https://platform-b.example/u/FR001",
        "updated_at": "2026-11-20T10:00:00Z",
    }
    base.update(over)
    return base


def test_mapping_and_normalization():
    profile, terms = prepare_record(_raw())
    assert profile["external_id"] == "FR001"
    assert profile["name"] == "Anna Demo"
    assert profile["type"] == "Freelancer"
    assert profile["category"] == "Design"
    assert profile["location"] == "Patras"
    assert profile["skills"] == ["Figma", "Photoshop"]
    assert profile["services"] == ["UX/UI Design"]
    assert profile["products"] == ["Icon Pack"]
    assert profile["needs"] == ["Digital Marketing", "Web Development"]
    assert profile["source"] == "Platform B"
    assert terms["needs"][0].is_canonical is True
    assert validate_profile(profile) == (True, [])


@pytest.mark.parametrize("kind, expected", [
    ("Freelancer", "Freelancer"), ("freelancer", "Freelancer"),
    ("Young Entrepreneur", "Young Entrepreneur"),
    ("young entrepreneur", "Young Entrepreneur"), ("startup", "Young Entrepreneur"),
])
def test_profile_kind_variants(kind, expected):
    profile, _ = prepare_record(_raw(profile_kind=kind))
    assert profile["type"] == expected


@pytest.mark.parametrize("profession, category", [
    ("Software Developer", "Technology"), ("data analyst", "Data & Analytics"),
    ("MARKETING SPECIALIST", "Marketing"), ("Designer", "Design"),
    ("Business Consultant", "Business Services"),
    ("Beekeeper", "Beekeeper"), ("", None),
])
def test_profession_is_mapped_to_platform_a_category(profession, category):
    profile, _ = prepare_record(_raw(profession=profession))
    assert profile["category"] == category

def test_missing_url_is_built_from_id():
    profile, _ = prepare_record(_raw(profile_url=""))
    assert profile["profile_url"] == "https://platform-b.example/u/FR001"


def test_empty_lists_and_description():
    profile, _ = prepare_record(_raw(needs="", products="", description="  "))
    assert profile["needs"] == [] and profile["products"] == []
    assert profile["description"] is None
    assert validate_profile(profile)[0]


def test_unknown_term_is_kept_but_not_canonical():
    _, terms = prepare_record(_raw(skills="Quantum Knitting"))
    assert terms["skills"][0].name == "Quantum Knitting"
    assert terms["skills"][0].is_canonical is False


@pytest.mark.parametrize("over", [
    {"full_name": ""}, {"full_name": "   "}, {"freelancer_id": ""},
    {"profile_kind": "robot"}, {"profile_kind": ""},
    {"updated_at": "yesterday"}, {"updated_at": "31/13/2026"},
])
def test_bad_rows_are_rejected(over):
    profile, _ = prepare_record(_raw(**over))
    ok, errors = validate_profile(profile)
    assert not ok and errors


def test_same_content_gives_same_hash():
    a, _ = prepare_record(_raw(skills="Figma; Photoshop"))
    b, _ = prepare_record(_raw(skills="  PHOTOSHOP ;figma design"))
    assert compute_content_hash(a) == compute_content_hash(b)


def test_csv_missing_column_is_an_error(tmp_path):
    bad = tmp_path / "bad.csv"
    bad.write_text("freelancer_id,full_name\nFR001,Anna\n", encoding="utf-8")
    with pytest.raises(ValueError, match="profile_kind"):
        load_records(bad)


def test_csv_saved_by_excel_is_read(tmp_path):
    path = tmp_path / "excel.csv"
    with path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(_raw()))
        writer.writeheader()
        writer.writerow(_raw())
    rows = load_records(path)
    assert rows[0]["freelancer_id"] == "FR001"


def test_sample_file_rejects_exactly_the_expected_rows():
    meta = json.loads(SAMPLE.with_suffix(".meta.json").read_text(encoding="utf-8"))
    rows = load_records(SAMPLE)
    rejected = sum(1 for r in rows if not validate_profile(prepare_record(r)[0])[0])
    assert len(rows) == meta["count"]
    assert rejected == meta["expected_rejected"]
