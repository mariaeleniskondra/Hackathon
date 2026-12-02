"""Connector A without a database: mapping, normalization, validation."""
import json
from pathlib import Path

import pytest

from connectors.connector_a import prepare_record
from connectors.repository import compute_content_hash
from connectors.validator import validate_profile

DATASETS = Path(__file__).resolve().parents[1] / "datasets"


def _raw(**over):
    base = {
        "company_id": "SME001", "company_name": "Cosmos Labs",
        "industry": "Technology", "expertise": ["python programming"],
        "offered_services": ["web dev"], "required_services": ["online marketing"],
        "city": "Patra", "about": "We build things.",
        "last_modified": "2026-11-20T10:00:00Z",
    }
    base.update(over)
    return base


def test_mapping_and_normalization():
    profile, terms = prepare_record(_raw())
    assert profile["external_id"] == "SME001"
    assert profile["name"] == "Cosmos Labs"
    assert profile["type"] == "SME"
    assert profile["category"] == "Technology"
    assert profile["location"] == "Patras"
    assert profile["skills"] == ["Python"]
    assert profile["services"] == ["Web Development"]
    assert profile["needs"] == ["Digital Marketing"]
    assert profile["products"] == []
    assert profile["profile_url"] == "https://platform-a.example/profile/SME001"
    assert terms["skills"][0].is_canonical is True
    assert validate_profile(profile) == (True, [])


def test_messy_record_is_fixed():
    profile, _ = prepare_record(_raw(
        company_name="  COSMOS   LABS ", offered_services="WEB DEV; web development",
        city="  athina "))
    assert profile["name"] == "COSMOS LABS"
    assert profile["services"] == ["Web Development"]
    assert profile["location"] == "Athens"
    assert validate_profile(profile)[0]


def test_unknown_term_is_kept_but_not_canonical():
    _, terms = prepare_record(_raw(expertise=["Quantum Knitting"]))
    assert terms["skills"][0].name == "Quantum Knitting"
    assert terms["skills"][0].is_canonical is False


@pytest.mark.parametrize("over", [
    {"company_name": None}, {"company_name": ""}, {"company_id": None},
    {"company_id": ""}, {"last_modified": "yesterday"}, {"last_modified": "31/13/2026"},
])
def test_bad_records_are_rejected(over):
    profile, _ = prepare_record(_raw(**over))
    ok, errors = validate_profile(profile)
    assert not ok and errors


def test_non_object_record_raises():
    with pytest.raises(ValueError):
        prepare_record("not a dict")


@pytest.mark.parametrize("name", ["platform_a_sample", "platform_a"])
def test_rejections_match_generator_manifest(name):
    records = json.loads((DATASETS / f"{name}.json").read_text(encoding="utf-8"))
    meta = json.loads((DATASETS / f"{name}.meta.json").read_text(encoding="utf-8"))
    rejected = sum(1 for r in records if not validate_profile(prepare_record(r)[0])[0])
    assert rejected == meta["expected_rejected"]


def test_hash_is_stable_and_content_based():
    profile, _ = prepare_record(_raw())
    same, _ = prepare_record(_raw(last_modified="2026-11-25T10:00:00Z"))
    other, _ = prepare_record(_raw(about="Something else."))
    assert compute_content_hash(profile) == compute_content_hash(same)
    assert compute_content_hash(profile) != compute_content_hash(other)
    assert len(compute_content_hash(profile)) == 64


def test_hash_ignores_list_order_and_duplicates():
    a, _ = prepare_record(_raw(expertise=["Python", "React"]))
    b, _ = prepare_record(_raw(expertise=["react", "PYTHON", "python"]))
    assert compute_content_hash(a) == compute_content_hash(b)
