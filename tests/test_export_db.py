"""export_for_spark.py against a throw-away MySQL database (skipped without MySQL)."""
import copy
import json
from pathlib import Path

import pytest

from connectors.connector_a import prepare_record
from connectors.export_for_spark import PROFILE_FIELDS, write_export
from connectors.repository import import_records
from connectors.validator import validate_profile

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "datasets" / "platform_a_sample.json"


@pytest.fixture(autouse=True)
def clean(conn):
    cur = conn.cursor()
    cur.execute("DELETE FROM profiles")
    cur.execute("UPDATE ml_state SET data_revision = 0 WHERE id = 1")
    conn.commit()
    cur.close()


def _import(conn, records, tmp_path):
    return import_records(conn, "Platform A", records, prepare_record,
                          mode="full", rejected_path=tmp_path / "rej.jsonl")


def _records():
    return json.loads(SAMPLE.read_text(encoding="utf-8"))


def _export(conn, tmp_path):
    out = tmp_path / "profiles.json"
    write_export(conn, out)
    return json.loads(out.read_text(encoding="utf-8")), out


def test_export_structure_and_fields(conn, tmp_path):
    stats = _import(conn, _records(), tmp_path)
    data, out = _export(conn, tmp_path)

    assert set(data) == {"metadata", "profiles"}
    assert data["metadata"]["profile_count"] == len(data["profiles"]) == stats["inserted"]
    assert data["metadata"]["data_revision"] == 1
    assert data["metadata"]["format_version"] == 1
    assert not list(tmp_path.glob("*.tmp"))  # temp file was renamed away

    for profile in data["profiles"]:
        assert set(PROFILE_FIELDS) <= set(profile)
        assert set(profile) - set(PROFILE_FIELDS) == {"canonical_terms"}
        for role in ("skills", "services", "products", "needs"):
            assert isinstance(profile[role], list)
        assert profile["type"] == "SME" and profile["source"] == "Platform A"
        assert profile["updated_at"].endswith("Z")


def test_ids_match_database(conn, tmp_path):
    _import(conn, _records(), tmp_path)
    data, _ = _export(conn, tmp_path)
    cur = conn.cursor()
    cur.execute("SELECT id, external_id FROM profiles ORDER BY id")
    db_rows = cur.fetchall()
    cur.close()
    conn.commit()
    assert [(p["id"], p["external_id"]) for p in data["profiles"]] == db_rows


def test_unknown_terms_stay_out_of_canonical_terms(conn, tmp_path):
    record = copy.deepcopy(next(r for r in _records()
                                if validate_profile(prepare_record(r)[0])[0]))
    record.update(company_id="SME998", company_name="Odd Co", last_modified="2026-11-20T10:00:00Z",
                  expertise=["Python", "Quantum Knitting"])
    _import(conn, [record], tmp_path)
    data, _ = _export(conn, tmp_path)
    profile = next(p for p in data["profiles"] if p["external_id"] == "SME998")
    assert "Quantum Knitting" in profile["skills"]
    assert profile["canonical_terms"]["skills"] == ["Python"]


def test_empty_database_exports_empty_list(conn, tmp_path):
    data, _ = _export(conn, tmp_path)
    assert data["profiles"] == [] and data["metadata"]["profile_count"] == 0
