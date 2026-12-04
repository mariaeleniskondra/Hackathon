"""Integration tests against a REAL MySQL, in a throw-away database
`smart_helix_test` (created from schema.sql + seed.sql, dropped at the end).
Skipped automatically when MySQL is not reachable."""
import copy
import json
from pathlib import Path

import pytest

from connectors.connector_a import prepare_record
from connectors.repository import import_records
from connectors.validator import validate_profile

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def clean(conn):
    cur = conn.cursor()
    cur.execute("DELETE FROM profiles")
    cur.execute("UPDATE ml_state SET data_revision = 0 WHERE id = 1")
    conn.commit()
    cur.close()


def _records():
    return json.loads((ROOT / "datasets" / "platform_a_sample.json")
                      .read_text(encoding="utf-8"))


def _meta():
    return json.loads((ROOT / "datasets" / "platform_a_sample.meta.json")
                      .read_text(encoding="utf-8"))


def _import(conn, records, tmp_path, mode="incremental"):
    return import_records(conn, "Platform A", records, prepare_record, mode=mode,
                          rejected_path=tmp_path / "rejected.jsonl")


def _first_valid(records):
    """A record that passes validation (the sample has deliberate bad ones)."""
    for record in records:
        if validate_profile(prepare_record(record)[0])[0]:
            return record
    raise AssertionError("no valid record in sample")


def _scalar(conn, sql, params=()):
    cur = conn.cursor()
    cur.execute(sql, params)
    value = cur.fetchone()[0]
    cur.close()
    return value


def test_import_twice_creates_no_duplicates(conn, tmp_path):
    records, expected_rejected = _records(), _meta()["expected_rejected"]
    first = _import(conn, records, tmp_path)
    assert first["failed"] == expected_rejected
    assert first["inserted"] == len(records) - expected_rejected

    second = _import(conn, records, tmp_path)
    assert second["inserted"] == 0 and second["updated"] == 0
    assert second["skipped"] == first["inserted"]
    assert _scalar(conn, "SELECT COUNT(*) FROM profiles") == first["inserted"]


def test_rejected_file_has_reasons(conn, tmp_path):
    stats = _import(conn, _records(), tmp_path)
    lines = Path(stats["rejected_path"]).read_text(encoding="utf-8").splitlines()
    assert len(lines) == stats["failed"]
    assert all(json.loads(line)["errors"] for line in lines)


def test_data_revision_only_grows_on_real_change(conn, tmp_path):
    records = _records()
    _import(conn, records, tmp_path)
    assert _scalar(conn, "SELECT data_revision FROM ml_state") == 1
    _import(conn, records, tmp_path)
    assert _scalar(conn, "SELECT data_revision FROM ml_state") == 1


def test_new_and_changed_record(conn, tmp_path):
    records = _records()
    _import(conn, records, tmp_path)

    changed = copy.deepcopy(records)
    target = _first_valid(changed)
    target_id = target["company_id"]
    target["about"] = "Completely new description."
    target["last_modified"] = "2026-11-29T10:00:00Z"
    new = copy.deepcopy(target)
    new["company_id"], new["company_name"] = "SME999", "Brand New Ltd"
    stats = _import(conn, changed + [new], tmp_path)

    assert stats["updated"] == 1 and stats["inserted"] == 1
    assert _scalar(conn, "SELECT description FROM profiles WHERE external_id = %s",
                   (target_id,)) == "Completely new description."
    assert _scalar(conn, "SELECT data_revision FROM ml_state") == 2


def test_older_source_version_does_not_overwrite_in_incremental(conn, tmp_path):
    records = _records()
    _import(conn, records, tmp_path)
    old = copy.deepcopy(records)
    target = _first_valid(old)
    target["about"] = "Stale text from an older version."
    target["last_modified"] = "2000-01-01T00:00:00Z"
    assert _import(conn, old, tmp_path)["updated"] == 0
    assert _import(conn, old, tmp_path, mode="full")["updated"] == 1


def test_unknown_term_stored_as_non_canonical(conn, tmp_path):
    record = copy.deepcopy(_first_valid(_records()))
    record.update(company_id="SME998", company_name="Odd Co",
                  expertise=["Quantum Knitting"], last_modified="2026-11-20T10:00:00Z")
    _import(conn, [record], tmp_path)
    assert _scalar(conn, "SELECT is_canonical FROM terms WHERE name = 'Quantum Knitting'") == 0


def test_delete_profile_cascades_to_terms(conn, tmp_path):
    _import(conn, _records(), tmp_path)
    assert _scalar(conn, "SELECT COUNT(*) FROM profile_skills") > 0
    cur = conn.cursor()
    cur.execute("DELETE FROM profiles")
    conn.commit()
    cur.close()
    for table in ("profile_skills", "profile_services", "profile_needs"):
        assert _scalar(conn, f"SELECT COUNT(*) FROM {table}") == 0


def test_crash_between_batches_keeps_revision_in_step(conn, tmp_path):
    base = _first_valid(_records())
    records = [dict(base, company_id=f"CRASH{i}") for i in range(5)]

    def crashing():
        yield from records[:3]
        raise RuntimeError("source died mid-import")

    with pytest.raises(RuntimeError):
        import_records(conn, "Platform A", crashing(), prepare_record,
                       rejected_path=tmp_path / "rejected.jsonl", batch_size=2)
    assert _scalar(conn, "SELECT COUNT(*) FROM profiles") == 2
    assert _scalar(conn, "SELECT data_revision FROM ml_state") == 1

    retry = _import(conn, records, tmp_path)
    assert retry["skipped"] == 2 and retry["inserted"] == 3
    assert _scalar(conn, "SELECT data_revision FROM ml_state") == 2
