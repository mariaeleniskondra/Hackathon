import importlib.util
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "generate_data", Path(__file__).resolve().parents[1] / "datasets" / "generate_data.py")
gen = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gen)


def test_same_seed_same_data():
    assert gen.generate(60, 7) == gen.generate(60, 7)


def test_different_seed_differs():
    assert gen.generate(60, 7)[0] != gen.generate(60, 8)[0]


def test_count_and_problem_share():
    records, meta = gen.generate(500, 42)
    assert len(records) == 500
    assert sum(meta["problems"].values()) == 50
    assert meta["expected_rejected"] == (
        meta["problems"]["missing_name"] + meta["problems"]["missing_id"]
        + meta["problems"]["invalid_date"])


def test_clean_records_have_unique_ids():
    records, _ = gen.generate(500, 42)
    ids = [r["company_id"] for r in records if r["company_id"]]
    assert len(ids) == len(set(ids))
