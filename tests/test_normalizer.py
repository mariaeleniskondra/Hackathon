import pytest

from connectors import normalizer as n
from connectors.validator import validate_profile


@pytest.fixture(autouse=True)
def tmp_unmapped_log(tmp_path, monkeypatch):
    monkeypatch.setenv("UNMAPPED_LOG", str(tmp_path / "unmapped.csv"))
    n._logged_unmapped.clear()
    return tmp_path / "unmapped.csv"


def test_clean_text():
    assert n.clean_text("  Web   Dev \n") == "Web Dev"
    assert n.clean_text(None) == ""


def test_split_list():
    assert n.split_list("Python; React ;;SQL") == ["Python", "React", "SQL"]
    assert n.split_list(["a ", "", "b"]) == ["a", "b"]
    assert n.split_list(None) == []


def test_normalize_term_synonym_and_case():
    assert n.normalize_term("online marketing") == ("Digital Marketing", True)
    assert n.normalize_term("  PYTHON ") == ("Python", True)


def test_unknown_term_logged_once(tmp_unmapped_log):
    assert n.normalize_term("Underwater Basket Weaving") == (
        "Underwater Basket Weaving", False)
    n.normalize_term("underwater basket weaving")
    lines = tmp_unmapped_log.read_text(encoding="utf-8").splitlines()
    assert lines == ["term", "Underwater Basket Weaving"]


def test_normalize_term_empty():
    assert n.normalize_term("   ") is None


def test_term_list_dedup_and_sorted():
    result = n.normalize_term_list("SEO; search engine optimization; python")
    assert [t.name for t in result] == ["Python", "SEO"]


def test_normalize_type():
    assert n.normalize_type("freelancer") == "Freelancer"
    assert n.normalize_type("young_entrepreneur") == "Young Entrepreneur"
    assert n.normalize_type("SME") == "SME"
    assert n.normalize_type("banana") is None


def test_normalize_location():
    assert n.normalize_location("Patra") == "Patras"
    assert n.normalize_location("ΑΘΗΝΑ") == "Athens"
    assert n.normalize_location("heraklion") == "Heraklion"
    assert n.normalize_location("") is None


def _profile(**over):
    base = {"external_id": "SME001", "name": "Tech", "type": "SME",
            "skills": ["Python"], "services": [], "products": [],
            "needs": [], "updated_at": "2026-11-26T10:00:00Z",
            "profile_url": "https://x.example/p/1"}
    base.update(over)
    return base


def test_validator_ok():
    assert validate_profile(_profile()) == (True, [])


def test_validator_errors():
    ok, errors = validate_profile(_profile(
        name="", type="Banana", skills="Python", updated_at="yesterday",
        profile_url="ftp://x"))
    assert not ok
    assert len(errors) == 5
