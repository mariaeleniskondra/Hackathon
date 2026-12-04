"""Batch / data_revision behaviour of import_records, without MySQL.

The fake database only models what matters here: what is pending in the open
transaction and what has really been committed."""
import pytest

from connectors import repository as repo


class FakeCursor:
    lastrowid = 1

    def __init__(self, db):
        self.db = db
        self.query = ""

    def execute(self, query, params=None):
        self.query = query
        if query.startswith("INSERT INTO profiles"):
            self.db.pending["profiles"] += 1
        elif "data_revision + 1" in query:
            self.db.pending["revision"] += 1

    def fetchone(self):
        return (1,) if "FROM sources" in self.query else None

    def close(self):
        pass


class FakeDB:
    def __init__(self, broken_rollback=False):
        self.committed = {"profiles": 0, "revision": 0}
        self.pending = {"profiles": 0, "revision": 0}
        self.history = []  # committed state after every commit
        self.broken_rollback = broken_rollback

    def cursor(self, **kwargs):
        return FakeCursor(self)

    def commit(self):
        for key in self.committed:
            self.committed[key] += self.pending[key]
        self.pending = dict.fromkeys(self.pending, 0)
        self.history.append((self.committed["profiles"], self.committed["revision"]))

    def rollback(self):
        if self.broken_rollback:
            raise ConnectionError("connection lost")
        self.pending = dict.fromkeys(self.pending, 0)


def _record(i, name="Company"):
    return {"id": f"X{i}", "name": name}


def _prepare(raw):
    profile = {"external_id": raw["id"], "name": raw["name"], "type": "SME"}
    return profile, {role: [] for role in repo.ROLE_TABLES}


def _crashing(count):
    for i in range(count):
        yield _record(i)
    raise RuntimeError("source died mid-import")


def _import(db, records, tmp_path):
    return repo.import_records(db, "Platform A", records, _prepare,
                               rejected_path=tmp_path / "rejected.jsonl",
                               batch_size=10)


def test_every_committed_batch_bumps_the_revision(tmp_path):
    db = FakeDB()
    _import(db, [_record(i) for i in range(25)], tmp_path)
    assert db.history == [(10, 1), (20, 2), (25, 3)]


def test_crash_after_a_committed_batch_keeps_revision_in_step(tmp_path):
    db = FakeDB()
    with pytest.raises(RuntimeError) as caught:
        _import(db, _crashing(15), tmp_path)
    assert db.committed == {"profiles": 10, "revision": 1}
    assert caught.value.committed_stats["inserted"] == 10
    assert caught.value.committed_stats["total"] == 10


def test_crash_before_the_first_commit_changes_nothing(tmp_path):
    db = FakeDB()
    with pytest.raises(RuntimeError) as caught:
        _import(db, _crashing(5), tmp_path)
    assert db.committed == {"profiles": 0, "revision": 0}
    assert caught.value.committed_stats["inserted"] == 0


def test_rejected_record_on_the_boundary_does_not_skip_the_commit(tmp_path):
    def records():
        for i in range(15):
            yield _record(i, name="" if i == 9 else "Company")
        raise RuntimeError("source died mid-import")

    db = FakeDB()
    with pytest.raises(RuntimeError) as caught:
        _import(db, records(), tmp_path)
    assert db.committed == {"profiles": 9, "revision": 1}
    assert caught.value.committed_stats["failed"] == 1


def test_failing_rollback_does_not_hide_the_original_error(tmp_path):
    db = FakeDB(broken_rollback=True)
    with pytest.raises(RuntimeError, match="source died") as caught:
        _import(db, _crashing(15), tmp_path)
    assert caught.value.committed_stats["inserted"] == 10
