
"""Tests for the matchmaking pipeline CLI and snapshot validation."""

import copy
import json
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
SPARK_DIR = ROOT_DIR / "spark"

if str(SPARK_DIR) not in sys.path:
    sys.path.insert(0, str(SPARK_DIR))

import run_matchmaking_pipeline as pipeline


@pytest.fixture
def snapshot():
    return {
        "metadata": {
            "format_version": 1,
            "data_revision": 2,
            "exported_at": "2026-12-04T16:00:00Z",
            "profile_count": 1,
        },
        "profiles": [
            {
                "id": 1,
                "name": "Example Company",
                "skills": ["Python"],
                "services": ["Software Development"],
                "needs": ["Digital Marketing"],
            }
        ],
    }


def write_snapshot(path, data):
    path.write_text(
        json.dumps(data, ensure_ascii=False),
        encoding="utf-8",
    )
    return path


@pytest.fixture
def fake_database(monkeypatch, snapshot):
    conn = MagicMock()
    cursor = conn.cursor.return_value

    # GET_LOCK, latest sync status, RELEASE_LOCK
    cursor.fetchone.side_effect = [
        (1,),
        ("success",),
        (1,),
    ]

    monkeypatch.setattr(
        pipeline,
        "get_connection",
        lambda: conn,
    )

    monkeypatch.setattr(
        pipeline,
        "build_export",
        lambda connection: copy.deepcopy(snapshot),
    )

    return conn, cursor


def test_cli_help():
    assert pipeline.main(["--help"]) == 0


def test_cli_invalid_argument():
    assert pipeline.main(["--invalid-argument"]) == 1


@pytest.mark.parametrize(
    "arguments, expected_input",
    [
        ([], None),
        (
            ["--input", "profiles.json"],
            Path("profiles.json"),
        ),
    ],
)
def test_cli_passes_input(
    monkeypatch, arguments, expected_input
):
    execute = MagicMock()

    monkeypatch.setattr(
        pipeline,
        "execute_pipeline",
        execute,
    )

    assert pipeline.main(arguments) == 0

    execute.assert_called_once_with(expected_input)


@pytest.mark.parametrize(
    "error, expected_code",
    [
        (pipeline.StaleRevisionError("Stale"), 3),
        (pipeline.SyncBusyError("Busy"), 3),
        (RuntimeError("Failure"), 1),
        (ValueError("Invalid input"), 1),
    ],
)
def test_cli_exit_codes(
    monkeypatch, error, expected_code
):
    execute = MagicMock(side_effect=error)

    monkeypatch.setattr(
        pipeline,
        "execute_pipeline",
        execute,
    )

    assert pipeline.main([]) == expected_code


def test_missing_input(tmp_path, monkeypatch):
    spark = MagicMock()

    monkeypatch.setattr(
        pipeline,
        "create_spark_session",
        spark,
    )

    missing = tmp_path / "missing.json"

    assert pipeline.main(
        ["--input", str(missing)]
    ) == 1

    spark.assert_not_called()


def test_fixture_protection(monkeypatch):
    spark = MagicMock()

    monkeypatch.setattr(
        pipeline,
        "create_spark_session",
        spark,
    )

    fixture = (
        ROOT_DIR
        / "tests"
        / "fixtures"
        / "export_sample.json"
    )

    assert fixture.is_file()

    assert pipeline.main(
        ["--input", str(fixture)]
    ) == 1

    spark.assert_not_called()


def test_standalone_creates_snapshot(
    tmp_path, monkeypatch, snapshot
):
    destination = tmp_path / "profiles.json"

    export = MagicMock(
        return_value=snapshot["metadata"]
    )

    monkeypatch.setattr(
        pipeline,
        "export_database_snapshot",
        export,
    )

    metadata = pipeline.prepare_snapshot(
        None,
        destination,
    )

    assert metadata == snapshot["metadata"]

    export.assert_called_once_with(destination)


def test_supplied_snapshot_is_copied(
    tmp_path, monkeypatch, snapshot
):
    source = write_snapshot(
        tmp_path / "source.json",
        snapshot,
    )

    destination = tmp_path / "private.json"

    verify = MagicMock(
        return_value=snapshot["metadata"]
    )

    export = MagicMock()

    monkeypatch.setattr(
        pipeline,
        "verify_database_export",
        verify,
    )

    monkeypatch.setattr(
        pipeline,
        "export_database_snapshot",
        export,
    )

    metadata = pipeline.prepare_snapshot(
        source,
        destination,
    )

    assert metadata == snapshot["metadata"]
    assert destination.read_bytes() == source.read_bytes()

    verify.assert_called_once_with(destination)
    export.assert_not_called()


def test_valid_database_snapshot(
    tmp_path, snapshot, fake_database
):
    path = write_snapshot(
        tmp_path / "profiles.json",
        snapshot,
    )

    metadata = pipeline.verify_database_export(path)

    assert metadata == snapshot["metadata"]

    conn, cursor = fake_database

    cursor.close.assert_called_once()
    conn.close.assert_called_once()


def test_export_timestamp_can_differ(
    tmp_path, snapshot, fake_database
):
    supplied = copy.deepcopy(snapshot)

    supplied["metadata"]["exported_at"] = (
        "2026-12-04T17:00:00Z"
    )

    path = write_snapshot(
        tmp_path / "profiles.json",
        supplied,
    )

    assert pipeline.verify_database_export(
        path
    ) == supplied["metadata"]


def test_stale_revision(
    tmp_path, snapshot, fake_database
):
    supplied = copy.deepcopy(snapshot)

    supplied["metadata"]["data_revision"] = 1

    path = write_snapshot(
        tmp_path / "stale.json",
        supplied,
    )

    with pytest.raises(
        pipeline.StaleRevisionError
    ):
        pipeline.verify_database_export(path)

    conn, cursor = fake_database

    conn.rollback.assert_called_once()
    cursor.close.assert_called_once()
    conn.close.assert_called_once()


def test_tampered_profiles(
    tmp_path, snapshot, fake_database
):
    supplied = copy.deepcopy(snapshot)

    supplied["profiles"][0]["name"] = "TAMPERED"

    path = write_snapshot(
        tmp_path / "tampered.json",
        supplied,
    )

    with pytest.raises(
        ValueError,
        match="does not match the database snapshot",
    ):
        pipeline.verify_database_export(path)


@pytest.mark.parametrize(
    "field",
    ["profile_count", "format_version"],
)
def test_invalid_metadata(
    tmp_path, snapshot, fake_database, field
):
    supplied = copy.deepcopy(snapshot)

    supplied["metadata"][field] += 1

    path = write_snapshot(
        tmp_path / "invalid.json",
        supplied,
    )

    with pytest.raises(
        ValueError,
        match=f"Export metadata mismatch: {field}",
    ):
        pipeline.verify_database_export(path)


def test_busy_sync_lock(
    tmp_path, snapshot, fake_database
):
    conn, cursor = fake_database

    cursor.fetchone.side_effect = [(0,)]

    path = write_snapshot(
        tmp_path / "profiles.json",
        snapshot,
    )

    with pytest.raises(pipeline.SyncBusyError):
        pipeline.verify_database_export(path)

    conn.rollback.assert_called_once()
    conn.close.assert_called_once()


@pytest.mark.parametrize(
    "status",
    ["running", "failed"],
)
def test_incomplete_sync_blocks_snapshot(
    tmp_path, snapshot, fake_database, status
):
    conn, cursor = fake_database

    cursor.fetchone.side_effect = [
        (1,),
        (status,),
        (1,),
    ]

    path = write_snapshot(
        tmp_path / "profiles.json",
        snapshot,
    )

    with pytest.raises(
        RuntimeError,
        match="incomplete or failed",
    ):
        pipeline.verify_database_export(path)

    conn.rollback.assert_called_once()
    conn.close.assert_called_once()


@pytest.mark.parametrize(
    "status",
    ["success", "partial", None],
)
def test_allowed_sync_statuses(
    tmp_path, snapshot, fake_database, status
):
    conn, cursor = fake_database

    cursor.fetchone.side_effect = [
        (1,),
        (status,) if status is not None else None,
        (1,),
    ]

    path = write_snapshot(
        tmp_path / "profiles.json",
        snapshot,
    )

    assert pipeline.verify_database_export(
        path
    ) == snapshot["metadata"]


def test_invalid_json(tmp_path, monkeypatch):
    connect = MagicMock()

    monkeypatch.setattr(
        pipeline,
        "get_connection",
        connect,
    )

    path = tmp_path / "invalid.json"

    path.write_text(
        "invalid JSON",
        encoding="utf-8",
    )

    with pytest.raises(json.JSONDecodeError):
        pipeline.verify_database_export(path)

    connect.assert_not_called()
