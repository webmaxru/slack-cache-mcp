"""Retention / orphan sweep / cleanup CLI safety (tmp dirs only)."""

from __future__ import annotations

import json
import os
import sqlite3
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from slack_cache_mcp.backup import BACKUP_IN_PROGRESS_PREFIX, backup_archive
from slack_cache_mcp.config import load_settings
from slack_cache_mcp.housekeeping import (
    activity_blocks_housekeeping,
    data_dir_size_report,
    integrity_ok,
    plan_cleanup,
    rotate_oversized_logs,
    run_cleanup,
)
from slack_cache_mcp.pipeline import run_snapshot_once
from tests.fixture_gen.build_profile import build_synthetic_profile


def _tiny_db(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("CREATE TABLE t(x INTEGER)")
        conn.execute("INSERT INTO t VALUES (1)")
        conn.commit()
    finally:
        conn.close()


def _touch_old(path: Path, *, hours_ago: float) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        if path.suffix == "" and not path.name.endswith(".db"):
            path.mkdir(parents=True, exist_ok=True)
        else:
            path.write_bytes(b"x" * 64)
    age = time.time() - hours_ago * 3600.0
    os.utime(path, (age, age))


def test_backup_archive_cleans_tmp_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    src = tmp_path / "archive.db"
    _tiny_db(src)
    backups = tmp_path / "backups"

    original = Path.replace

    def boom(self: Path, target: Path, *args: object, **kwargs: object) -> Path:
        if str(self).endswith(".db.tmp"):
            raise OSError("forced_replace_fail")
        return original(self, target, *args, **kwargs)

    monkeypatch.setattr(Path, "replace", boom)
    result = backup_archive(src, backups, label="failtest")
    assert result["ok"] is False
    assert list(backups.glob("*.db.tmp")) == []
    assert list(backups.glob(f"{BACKUP_IN_PROGRESS_PREFIX}*")) == []


def test_backup_archive_label_and_cli_path(tmp_path: Path) -> None:
    profile = build_synthetic_profile(tmp_path / "profile")
    data = tmp_path / "data"
    settings = load_settings(data_dir=data, source=profile)
    run_snapshot_once(settings)
    result = backup_archive(settings.archive_db, settings.backups_dir, label="pre-issue99")
    assert result["ok"] is True
    path = Path(result["path"])
    assert path.parent == settings.backups_dir
    assert "pre-issue99" in path.name
    assert path.is_file()


def test_retention_keeps_live_and_newest_rollback(tmp_path: Path) -> None:
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    settings.orphan_tmp_min_age_hours = 1.0
    live = settings.archive_db
    _tiny_db(live)
    (data / "archive.db-wal").write_bytes(b"wal")
    (data / "archive.db-shm").write_bytes(b"shm")
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    old = backups / "archive-v11-20260101-000000-000.db"
    new = backups / "archive-v11-20260110-000000-000.db"
    _tiny_db(old)
    _tiny_db(new)
    _touch_old(old, hours_ago=24 * 20)
    _touch_old(new, hours_ago=1)

    report = run_cleanup(settings, dry_run=False)
    assert live.is_file()
    assert (data / "archive.db-wal").is_file()
    assert (data / "archive.db-shm").is_file()
    assert new.is_file()
    assert not old.is_file()
    assert any(d["path"] == str(old) for d in report.deleted)


def test_never_deletes_in_flight_tmp(tmp_path: Path) -> None:
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.orphan_tmp_min_age_hours = 1.0
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    tmp = backups / "archive-20260101-000000-000.db.tmp"
    tmp.write_bytes(b"in-flight" * 100)
    # Fresh mtime — under threshold; unique per-process marker.
    marker = backups / f"{BACKUP_IN_PROGRESS_PREFIX}12345-test"
    marker.write_text(f"{tmp.name}\n", encoding="utf-8")

    report = plan_cleanup(settings)
    assert report.skipped_reason == "backup_in_progress"
    assert tmp.is_file()

    marker.unlink()
    # Still fresh: under age threshold even without marker.
    report2 = run_cleanup(settings, dry_run=False)
    assert tmp.is_file()
    assert all(Path(d["path"]) != tmp for d in report2.deleted)

    # Stale tmp becomes a candidate.
    _touch_old(tmp, hours_ago=3)
    report3 = run_cleanup(settings, dry_run=False)
    assert not tmp.is_file()
    assert any(d["reason"] == "orphan_db_tmp" for d in report3.deleted)


def test_missing_meta_backup_pointer_tolerated(tmp_path: Path) -> None:
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    _tiny_db(settings.archive_db)
    conn = sqlite3.connect(str(settings.archive_db))
    try:
        conn.execute("CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT)")
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
            ("issue25_v11_backup_path", str(data / "backups" / "missing-v11.db")),
        )
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
            (
                "issue25_v11_backup_prune_after",
                (datetime.now(UTC) - timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
            ),
        )
        conn.commit()
    finally:
        conn.close()

    # Must not raise; missing pointer is fine.
    report = run_cleanup(settings, dry_run=False)
    assert report.errors == []
    assert settings.archive_db.is_file()


def test_dry_run_deletes_nothing(tmp_path: Path) -> None:
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.orphan_tmp_min_age_hours = 0.0
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    stale = backups / "archive-20260101-000000-000.db.tmp"
    stale.write_bytes(b"stale")
    _touch_old(stale, hours_ago=5)

    report = run_cleanup(settings, dry_run=True)
    assert report.dry_run is True
    assert stale.is_file()
    assert report.candidates
    assert report.deleted == []


def test_path_escape_symlink_refused(tmp_path: Path) -> None:
    data = tmp_path / "data"
    outside = tmp_path / "outside"
    outside.mkdir()
    victim = outside / "secret.db"
    victim.write_bytes(b"do-not-delete")
    settings = load_settings(data_dir=data)
    data.mkdir(parents=True)
    backups = settings.backups_dir
    backups.mkdir(parents=True)

    link = backups / "archive-escape-20260101-000000-000.db"
    try:
        link.symlink_to(victim)
    except OSError:
        pytest.skip("symlinks unavailable on this Windows session")

    report = run_cleanup(settings, dry_run=False)
    assert victim.is_file()
    # Symlink itself must not be followed/deleted as a safe candidate.
    assert all(Path(d["path"]).resolve() != victim.resolve() for d in report.deleted)


def test_orphan_wal_without_db(tmp_path: Path) -> None:
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.orphan_tmp_min_age_hours = 0.0
    # Live sidecars must stay.
    _tiny_db(settings.archive_db)
    live_wal = data / "archive.db-wal"
    live_wal.write_bytes(b"live")
    # Orphan under backups/
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    orphan = backups / "archive-copy.db-wal"
    orphan.write_bytes(b"orphan-wal")
    _touch_old(orphan, hours_ago=2)

    report = run_cleanup(settings, dry_run=False)
    assert live_wal.is_file()
    assert not orphan.is_file()
    assert any(d["reason"] == "orphan_wal_shm_without_db" for d in report.deleted)


def test_legacy_backup_dir_retention(tmp_path: Path) -> None:
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    data.mkdir(parents=True)
    keep = data / "backup-pre-issue29-20261211"
    drop = data / "backup-pre-issue23-20261208"
    keep.mkdir()
    drop.mkdir()
    _tiny_db(keep / "archive.db")
    _tiny_db(drop / "archive.db")
    _touch_old(keep, hours_ago=2)
    _touch_old(drop, hours_ago=24 * 20)

    report = run_cleanup(settings, dry_run=False)
    assert keep.is_dir()
    assert not drop.is_dir()
    assert any(
        d["category"] == "legacy_backup_dir" or "older_than_" in d["reason"] for d in report.deleted
    )


def test_doctor_size_budget_fields(tmp_path: Path) -> None:
    profile = build_synthetic_profile(tmp_path / "profile")
    data = tmp_path / "data"
    settings = load_settings(data_dir=data, source=profile)
    run_snapshot_once(settings)
    sizes = data_dir_size_report(settings)
    assert "categories" in sizes
    assert "live_archive" in sizes["categories"]
    assert "budget_bytes" in sizes
    assert sizes["total_bytes"] >= sizes["categories"]["live_archive"]


def test_log_rotation_size_cap(tmp_path: Path) -> None:
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.log_max_bytes = 100
    settings.log_backup_count = 2
    logs = settings.logs_dir
    logs.mkdir(parents=True)
    # daemon.log is owned by TimedRotatingFileHandler — must not be renamed here.
    daemon = logs / "daemon.log"
    daemon.write_bytes(b"x" * 500)
    other = logs / "evening-push.log"
    other.write_bytes(b"y" * 500)
    result = rotate_oversized_logs(settings)
    assert daemon.stat().st_size == 500
    assert other.stat().st_size == 0
    assert result["rotated"]
    assert any("evening-push-" in p for p in result["rotated"])


def test_corrupt_newest_keeps_valid_older_rollback(tmp_path: Path) -> None:
    """If the newest backup fails integrity, a valid older rollback must survive."""
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    good = backups / "archive-v11-20260101-000000-000.db"
    bad = backups / "archive-v11-20260110-000000-000.db"
    _tiny_db(good)
    bad.write_bytes(b"not-a-sqlite-db")
    _touch_old(good, hours_ago=24 * 2)
    _touch_old(bad, hours_ago=1)

    report = run_cleanup(settings, dry_run=False)
    assert good.is_file()
    assert not bad.is_file()
    assert any(d["reason"] == "backup_integrity_failed" for d in report.deleted)


def test_migrate_grace_protects_from_keep_n(tmp_path: Path) -> None:
    """A migrate backup still inside grace must not be age/keep pruned."""
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    _tiny_db(settings.archive_db)
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    migrate_bak = backups / "archive-v11-20260101-000000-000.db"
    newer = backups / "archive-v11-20260110-000000-000.db"
    _tiny_db(migrate_bak)
    _tiny_db(newer)
    _touch_old(migrate_bak, hours_ago=24 * 20)
    _touch_old(newer, hours_ago=1)
    conn = sqlite3.connect(str(settings.archive_db))
    try:
        conn.execute("CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT)")
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
            ("issue25_v11_backup_path", str(migrate_bak)),
        )
        future = (datetime.now(UTC) + timedelta(hours=12)).isoformat().replace("+00:00", "Z")
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
            ("issue25_v11_backup_prune_after", future),
        )
        conn.commit()
    finally:
        conn.close()

    report = run_cleanup(settings, dry_run=False)
    assert migrate_bak.is_file()
    assert newer.is_file()
    assert report.deleted == []


def test_young_beyond_keep_n_not_pruned(tmp_path: Path) -> None:
    """Extras younger than max_age stay until they age out (not immediate keep-N cull)."""
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    older = backups / "archive-v11-20260101-000000-000.db"
    newer = backups / "archive-v11-20260110-000000-000.db"
    _tiny_db(older)
    _tiny_db(newer)
    _touch_old(older, hours_ago=24 * 2)  # 2 days < 14
    _touch_old(newer, hours_ago=1)

    report = run_cleanup(settings, dry_run=False)
    assert older.is_file()
    assert newer.is_file()
    assert report.deleted == []


def test_activity_marker_blocks(tmp_path: Path) -> None:
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    data.mkdir(parents=True)
    marker = data / ".sync-pull.in_progress"
    marker.write_text("now\n", encoding="utf-8")
    assert activity_blocks_housekeeping(settings) == "sync_pull_in_progress"


def test_integrity_ok_missing_false(tmp_path: Path) -> None:
    assert integrity_ok(tmp_path / "nope.db") is False


def test_orphan_tmp_wal_without_parent(tmp_path: Path) -> None:
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.orphan_tmp_min_age_hours = 0.0
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    orphan = backups / "archive-20260101-000000-000.db.tmp-wal"
    orphan.write_bytes(b"orphan-tmp-wal")
    _touch_old(orphan, hours_ago=2)
    report = run_cleanup(settings, dry_run=False)
    assert not orphan.is_file()
    assert any(d["reason"] == "orphan_wal_shm_without_db" for d in report.deleted)


def test_stale_marker_allows_tmp_reclaim(tmp_path: Path) -> None:
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.orphan_tmp_min_age_hours = 1.0
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    tmp = backups / "archive-20260101-000000-000.db.tmp"
    tmp.write_bytes(b"abandoned")
    marker = backups / f"{BACKUP_IN_PROGRESS_PREFIX}dead-old"
    marker.write_text(f"{tmp.name}\n", encoding="utf-8")
    _touch_old(tmp, hours_ago=3)
    _touch_old(marker, hours_ago=3)
    report = run_cleanup(settings, dry_run=False)
    assert not tmp.is_file()
    assert any(d["reason"] == "orphan_db_tmp" for d in report.deleted)


def test_cleanup_report_ok_false_on_errors(tmp_path: Path) -> None:
    report = plan_cleanup(load_settings(data_dir=tmp_path / "data"))
    report.errors.append({"path": "x", "error": "PermissionError"})
    report.deleted.append({"path": "y", "bytes": 1})
    assert report.as_dict()["ok"] is False


def test_corrupt_grace_does_not_displace_valid(tmp_path: Path) -> None:
    """Corrupt migrate-in-grace backup must not fill keep_n over a valid older one."""
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    _tiny_db(settings.archive_db)
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    good = backups / "archive-v11-20260101-000000-000.db"
    bad = backups / "archive-v11-20260110-000000-000.db"
    _tiny_db(good)
    bad.write_bytes(b"not-sqlite")
    _touch_old(good, hours_ago=24 * 20)
    _touch_old(bad, hours_ago=1)
    conn = sqlite3.connect(str(settings.archive_db))
    try:
        conn.execute("CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT)")
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
            ("issue25_v11_backup_path", str(bad)),
        )
        future = (datetime.now(UTC) + timedelta(hours=12)).isoformat().replace("+00:00", "Z")
        conn.execute(
            "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
            ("issue25_v11_backup_prune_after", future),
        )
        conn.commit()
    finally:
        conn.close()
    report = run_cleanup(settings, dry_run=False)
    assert good.is_file()
    assert bad.is_file()  # held by grace, not deleted yet
    assert report.deleted == []


def test_empty_backup_not_keeper(tmp_path: Path) -> None:
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    good = backups / "archive-v11-20260101-000000-000.db"
    empty = backups / "archive-v11-20260110-000000-000.db"
    _tiny_db(good)
    empty.write_bytes(b"")
    _touch_old(good, hours_ago=24 * 2)
    _touch_old(empty, hours_ago=1)
    report = run_cleanup(settings, dry_run=False)
    assert good.is_file()
    assert not empty.is_file()
    assert any(d.get("reason") == "backup_integrity_failed" for d in report.deleted)


def test_empty_housekeep_state_is_due(tmp_path: Path) -> None:
    from slack_cache_mcp.housekeeping import should_run_housekeeping

    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.housekeeping_enabled = True
    data.mkdir(parents=True)
    state = data / ".housekeeping_last_run"
    state.write_text("\n", encoding="utf-8")
    assert should_run_housekeeping(settings) is True


def test_unverifiable_does_not_fill_keep_n(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Locked/unverifiable newest must not displace a verified older rollback."""
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    good = backups / "archive-v11-20260101-000000-000.db"
    locked = backups / "archive-v11-20260110-000000-000.db"
    _tiny_db(good)
    _tiny_db(locked)
    _touch_old(good, hours_ago=24 * 20)
    _touch_old(locked, hours_ago=1)

    def _status(path: Path) -> str:
        if path.resolve() == locked.resolve():
            return "unverifiable"
        return "ok"

    monkeypatch.setattr(
        "slack_cache_mcp.housekeeping.integrity_status",
        _status,
    )
    report = run_cleanup(settings, dry_run=False)
    assert good.is_file()
    assert locked.is_file()
    assert report.deleted == []


def test_parse_backup_label_with_uuid_stamp() -> None:
    from slack_cache_mcp.housekeeping import _parse_backup_label

    assert _parse_backup_label("archive-v11-20261211-221500-123-a1b2c3d4.db") == "v11"
    assert (
        _parse_backup_label("archive-pre-issue29-20261211-221500-123-deadbeef.db") == "pre-issue29"
    )
    assert _parse_backup_label("archive-20261211-221500-123-aabbccdd.db") is None


def test_log_rotate_refuses_existing_dest(tmp_path: Path) -> None:
    """O_EXCL create refuses an existing dest (covers symlink-escape case too)."""
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.log_max_bytes = 1
    logs = settings.data_dir / "logs"
    logs.mkdir(parents=True)
    active = logs / "evening-push.log"
    active.write_bytes(b"x" * 10)
    planted = logs / "evening-push-20261211-220000.log"
    planted.write_text("do-not-clobber", encoding="utf-8")
    from slack_cache_mcp import housekeeping as hk

    real_utcnow = hk._utcnow
    hk._utcnow = lambda: datetime(2026, 12, 11, 22, 0, 0, tzinfo=UTC)  # type: ignore[assignment]
    try:
        result = rotate_oversized_logs(settings)
    finally:
        hk._utcnow = real_utcnow  # type: ignore[assignment]
    assert result["rotated"] == []
    assert planted.read_text(encoding="utf-8") == "do-not-clobber"
    assert active.stat().st_size > 1  # not truncated when dest blocked


def test_legacy_without_archive_not_wiped(tmp_path: Path) -> None:
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    data.mkdir(parents=True)
    odd = data / "backup-pre-issue99-models"
    odd.mkdir()
    (odd / "models.bin").write_bytes(b"not-a-db")
    _touch_old(odd, hours_ago=2)
    report = run_cleanup(settings, dry_run=False)
    assert odd.is_dir()
    assert report.deleted == []


def test_cleanup_cli_default_dry_run(tmp_path: Path) -> None:
    from typer.testing import CliRunner

    from slack_cache_mcp.cli import app

    data = tmp_path / "data"
    data.mkdir()
    backups = data / "backups"
    backups.mkdir()
    stale = backups / "archive-20260101-000000-000.db.tmp"
    stale.write_bytes(b"stale")
    _touch_old(stale, hours_ago=5)

    runner = CliRunner()
    result = runner.invoke(app, ["cleanup", "--data-dir", str(data), "--json"])
    assert result.exit_code == 0
    payload = json.loads(result.stdout)
    assert payload["dry_run"] is True
    assert stale.is_file()


def test_legacy_corrupt_newest_sibling_keeps_folder(tmp_path: Path) -> None:
    """Corrupt newest archive-*.db must not wipe a healthy older sibling in-folder."""
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    data.mkdir(parents=True)
    folder = data / "backup-pre-issue29-20261201"
    folder.mkdir()
    good = folder / "archive-20260101-000000-000.db"
    bad = folder / "archive-20260110-000000-000.db"
    _tiny_db(good)
    bad.write_bytes(b"not-a-sqlite-db")
    _touch_old(good, hours_ago=24 * 20)
    _touch_old(bad, hours_ago=1)
    _touch_old(folder, hours_ago=24 * 20)

    report = run_cleanup(settings, dry_run=False)
    assert folder.is_dir()
    assert good.is_file()
    assert not any(Path(d["path"]).resolve() == folder.resolve() for d in report.deleted)


def test_migrate_marker_lock_survives_stale_mtime(tmp_path: Path) -> None:
    """Locked migrate marker must block housekeeping past the age window."""
    from slack_cache_mcp.housekeeping import begin_migrate_marker, end_migrate_marker

    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.orphan_tmp_min_age_hours = 0.0
    data.mkdir(parents=True)
    marker = begin_migrate_marker(data)
    try:
        os.utime(marker.path, (1.0, 1.0))
        assert activity_blocks_housekeeping(settings) == "migrate_in_progress"
    finally:
        end_migrate_marker(marker)
    assert activity_blocks_housekeeping(settings) is None


def test_overlapping_migrate_markers_do_not_clear_peer(tmp_path: Path) -> None:
    """Ending one migrate marker must not drop a peer migration's signal."""
    from slack_cache_mcp.housekeeping import begin_migrate_marker, end_migrate_marker

    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.orphan_tmp_min_age_hours = 0.0
    data.mkdir(parents=True)
    first = begin_migrate_marker(data)
    second = begin_migrate_marker(data)
    assert first.path != second.path
    try:
        os.utime(first.path, (1.0, 1.0))
        os.utime(second.path, (1.0, 1.0))
        end_migrate_marker(second)
        assert second.path.exists() is False
        assert first.path.is_file()
        assert activity_blocks_housekeeping(settings) == "migrate_in_progress"
    finally:
        end_migrate_marker(first)
    assert activity_blocks_housekeeping(settings) is None


def test_live_archive_alias_target_not_pruned(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A backups/ file that is the live archive alias target must not be age-pruned."""
    from slack_cache_mcp import housekeeping as hk

    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    data.mkdir(parents=True)
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    target = backups / "archive-v11-20260101-000000-000.db"
    newer = backups / "archive-v11-20260110-000000-000.db"
    _tiny_db(target)
    _tiny_db(newer)
    _touch_old(target, hours_ago=24 * 20)
    _touch_old(newer, hours_ago=1)
    # Simulate archive.db → backups/target without requiring OS symlink privilege.
    monkeypatch.setattr(
        hk,
        "_live_archive_protected_resolved",
        lambda *_a, **_k: frozenset({target.resolve()}),
    )

    report = run_cleanup(settings, dry_run=False)
    assert target.is_file()
    assert not any(Path(d["path"]).resolve() == target.resolve() for d in report.deleted)
    assert any(k.get("reason") == "live_archive_protected" for k in report.kept)


def test_live_alias_newest_excluded_from_keep_n(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Live alias as newest must not fill keep_n and age-delete the only rollback."""
    from slack_cache_mcp import housekeeping as hk

    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    data.mkdir(parents=True)
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    # Independent older rollback past max_age.
    older = backups / "archive-v11-20260101-000000-000.db"
    # Newest backup is also the live archive target.
    newest = backups / "archive-v11-20260110-000000-000.db"
    _tiny_db(older)
    _tiny_db(newest)
    _touch_old(older, hours_ago=24 * 20)
    _touch_old(newest, hours_ago=1)
    monkeypatch.setattr(
        hk,
        "_live_archive_protected_resolved",
        lambda *_a, **_k: frozenset({newest.resolve()}),
    )

    report = run_cleanup(settings, dry_run=False)
    assert older.is_file(), "independent rollback must remain as keep-N keeper"
    assert newest.is_file()
    assert not any(Path(d["path"]).resolve() == older.resolve() for d in report.deleted)
    assert any(
        Path(k["path"]).resolve() == older.resolve() and k.get("reason") == "newest_per_schema"
        for k in report.kept
    )
    assert any(
        Path(k["path"]).resolve() == newest.resolve()
        and k.get("reason") == "live_archive_protected"
        for k in report.kept
    )


def test_legacy_live_alias_excluded_from_keep_n(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Legacy folder containing the live archive must not fill keep_n."""
    from slack_cache_mcp import housekeeping as hk

    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    data.mkdir(parents=True)
    live_folder = data / "backup-pre-issue29-20261110"
    older_folder = data / "backup-pre-issue29-20261101"
    live_folder.mkdir()
    older_folder.mkdir()
    live_db = live_folder / "archive-20260110-000000-000.db"
    older_db = older_folder / "archive-20260101-000000-000.db"
    _tiny_db(live_db)
    _tiny_db(older_db)
    _touch_old(live_folder, hours_ago=1)
    _touch_old(older_folder, hours_ago=24 * 20)
    monkeypatch.setattr(
        hk,
        "_live_archive_protected_resolved",
        lambda *_a, **_k: frozenset({live_db.resolve()}),
    )

    report = run_cleanup(settings, dry_run=False)
    assert older_folder.is_dir(), "independent legacy rollback must remain"
    assert live_folder.is_dir()
    assert not any(Path(d["path"]).resolve() == older_folder.resolve() for d in report.deleted)
    assert any(
        Path(k["path"]).resolve() == older_folder.resolve()
        and k.get("reason") == "newest_legacy_keep_n"
        for k in report.kept
    )
    assert any(
        Path(k["path"]).resolve() == live_folder.resolve()
        and k.get("reason") == "live_archive_protected"
        for k in report.kept
    )


def test_live_archive_symlink_target_not_pruned(tmp_path: Path) -> None:
    """If archive.db aliases a backups/ file, that target must not be age-pruned."""
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    data.mkdir(parents=True)
    backups = settings.backups_dir
    backups.mkdir(parents=True)
    target = backups / "archive-v11-20260101-000000-000.db"
    newer = backups / "archive-v11-20260110-000000-000.db"
    _tiny_db(target)
    _tiny_db(newer)
    _touch_old(target, hours_ago=24 * 20)
    _touch_old(newer, hours_ago=1)
    live = data / "archive.db"
    try:
        live.symlink_to(target)
    except OSError:
        pytest.skip("symlinks unavailable on this Windows session")

    report = run_cleanup(settings, dry_run=False)
    assert target.is_file()
    assert live.resolve() == target.resolve()
    assert not any(Path(d["path"]).resolve() == target.resolve() for d in report.deleted)
    assert any(k.get("reason") == "live_archive_protected" for k in report.kept)


def test_legacy_unverifiable_sibling_preserves_folder(tmp_path: Path) -> None:
    """A locked/unverifiable sibling must prevent wiping a folder with one ok archive."""
    from slack_cache_mcp import housekeeping as hk

    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.backup_keep_per_schema = 1
    settings.backup_max_age_days = 14
    data.mkdir(parents=True)
    folder = data / "backup-pre-issue29-20261101"
    folder.mkdir()
    good = folder / "archive-20260101-000000-000.db"
    locked = folder / "archive-20260110-000000-000.db"
    _tiny_db(good)
    locked.write_bytes(b"x" * 64)
    _touch_old(good, hours_ago=24 * 20)
    _touch_old(locked, hours_ago=1)
    _touch_old(folder, hours_ago=24 * 20)

    real = hk.integrity_status

    def _status(path: Path) -> str:
        if path.resolve() == locked.resolve():
            return "unverifiable"
        return real(path)

    hk.integrity_status = _status  # type: ignore[assignment]
    try:
        report = run_cleanup(settings, dry_run=False)
    finally:
        hk.integrity_status = real  # type: ignore[assignment]
    assert folder.is_dir()
    assert good.is_file()
    assert not any(Path(d["path"]).resolve() == folder.resolve() for d in report.deleted)


def test_verify_dir_with_fresh_child_not_swept(tmp_path: Path) -> None:
    """Dir mtime alone must not queue an active verify-* workspace for deletion."""
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.orphan_tmp_min_age_hours = 3.0
    data.mkdir(parents=True)
    workspace = data / "verify-integrity-abc"
    workspace.mkdir()
    child = workspace / "scratch.db"
    child.write_bytes(b"active" * 8)
    # Directory looks old; child was touched just now (dir mtime often stays put).
    _touch_old(workspace, hours_ago=4)
    os.utime(child, None)

    report = run_cleanup(settings, dry_run=False)
    assert workspace.is_dir()
    assert child.is_file()
    assert not any(Path(d["path"]).resolve() == workspace.resolve() for d in report.deleted)
    assert not any(c.reason == "abandoned_temp_verify_dir" for c in report.candidates)


def test_abandoned_verify_dir_swept_when_tree_stale(tmp_path: Path) -> None:
    """A verify-* dir whose descendants are all past min-age is safe to remove."""
    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.orphan_tmp_min_age_hours = 1.0
    data.mkdir(parents=True)
    workspace = data / "tmp-scratch-xyz"
    workspace.mkdir()
    child = workspace / "old.bin"
    child.write_bytes(b"stale" * 8)
    _touch_old(child, hours_ago=3)
    _touch_old(workspace, hours_ago=3)

    report = run_cleanup(settings, dry_run=False)
    assert not workspace.exists()
    assert any(
        Path(d["path"]).resolve() == workspace.resolve()
        and d.get("reason") == "abandoned_temp_verify_dir"
        for d in report.deleted
    )


def test_verify_dir_scan_limit_preserves_workspace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hitting the tree scan cap must not treat a partial result as abandoned."""
    from slack_cache_mcp import housekeeping as hk

    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.orphan_tmp_min_age_hours = 1.0
    data.mkdir(parents=True)
    workspace = data / "verify-huge-tree"
    workspace.mkdir()
    # All entries aged past min-age; without the None-on-cap rule this would delete.
    for i in range(5):
        child = workspace / f"f{i}.bin"
        child.write_bytes(b"x")
        _touch_old(child, hours_ago=3)
    _touch_old(workspace, hours_ago=3)
    real = hk._tree_newest_mtime

    def _capped(path: Path, *, max_entries: int = 10_000) -> float | None:
        return real(path, max_entries=2)

    monkeypatch.setattr(hk, "_tree_newest_mtime", _capped)

    report = run_cleanup(settings, dry_run=False)
    assert workspace.is_dir(), "incomplete scan must preserve the workspace"
    assert not any(Path(d["path"]).resolve() == workspace.resolve() for d in report.deleted)


def test_verify_dir_stat_error_preserves_workspace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed descendant stat() must not age the tree from partial timestamps."""
    from slack_cache_mcp import housekeeping as hk

    data = tmp_path / "data"
    settings = load_settings(data_dir=data)
    settings.orphan_tmp_min_age_hours = 1.0
    data.mkdir(parents=True)
    workspace = data / "verify-stat-fail"
    workspace.mkdir()
    child = workspace / "locked.bin"
    child.write_bytes(b"x")
    _touch_old(child, hours_ago=3)
    _touch_old(workspace, hours_ago=3)

    real_stat = Path.stat

    def _stat(self: Path, *args: object, **kwargs: object) -> object:
        # Match by name only — resolve() itself may call stat.
        if self.name == "locked.bin" and "verify-stat-fail" in self.parts:
            raise OSError("simulated_stat_fail")
        return real_stat(self, *args, **kwargs)

    monkeypatch.setattr(Path, "stat", _stat)
    assert hk._tree_newest_mtime(workspace) is None
    assert hk._verify_dir_abandoned(workspace, now=time.time(), min_age_s=3600.0) is False

    report = run_cleanup(settings, dry_run=False)
    assert workspace.is_dir(), "stat failure must preserve the workspace"
    assert not any(Path(d["path"]).resolve() == workspace.resolve() for d in report.deleted)
