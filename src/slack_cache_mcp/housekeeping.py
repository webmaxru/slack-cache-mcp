"""Data-dir retention, orphan sweep, and size inventory (offline-only).

Never touches live ``archive.db`` / ``-wal`` / ``-shm``, ``models/``, ``mirror/``,
``vault/``, ``scripts/``, OneDrive exchange bundles, or anything outside the
configured data dir (and its ``backups/`` subtree).
"""

from __future__ import annotations

import contextlib
import re
import shutil
import sqlite3
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from slack_cache_mcp.backup import backup_in_progress_markers, marker_lock_held
from slack_cache_mcp.config import Settings
from slack_cache_mcp.desktop.snapshot import _is_linkish, _resolved_under

# Activity markers under data_dir / backups_dir — housekeeping skips when fresh.
MIGRATE_IN_PROGRESS_NAME = ".migrate.in_progress"
MIGRATE_IN_PROGRESS_PREFIX = ".migrate.in_progress."
SYNC_PULL_IN_PROGRESS_NAME = ".sync-pull.in_progress"
SYNC_PULL_IN_PROGRESS_PREFIX = ".sync-pull.in_progress."
HOUSEKEEP_STATE_NAME = ".housekeeping_last_run"

# Top-level names that must never be deleted or swept into.
_PROTECTED_TOP = frozenset(
    {
        "archive.db",
        "archive.db-wal",
        "archive.db-shm",
        "models",
        "mirror",
        "vault",
        "scripts",
        "device.json",
        "device.secrets",
        "logs",  # rotated separately; not deleted wholesale
        "backups",  # contents pruned; directory itself kept
    }
)

_LEGACY_BACKUP_DIR_RE = re.compile(r"^backup-pre-issue", re.IGNORECASE)
# Matches archive-{label?}-{YYYYMMDD-HHMMSS[-mmm][-uuid8]}.db stamps from backup.py.
_BACKUP_STAMP_RE = re.compile(r"(?:^|-)(\d{8}-\d{6}(?:-\d{3})?(?:-[0-9a-fA-F]{8})?)$")
_VERIFY_DIR_RE = re.compile(r"^(?:verify|tmp|temp)[-_]", re.IGNORECASE)
# Already-rotated size archives: stem-YYYYMMDD-HHMMSS.log — do not re-rotate.
_ROTATED_LOG_RE = re.compile(r"^(.+)-\d{8}-\d{6}\.log$", re.IGNORECASE)

_META_BACKUP_KEYS = (
    "issue23_v10_backup_path",
    "issue25_v11_backup_path",
)


@dataclass(frozen=True)
class CleanupCandidate:
    path: Path
    size_bytes: int
    reason: str
    category: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "path": str(self.path),
            "bytes": self.size_bytes,
            "reason": self.reason,
            "category": self.category,
        }


@dataclass
class CleanupReport:
    dry_run: bool
    skipped_reason: str | None = None
    candidates: list[CleanupCandidate] = field(default_factory=list)
    deleted: list[dict[str, Any]] = field(default_factory=list)
    errors: list[dict[str, str]] = field(default_factory=list)
    kept: list[dict[str, Any]] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            # Any deletion error means not-ok (partial success is still failure).
            "ok": not self.errors,
            "dry_run": self.dry_run,
            "skipped_reason": self.skipped_reason,
            "candidates": [c.as_dict() for c in self.candidates],
            "deleted": list(self.deleted),
            "errors": list(self.errors),
            "kept": list(self.kept),
            "candidate_bytes": sum(c.size_bytes for c in self.candidates),
            "deleted_bytes": sum(int(d.get("bytes") or 0) for d in self.deleted),
        }


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _path_size(path: Path) -> int:
    try:
        if path.is_symlink():
            return 0
        if path.is_file():
            return int(path.stat().st_size)
        if path.is_dir():
            total = 0
            for child in path.rglob("*"):
                with contextlib.suppress(OSError):
                    if child.is_file() and not child.is_symlink():
                        total += int(child.stat().st_size)
            return total
    except OSError:
        return 0
    return 0


def _tree_newest_mtime(path: Path, *, max_entries: int = 10_000) -> float | None:
    """Newest mtime among ``path`` and non-symlink descendants (dir mtime alone is stale).

    Returns ``None`` when the entry cap is hit so callers preserve incompletely
    inspected trees instead of treating a partial scan as authoritative.
    """
    try:
        newest = float(path.stat().st_mtime)
    except OSError:
        return None
    if not path.is_dir() or path.is_symlink():
        return newest
    seen = 0
    try:
        for child in path.rglob("*"):
            seen += 1
            if seen > max_entries:
                return None
            if child.is_symlink():
                continue
            try:
                newest = max(newest, float(child.stat().st_mtime))
            except OSError:
                # Incomplete metadata → preserve workspace (same as scan-cap).
                return None
    except OSError:
        return None
    return newest


def _verify_dir_abandoned(path: Path, *, now: float, min_age_s: float) -> bool:
    """True when a verify/tmp workspace has no recent descendant activity."""
    newest = _tree_newest_mtime(path)
    if newest is None:
        return False
    return (now - newest) >= min_age_s


def _safe_under_data_dir(path: Path, data_dir: Path) -> bool:
    """True when path resolves under data_dir without symlink/junction escape."""
    try:
        if _is_linkish(path, up_to=data_dir):
            return False
        return _resolved_under(path, data_dir, profile=data_dir)
    except OSError:
        return False


def _is_live_archive_sidecar(path: Path, data_dir: Path) -> bool:
    name = path.name.lower()
    if name not in {"archive.db", "archive.db-wal", "archive.db-shm"}:
        return False
    try:
        return path.parent.resolve() == data_dir.resolve()
    except OSError:
        return False


def _live_archive_protected_resolved(
    data_dir: Path, *, archive_db: Path | None = None
) -> frozenset[Path]:
    """Resolved paths of the live archive / sidecars, including symlink targets.

    If ``data_dir/archive.db`` aliases a file under ``backups/``, that target
    must not be pruned as an ordinary backup.
    """
    out: set[Path] = set()
    roots: list[Path] = [
        data_dir / "archive.db",
        data_dir / "archive.db-wal",
        data_dir / "archive.db-shm",
    ]
    if archive_db is not None:
        roots.append(archive_db)
        roots.append(Path(str(archive_db) + "-wal"))
        roots.append(Path(str(archive_db) + "-shm"))
    for p in roots:
        with contextlib.suppress(OSError):
            out.add(p)
            # Follow aliases so a backups/ target of a live symlink is protected.
            if p.exists() or p.is_symlink():
                out.add(p.resolve())
    return frozenset(out)


def _touches_live_archive(path: Path, protected: frozenset[Path]) -> bool:
    """True when deleting ``path`` would remove or contain a live archive target."""
    try:
        resolved = path.resolve()
    except OSError:
        return True
    if resolved in protected:
        return True
    for prot in protected:
        try:
            prot_res = prot if prot.is_absolute() else prot.resolve()
            prot_res.relative_to(resolved)
            return True
        except (ValueError, OSError):
            continue
    return False


def _marker_active(path: Path, *, max_age_s: float) -> bool:
    try:
        if not path.is_file():
            return False
        age = time.time() - path.stat().st_mtime
        return age <= max_age_s
    except OSError:
        return False


def sync_pull_in_progress_markers(data_dir: Path) -> list[Path]:
    """Legacy + per-invocation sync-pull markers under ``data_dir``."""
    out: list[Path] = []
    if not data_dir.is_dir():
        return out
    try:
        entries = list(data_dir.iterdir())
    except OSError:
        return out
    for entry in entries:
        name = entry.name
        if name == SYNC_PULL_IN_PROGRESS_NAME or name.startswith(SYNC_PULL_IN_PROGRESS_PREFIX):
            if entry.is_file() and not entry.is_symlink():
                out.append(entry)
    return out


def migrate_in_progress_markers(data_dir: Path) -> list[Path]:
    """Legacy fixed + per-invocation migrate markers under ``data_dir``."""
    out: list[Path] = []
    if not data_dir.is_dir():
        return out
    try:
        entries = list(data_dir.iterdir())
    except OSError:
        return out
    for entry in entries:
        name = entry.name
        if name == MIGRATE_IN_PROGRESS_NAME or name.startswith(MIGRATE_IN_PROGRESS_PREFIX):
            if entry.is_file() and not entry.is_symlink():
                out.append(entry)
    return out


def activity_blocks_housekeeping(settings: Settings) -> str | None:
    """Return a reason string when migrate/backup/sync-pull appears active."""
    data_dir = settings.data_dir
    backups_dir = settings.backups_dir
    # Backup marker: allow up to orphan_tmp_min_age so long backups are protected.
    max_age = max(float(settings.orphan_tmp_min_age_hours) * 3600.0, 3600.0)
    for marker in backup_in_progress_markers(backups_dir):
        if marker_lock_held(marker) or _marker_active(marker, max_age_s=max_age):
            return "backup_in_progress"
    for marker in migrate_in_progress_markers(data_dir):
        if marker_lock_held(marker) or _marker_active(marker, max_age_s=max_age):
            return "migrate_in_progress"
    for marker in sync_pull_in_progress_markers(data_dir):
        if marker_lock_held(marker) or _marker_active(marker, max_age_s=max_age):
            return "sync_pull_in_progress"
    return None


def write_activity_marker(path: Path) -> None:
    """Write a marker file; refuse symlink/junction paths (no follow-truncate)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if _is_linkish(path):
        raise OSError(f"refusing linkish activity marker: {path}")
    # O_EXCL-style: open without following links when possible.
    import os

    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(str(path), flags, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(f"{_utcnow().isoformat()}\n")


def clear_activity_marker(path: Path) -> None:
    if _is_linkish(path):
        return
    with contextlib.suppress(OSError):
        path.unlink(missing_ok=True)


@dataclass
class _SyncPullMarker:
    path: Path
    _fh: Any | None = None

    def close(self) -> None:
        from slack_cache_mcp.backup import _unlock

        if self._fh is not None:
            _unlock(self._fh)
            with contextlib.suppress(OSError):
                self._fh.close()
            self._fh = None
        clear_activity_marker(self.path)


def _begin_locked_marker(path: Path) -> _SyncPullMarker:
    """Write ``path`` and hold an exclusive lock until ``.close()``."""
    from slack_cache_mcp.backup import _try_lock

    write_activity_marker(path)
    fh: Any | None = None
    try:
        candidate = path.open("a+b")
        if _try_lock(candidate):
            fh = candidate
        else:
            with contextlib.suppress(OSError):
                candidate.close()
    except OSError:
        fh = None
    return _SyncPullMarker(path=path, _fh=fh)


def begin_sync_pull_marker(data_dir: Path) -> _SyncPullMarker:
    """Write a unique locked sync-pull marker; caller must ``.close()`` it."""
    import os
    import uuid

    data_dir.mkdir(parents=True, exist_ok=True)
    stamp = f"{os.getpid()}-{uuid.uuid4().hex[:8]}"
    path = data_dir / f"{SYNC_PULL_IN_PROGRESS_PREFIX}{stamp}"
    return _begin_locked_marker(path)


def begin_migrate_marker(data_dir: Path) -> _SyncPullMarker:
    """Per-invocation locked migrate marker for the full repair window.

    Unique paths so overlapping migrations cannot clear each other's marker.
    """
    import os
    import uuid

    data_dir.mkdir(parents=True, exist_ok=True)
    stamp = f"{os.getpid()}-{uuid.uuid4().hex[:8]}"
    path = data_dir / f"{MIGRATE_IN_PROGRESS_PREFIX}{stamp}"
    return _begin_locked_marker(path)


def end_sync_pull_marker(marker: _SyncPullMarker | Path) -> None:
    if isinstance(marker, _SyncPullMarker):
        marker.close()
        return
    clear_activity_marker(marker)


end_migrate_marker = end_sync_pull_marker


def integrity_status(db_path: Path) -> str:
    """Return ``ok``, ``corrupt``, or ``unverifiable`` (busy/lock/IO — never delete)."""
    if not db_path.is_file() or _is_linkish(db_path):
        return "corrupt"
    try:
        size = db_path.stat().st_size
    except OSError:
        return "unverifiable"
    # Empty files report integrity_check=ok in SQLite — never treat as a keeper.
    if size <= 0:
        return "corrupt"
    try:
        uri = db_path.resolve().as_uri()
        uri = f"{uri}&mode=ro" if "?" in uri else f"{uri}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=1.0)
        try:
            row = conn.execute("PRAGMA integrity_check").fetchone()
            if row is not None and row[0] == "ok":
                return "ok"
            return "corrupt"
        finally:
            conn.close()
    except sqlite3.DatabaseError as exc:
        msg = str(exc).lower()
        if "locked" in msg or "busy" in msg:
            return "unverifiable"
        # "file is not a database" / malformed → safe to treat as corrupt.
        if "not a database" in msg or "malformed" in msg or "corrupt" in msg:
            return "corrupt"
        return "unverifiable"
    except OSError:
        return "unverifiable"
    except Exception:
        return "unverifiable"


def integrity_ok(db_path: Path) -> bool:
    """True only when integrity_check returns ok (not locked/unverifiable)."""
    return integrity_status(db_path) == "ok"


def _parse_backup_label(name: str) -> str | None:
    """Extract label from ``archive-{label}-{stamp}.db``; None if unlabeled/invalid."""
    lower = name.lower()
    if not lower.endswith(".db") or lower.endswith(".db.tmp"):
        return None
    stem = name[: -len(".db")]
    if not stem.lower().startswith("archive-"):
        return None
    rest = stem[len("archive-") :]
    m = _BACKUP_STAMP_RE.search(rest)
    if not m:
        return None
    if m.start() == 0:
        return None  # archive-{stamp}.db
    prefix = rest[: m.start()].rstrip("-")
    return prefix or None


def _backup_mtime(path: Path) -> float:
    try:
        return float(path.stat().st_mtime)
    except OSError:
        return 0.0


def _read_meta_backup_paths(archive_db: Path) -> dict[str, str]:
    """Best-effort meta *_backup_path reads; missing archive or keys → empty."""
    out: dict[str, str] = {}
    if not archive_db.is_file():
        return out
    try:
        uri = archive_db.resolve().as_uri()
        uri = f"{uri}&mode=ro" if "?" in uri else f"{uri}?mode=ro"
        conn = sqlite3.connect(uri, uri=True)
        try:
            for key in _META_BACKUP_KEYS:
                row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
                if row and row[0]:
                    out[key] = str(row[0])
            # Grace timestamps written after successful migrate.
            for key in (
                "issue23_v10_backup_prune_after",
                "issue25_v11_backup_prune_after",
            ):
                row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
                if row and row[0]:
                    out[key] = str(row[0])
        finally:
            conn.close()
    except Exception:
        return out
    return out


def _parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    text = value.strip()
    if not text:
        return None
    with contextlib.suppress(ValueError):
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        return datetime.fromisoformat(text)
    return None


def _collect_orphan_tmp(
    settings: Settings,
    *,
    now: float,
) -> list[CleanupCandidate]:
    """Stale ``*.db.tmp`` (+ WAL/SHM) and abandoned verify/tmp dirs."""
    data_dir = settings.data_dir
    min_age_s = float(settings.orphan_tmp_min_age_hours) * 3600.0
    out: list[CleanupCandidate] = []
    if not data_dir.is_dir():
        return out

    # Walk only data_dir top-level + backups/ (never models/mirror/vault/scripts).
    search_roots: list[Path] = [data_dir]
    if settings.backups_dir.is_dir():
        search_roots.append(settings.backups_dir)

    seen: set[Path] = set()
    for root in search_roots:
        if not _safe_under_data_dir(root, data_dir) and root != data_dir:
            continue
        try:
            entries = list(root.iterdir())
        except OSError:
            continue
        for entry in entries:
            if entry in seen:
                continue
            seen.add(entry)
            if not _safe_under_data_dir(entry, data_dir):
                continue
            if _is_live_archive_sidecar(entry, data_dir):
                continue
            name = entry.name
            # Skip protected top-level dirs entirely (except backups contents via root).
            if root == data_dir and name.lower() in {n.lower() for n in _PROTECTED_TOP}:
                if name.lower() != "backups":
                    continue

            # Orphan .db.tmp (+ sidecars)
            if entry.is_file() and name.lower().endswith(".db.tmp"):
                try:
                    age = now - entry.stat().st_mtime
                except OSError:
                    continue
                if age < min_age_s:
                    continue
                # Skip when a *live* marker (lock held or fresh mtime) names this tmp.
                # Stale crash markers (unlocked + old) do not shield forever.
                skip_tmp = False
                marker_max = max(min_age_s, 3600.0)
                for marker in backup_in_progress_markers(settings.backups_dir):
                    live = marker_lock_held(marker) or _marker_active(marker, max_age_s=marker_max)
                    if not live:
                        continue
                    with contextlib.suppress(OSError):
                        if name in marker.read_text(encoding="utf-8"):
                            skip_tmp = True
                            break
                if skip_tmp:
                    continue
                size = _path_size(entry)
                out.append(
                    CleanupCandidate(
                        path=entry,
                        size_bytes=size,
                        reason="orphan_db_tmp",
                        category="orphan_tmp",
                    )
                )
                for side in (Path(str(entry) + "-wal"), Path(str(entry) + "-shm")):
                    if side.is_file() and _safe_under_data_dir(side, data_dir):
                        out.append(
                            CleanupCandidate(
                                path=side,
                                size_bytes=_path_size(side),
                                reason="orphan_db_tmp_sidecar",
                                category="orphan_tmp",
                            )
                        )
                continue

            # Raw -wal/-shm without matching .db, including orphaned .db.tmp-wal/shm
            # left after the parent .db.tmp disappeared (never live archive sidecars).
            lower = name.lower()
            is_wal_shm = (
                lower.endswith(".db-wal")
                or lower.endswith(".db-shm")
                or lower.endswith(".db.tmp-wal")
                or lower.endswith(".db.tmp-shm")
                or lower.endswith(".tmp-wal")
                or lower.endswith(".tmp-shm")
            )
            if entry.is_file() and is_wal_shm:
                if _is_live_archive_sidecar(entry, data_dir):
                    continue
                base = name[: -len("-wal")] if lower.endswith("-wal") else name[: -len("-shm")]
                sibling = entry.with_name(base)
                # e.g. archive-x.db.tmp-wal → parent archive-x.db.tmp
                if sibling.is_file():
                    continue
                try:
                    age = now - entry.stat().st_mtime
                except OSError:
                    continue
                if age < min_age_s:
                    continue
                out.append(
                    CleanupCandidate(
                        path=entry,
                        size_bytes=_path_size(entry),
                        reason="orphan_wal_shm_without_db",
                        category="orphan_wal",
                    )
                )
                continue

            # Abandoned verify/tmp dirs at data_dir top level.
            # Use descendant freshness: dir mtime does not bump when a child updates.
            if (
                root == data_dir
                and entry.is_dir()
                and not entry.is_symlink()
                and _VERIFY_DIR_RE.match(name)
            ):
                if not _verify_dir_abandoned(entry, now=now, min_age_s=min_age_s):
                    continue
                out.append(
                    CleanupCandidate(
                        path=entry,
                        size_bytes=_path_size(entry),
                        reason="abandoned_temp_verify_dir",
                        category="orphan_dir",
                    )
                )
    return out


def _collect_retention_candidates(
    settings: Settings,
    *,
    now_dt: datetime,
) -> tuple[list[CleanupCandidate], list[dict[str, Any]]]:
    """Select backup files/folders to prune; return (candidates, kept summaries)."""
    data_dir = settings.data_dir
    backups_dir = settings.backups_dir
    keep_n = max(int(settings.backup_keep_per_schema), 0)
    max_age = timedelta(days=max(int(settings.backup_max_age_days), 0))
    candidates: list[CleanupCandidate] = []
    kept: list[dict[str, Any]] = []
    # Exclude live archive alias targets from inventory *before* keep-N so a
    # symlinked newest backup cannot fill the quota and age-prune the only
    # independent rollback.
    live_protected = _live_archive_protected_resolved(data_dir, archive_db=settings.archive_db)

    # Group product backups under backups/: label -> [(mtime, path)]
    by_label: dict[str, list[tuple[float, Path]]] = {}
    if backups_dir.is_dir() and _safe_under_data_dir(backups_dir, data_dir):
        try:
            entries = list(backups_dir.iterdir())
        except OSError:
            entries = []
        for entry in entries:
            if not entry.is_file() or entry.is_symlink():
                continue
            if not _safe_under_data_dir(entry, data_dir):
                continue
            if not entry.name.lower().endswith(".db"):
                continue
            if entry.name.lower().endswith(".db.tmp"):
                continue
            if _touches_live_archive(entry, live_protected):
                kept.append(
                    {
                        "path": str(entry),
                        "label": _parse_backup_label(entry.name) or "_unlabeled",
                        "reason": "live_archive_protected",
                    }
                )
                continue
            label = _parse_backup_label(entry.name) or "_unlabeled"
            by_label.setdefault(label, []).append((_backup_mtime(entry), entry))

    meta = _read_meta_backup_paths(settings.archive_db)
    # Migration backups: protected until prune_after; eligible after it passes.
    migrate_past_grace: dict[Path, str] = {}
    migrate_in_grace: set[Path] = set()
    for meta_key, prune_key, migrate_reason in (
        (
            "issue23_v10_backup_path",
            "issue23_v10_backup_prune_after",
            "migrate_backup_past_grace",
        ),
        (
            "issue25_v11_backup_path",
            "issue25_v11_backup_prune_after",
            "migrate_backup_past_grace",
        ),
    ):
        raw = meta.get(meta_key) or ""
        if not raw:
            continue
        path = Path(raw)
        # Tolerate missing files: nothing to prune, pointer may already be stale.
        if not path.is_file():
            continue
        if not _safe_under_data_dir(path, data_dir):
            continue
        if _touches_live_archive(path, live_protected):
            kept.append(
                {
                    "path": str(path),
                    "label": "migrate",
                    "reason": "live_archive_protected",
                }
            )
            continue
        prune_after = _parse_iso(meta.get(prune_key))
        if prune_after is None:
            continue
        resolved = path.resolve()
        if now_dt >= prune_after:
            migrate_past_grace[resolved] = migrate_reason
        else:
            migrate_in_grace.add(resolved)

    queued: set[Path] = set()
    for label, items in by_label.items():
        items.sort(key=lambda t: t[0], reverse=True)
        # Walk newest→oldest until keep_n *verified* keepers. Corrupt newest must
        # not cause every older (still valid) rollback to be deleted.
        keepers: list[Path] = []
        grace_hold: set[Path] = set()
        unverify_hold: set[Path] = set()
        for _mtime, path in items:
            resolved = path.resolve()
            if resolved in migrate_past_grace:
                # Past grace: not a keeper; pruned below even if newest.
                continue
            if resolved in migrate_in_grace:
                # Grace never fills keep_n (so expiry cannot leave zero rollbacks).
                grace_hold.add(resolved)
                kept.append(
                    {
                        "path": str(path),
                        "label": label,
                        "reason": "migrate_grace_protected",
                    }
                )
                continue
            # Once we have keep_n *verified* keepers, skip further integrity scans
            # (second pass age-gates the rest and only verifies when pruning).
            if len(keepers) >= keep_n:
                continue
            status = integrity_status(path)
            if status == "corrupt":
                candidates.append(
                    CleanupCandidate(
                        path=path,
                        size_bytes=_path_size(path),
                        reason="backup_integrity_failed",
                        category="retention",
                    )
                )
                queued.add(resolved)
                continue
            if status == "unverifiable":
                # Hold without filling keep_n so a locked newest cannot displace
                # a verified older rollback.
                unverify_hold.add(resolved)
                kept.append(
                    {
                        "path": str(path),
                        "label": label,
                        "reason": "unverifiable_kept",
                    }
                )
                continue
            keepers.append(path)
            kept.append(
                {
                    "path": str(path),
                    "label": label,
                    "reason": "newest_per_schema",
                }
            )
        keeper_set = {p.resolve() for p in keepers}
        for mtime, path in items:
            resolved = path.resolve()
            if (
                resolved in keeper_set
                or resolved in queued
                or resolved in grace_hold
                or resolved in unverify_hold
            ):
                continue
            if resolved in migrate_in_grace:
                kept.append(
                    {
                        "path": str(path),
                        "label": label,
                        "reason": "migrate_grace_protected",
                    }
                )
                continue
            age = now_dt - datetime.fromtimestamp(mtime, tz=UTC)
            prune_reason: str | None = None
            if resolved in migrate_past_grace:
                prune_reason = migrate_past_grace[resolved]
            elif age > max_age:
                # Beyond keep-N *and* past age window (young extras stay).
                prune_reason = f"older_than_{settings.backup_max_age_days}d"
            if prune_reason is None:
                kept.append(
                    {
                        "path": str(path),
                        "label": label,
                        "reason": "within_age_and_keep",
                    }
                )
                continue
            # Never delete a backup we could not verify (busy/lock).
            if integrity_status(path) == "unverifiable":
                kept.append(
                    {
                        "path": str(path),
                        "label": label,
                        "reason": "unverifiable_kept",
                    }
                )
                continue
            candidates.append(
                CleanupCandidate(
                    path=path,
                    size_bytes=_path_size(path),
                    reason=prune_reason,
                    category="retention",
                )
            )
            queued.add(resolved)

    # Legacy deploy folders backup-pre-issue* at data_dir root.
    if data_dir.is_dir():
        try:
            top = list(data_dir.iterdir())
        except OSError:
            top = []
        legacy: list[tuple[float, Path]] = []
        for entry in top:
            if not entry.is_dir() or entry.is_symlink():
                continue
            if not _LEGACY_BACKUP_DIR_RE.match(entry.name):
                continue
            if not _safe_under_data_dir(entry, data_dir):
                continue
            if _touches_live_archive(entry, live_protected):
                kept.append(
                    {
                        "path": str(entry),
                        "label": "legacy_pre_issue",
                        "reason": "live_archive_protected",
                    }
                )
                continue
            legacy.append((_backup_mtime(entry), entry))
        legacy.sort(key=lambda t: t[0], reverse=True)
        # Walk newest→oldest until keep_n *integrity-ok* folders.
        # Folder status considers *all* archives so a corrupt newest sibling
        # does not wipe a healthy older archive in the same folder.
        legacy_keepers: list[Path] = []
        legacy_queued: set[Path] = set()
        legacy_hold: set[Path] = set()
        for _mtime, entry in legacy:
            # Fill keep_n first; skip integrity scans for extras (age pass verifies).
            if len(legacy_keepers) >= keep_n:
                continue
            status = _legacy_folder_status(entry)
            if status == "no_archive":
                legacy_hold.add(entry.resolve())
                kept.append(
                    {
                        "path": str(entry),
                        "label": "legacy_pre_issue",
                        "reason": "legacy_no_archive_hold",
                    }
                )
                continue
            if status == "corrupt":
                candidates.append(
                    CleanupCandidate(
                        path=entry,
                        size_bytes=_path_size(entry),
                        reason="legacy_backup_integrity_failed",
                        category="legacy_backup_dir",
                    )
                )
                legacy_queued.add(entry.resolve())
                continue
            if status == "unverifiable":
                legacy_hold.add(entry.resolve())
                kept.append(
                    {
                        "path": str(entry),
                        "label": "legacy_pre_issue",
                        "reason": "unverifiable_kept",
                    }
                )
                continue
            legacy_keepers.append(entry)
            kept.append(
                {
                    "path": str(entry),
                    "label": "legacy_pre_issue",
                    "reason": "newest_legacy_keep_n",
                }
            )
        legacy_keeper_set = {p.resolve() for p in legacy_keepers}
        for mtime, entry in legacy:
            resolved = entry.resolve()
            if (
                resolved in legacy_keeper_set
                or resolved in legacy_queued
                or resolved in legacy_hold
            ):
                continue
            age = now_dt - datetime.fromtimestamp(mtime, tz=UTC)
            if age <= max_age:
                kept.append(
                    {
                        "path": str(entry),
                        "label": "legacy_pre_issue",
                        "reason": "within_age_legacy",
                    }
                )
                continue
            status = _legacy_folder_status(entry)
            if status == "no_archive":
                kept.append(
                    {
                        "path": str(entry),
                        "label": "legacy_pre_issue",
                        "reason": "legacy_no_archive_hold",
                    }
                )
                continue
            if status == "unverifiable":
                kept.append(
                    {
                        "path": str(entry),
                        "label": "legacy_pre_issue",
                        "reason": "unverifiable_kept",
                    }
                )
                continue
            candidates.append(
                CleanupCandidate(
                    path=entry,
                    size_bytes=_path_size(entry),
                    reason=(
                        "legacy_backup_integrity_failed"
                        if status == "corrupt"
                        else f"older_than_{settings.backup_max_age_days}d"
                    ),
                    category="legacy_backup_dir",
                )
            )

    return candidates, kept


def _legacy_archive_dbs(folder: Path) -> list[Path]:
    """All recognized archives under a legacy folder (newest first)."""
    out: list[Path] = []
    seen: set[str] = set()
    direct = folder / "archive.db"
    if direct.is_file() and not direct.is_symlink() and not _is_linkish(direct):
        out.append(direct)
        seen.add(direct.name.lower())
    matches = sorted(
        (
            p
            for p in folder.glob("archive-*.db")
            if p.is_file()
            and not p.is_symlink()
            and not _is_linkish(p)
            and not p.name.lower().endswith(".db.tmp")
        ),
        key=_backup_mtime,
        reverse=True,
    )
    for p in matches:
        key = p.name.lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(p)
    return out


def _legacy_archive_db(folder: Path) -> Path | None:
    """Prefer archive.db, else newest archive-*.db under a legacy backup folder."""
    dbs = _legacy_archive_dbs(folder)
    return dbs[0] if dbs else None


def _legacy_folder_status(folder: Path) -> str:
    """Folder status across *all* archives.

    ``unverifiable`` wins over ``ok`` (do not wipe a folder that still has a
    locked/unreadable sibling). ``ok`` only overrides pure ``corrupt``.
    """
    dbs = _legacy_archive_dbs(folder)
    if not dbs:
        return "no_archive"
    saw_ok = False
    saw_unverifiable = False
    for archive in dbs:
        status = integrity_status(archive)
        if status == "ok":
            saw_ok = True
        elif status == "unverifiable":
            saw_unverifiable = True
    if saw_unverifiable:
        return "unverifiable"
    if saw_ok:
        return "ok"
    return "corrupt"


def plan_cleanup(settings: Settings) -> CleanupReport:
    """List every cleanup candidate with size and reason (no deletes)."""
    report = CleanupReport(dry_run=True)
    block = activity_blocks_housekeeping(settings)
    if block:
        report.skipped_reason = block
        return report

    now = time.time()
    now_dt = _utcnow()
    orphans = _collect_orphan_tmp(settings, now=now)
    retention, kept = _collect_retention_candidates(settings, now_dt=now_dt)
    protected = _live_archive_protected_resolved(settings.data_dir, archive_db=settings.archive_db)
    # Deduplicate by resolved path; never queue live archive alias targets.
    seen: set[str] = set()
    for c in [*orphans, *retention]:
        if _touches_live_archive(c.path, protected):
            kept.append(
                {
                    "path": str(c.path),
                    "label": "_live_archive",
                    "reason": "live_archive_protected",
                }
            )
            continue
        key = str(c.path.resolve()) if c.path.exists() else str(c.path)
        if key in seen:
            continue
        seen.add(key)
        report.candidates.append(c)
    report.kept = kept
    return report


def _delete_candidate(path: Path, data_dir: Path, *, archive_db: Path | None = None) -> None:
    if not _safe_under_data_dir(path, data_dir):
        raise PermissionError("path_escape")
    if _is_live_archive_sidecar(path, data_dir):
        raise PermissionError("live_archive_protected")
    protected = _live_archive_protected_resolved(data_dir, archive_db=archive_db)
    if _touches_live_archive(path, protected):
        raise PermissionError("live_archive_protected")
    # Refuse protected top-level names.
    try:
        if path.parent.resolve() == data_dir.resolve() and path.name in _PROTECTED_TOP:
            raise PermissionError("protected_top_level")
    except OSError as exc:
        raise PermissionError("resolve_failed") from exc
    if path.is_symlink() or _is_linkish(path, up_to=data_dir):
        raise PermissionError("symlink_refused")
    if path.is_dir():
        shutil.rmtree(path)
    elif path.is_file():
        path.unlink()
    else:
        # Missing is fine (race / already pruned).
        return


def run_cleanup(
    settings: Settings,
    *,
    dry_run: bool = True,
    force: bool = False,
) -> CleanupReport:
    """Plan and optionally apply cleanup. Default is dry-run (no deletes)."""
    report = plan_cleanup(settings)
    report.dry_run = dry_run
    if report.skipped_reason and not force:
        return report
    if dry_run:
        return report

    data_dir = settings.data_dir
    now = time.time()
    min_age_s = float(settings.orphan_tmp_min_age_hours) * 3600.0
    for cand in report.candidates:
        try:
            # Revalidate verify/tmp workspaces: activity may have resumed after plan.
            if cand.category == "orphan_dir" and cand.reason == "abandoned_temp_verify_dir":
                if not _verify_dir_abandoned(cand.path, now=now, min_age_s=min_age_s):
                    report.kept.append(
                        {
                            "path": str(cand.path),
                            "label": "_verify_dir",
                            "reason": "verify_dir_still_active",
                        }
                    )
                    continue
            _delete_candidate(cand.path, data_dir, archive_db=settings.archive_db)
            report.deleted.append(cand.as_dict())
        except Exception as exc:
            report.errors.append(
                {
                    "path": str(cand.path),
                    "error": type(exc).__name__,
                    "detail": str(exc)[:200],
                }
            )
    return report


def data_dir_size_report(settings: Settings) -> dict[str, Any]:
    """Categorize data-dir disk use and warn when over budget."""
    data_dir = settings.data_dir
    categories = {
        "live_archive": 0,
        "live_wal_shm": 0,
        "backups": 0,
        "legacy_backup_dirs": 0,
        "orphan_tmp": 0,
        "models": 0,
        "mirror": 0,
        "vault": 0,
        "logs": 0,
        "scripts": 0,
        "other": 0,
    }
    if not data_dir.is_dir():
        return {
            "data_dir": str(data_dir),
            "categories": categories,
            "total_bytes": 0,
            "budget_bytes": _budget_bytes(settings, live_archive_bytes=0),
            "over_budget": False,
            "warnings": ["data_dir_missing"],
        }

    warnings: list[str] = []
    try:
        entries = list(data_dir.iterdir())
    except OSError as exc:
        return {
            "data_dir": str(data_dir),
            "categories": categories,
            "total_bytes": 0,
            "budget_bytes": 0,
            "over_budget": False,
            "warnings": [f"listdir_error:{type(exc).__name__}"],
        }

    for entry in entries:
        if not _safe_under_data_dir(entry, data_dir) and entry.name.lower() not in {
            n.lower() for n in _PROTECTED_TOP
        }:
            # Count linkish escapes under other but never follow into them for delete.
            warnings.append(f"skipped_unsafe:{entry.name}")
            continue
        name = entry.name
        lower = name.lower()
        size = _path_size(entry)
        if lower == "archive.db":
            categories["live_archive"] += size
        elif lower in {"archive.db-wal", "archive.db-shm"}:
            categories["live_wal_shm"] += size
        elif lower == "backups":
            categories["backups"] += size
        elif _LEGACY_BACKUP_DIR_RE.match(name):
            categories["legacy_backup_dirs"] += size
        elif lower == "models":
            categories["models"] += size
        elif lower == "mirror":
            categories["mirror"] += size
        elif lower == "vault":
            categories["vault"] += size
        elif lower == "logs":
            categories["logs"] += size
        elif lower == "scripts":
            categories["scripts"] += size
        elif lower.endswith(".db.tmp") or lower.endswith(".tmp-wal") or lower.endswith(".tmp-shm"):
            categories["orphan_tmp"] += size
        else:
            categories["other"] += size

    total = sum(categories.values())
    live = categories["live_archive"]
    budget = _budget_bytes(settings, live_archive_bytes=live)
    over = total > budget
    if over:
        warnings.append("data_dir_over_budget")
    return {
        "data_dir": str(data_dir),
        "categories": categories,
        "total_bytes": total,
        "budget_bytes": budget,
        "over_budget": over,
        "warnings": warnings,
    }


def _budget_bytes(settings: Settings, *, live_archive_bytes: int) -> int:
    if settings.data_dir_budget_bytes is not None:
        return int(settings.data_dir_budget_bytes)
    scaled = int(live_archive_bytes * float(settings.data_dir_budget_live_multiplier))
    return max(scaled, int(settings.data_dir_budget_min_bytes))


def rotate_oversized_logs(settings: Settings) -> dict[str, Any]:
    """Cap log file growth for non-daemon logs exceeding log_max_bytes.

    ``daemon.log`` is owned by ``TimedRotatingFileHandler`` — never rename it
    here (Unix would detach the open FD; Windows can fail the rename while open).
    Other logs use copy-then-truncate so writers keep the same path.
    """
    logs_dir = settings.logs_dir
    max_bytes = int(settings.log_max_bytes)
    keep = max(int(settings.log_backup_count), 1)
    rotated: list[str] = []
    if not logs_dir.is_dir() or not _safe_under_data_dir(logs_dir, settings.data_dir):
        return {"rotated": rotated}
    try:
        files = list(logs_dir.iterdir())
    except OSError:
        return {"rotated": rotated}
    for path in files:
        if not path.is_file() or path.is_symlink():
            continue
        if not path.name.endswith(".log"):
            continue
        # Active daemon log + its midnight archives: TimedRotatingFileHandler owns them.
        if path.name == "daemon.log" or re.match(r"^daemon-\d{8}\.log$", path.name, re.IGNORECASE):
            continue
        # Never re-rotate already-timestamped size archives.
        rotated_match = _ROTATED_LOG_RE.match(path.name)
        if rotated_match:
            continue
        if not _safe_under_data_dir(path, settings.data_dir):
            continue
        try:
            size = path.stat().st_size
        except OSError:
            continue
        if size <= max_bytes:
            continue
        family = path.stem  # e.g. evening-push
        stamp = _utcnow().strftime("%Y%m%d-%H%M%S")
        dest = path.with_name(f"{family}-{stamp}.log")
        # Refuse existing dest (esp. symlink escape); create exclusively then copy.
        if dest.exists() or _is_linkish(dest):
            continue
        if not _safe_under_data_dir(dest, settings.data_dir):
            continue
        try:
            import os

            try:
                src_mode = path.stat().st_mode & 0o777
            except OSError:
                src_mode = 0o600
            fd = os.open(str(dest), os.O_CREAT | os.O_EXCL | os.O_WRONLY, src_mode or 0o600)
            with os.fdopen(fd, "wb") as out_fh, path.open("rb") as in_fh:
                shutil.copyfileobj(in_fh, out_fh)
            with contextlib.suppress(OSError):
                os.chmod(dest, src_mode or 0o600)
            # Truncate in place so any open writer keeps the same inode/path.
            with path.open("wb"):
                pass
            rotated.append(str(dest))
        except FileExistsError:
            # Another rotator won the same-second name; do not unlink their archive.
            continue
        except OSError:
            # Only remove a dest we created in this attempt (not a peer's file).
            with contextlib.suppress(OSError):
                if dest.exists() and not _is_linkish(dest) and dest.stat().st_size == 0:
                    dest.unlink(missing_ok=True)
            continue
        # Prune excess archives for this family only (family-YYYYMMDD-HHMMSS.log).
        siblings: list[Path] = []
        for p in logs_dir.iterdir():
            if not p.is_file() or p.is_symlink():
                continue
            m = _ROTATED_LOG_RE.match(p.name)
            if m is not None and m.group(1) == family:
                siblings.append(p)
        siblings.sort(key=lambda p: p.stat().st_mtime if p.exists() else 0, reverse=True)
        for old in siblings[keep:]:
            with contextlib.suppress(OSError):
                if _safe_under_data_dir(old, settings.data_dir):
                    old.unlink()
    return {"rotated": rotated}


def should_run_housekeeping(settings: Settings, *, now: float | None = None) -> bool:
    if not settings.housekeeping_enabled:
        return False
    state = settings.data_dir / HOUSEKEEP_STATE_NAME
    ts = now if now is not None else time.time()
    try:
        if not state.is_file() or _is_linkish(state):
            return True
        lines = state.read_text(encoding="utf-8").strip().splitlines()
        if not lines:
            return True
        last = float(lines[0])
        return (ts - last) >= float(settings.housekeeping_interval_s)
    except (OSError, ValueError, IndexError):
        return True


def mark_housekeeping_ran(settings: Settings, *, now: float | None = None) -> None:
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    ts = now if now is not None else time.time()
    state = settings.data_dir / HOUSEKEEP_STATE_NAME
    if _is_linkish(state):
        return
    with contextlib.suppress(OSError):
        import os

        flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        fd = os.open(str(state), flags, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(f"{ts}\n{_utcnow().isoformat()}\n")


def run_daemon_housekeeping(
    settings: Settings,
    *,
    force: bool = False,
) -> dict[str, Any]:
    """Quiet housekeeping for the daemon: orphan sweep + retention + log rotate.

    Skips when migrate/backup/sync-pull markers are active. Never raises.
    """
    result: dict[str, Any] = {"ok": True, "ran": False}
    try:
        if not settings.housekeeping_enabled:
            result["skipped_reason"] = "disabled"
            return result
        if not force and not should_run_housekeeping(settings):
            result["skipped_reason"] = "interval_not_elapsed"
            return result
        block = activity_blocks_housekeeping(settings)
        if block:
            result["skipped_reason"] = block
            return result
        log_rot = rotate_oversized_logs(settings)
        cleanup = run_cleanup(settings, dry_run=False, force=False)
        mark_housekeeping_ran(settings)
        result.update(
            {
                "ran": True,
                "log_rotation": log_rot,
                "cleanup": cleanup.as_dict(),
                "sizes": data_dir_size_report(settings),
            }
        )
        return result
    except Exception as exc:
        return {
            "ok": False,
            "ran": False,
            "error": type(exc).__name__,
            "detail": str(exc)[:200],
        }


def set_migrate_backup_prune_after(
    conn: Any,
    *,
    meta_key: str,
    grace_hours: float,
) -> str:
    """Write ISO prune-after timestamp for a migrate backup meta key.

    ``meta_key`` is the backup_path key (e.g. issue25_v11_backup_path);
    stores sibling ``{meta_key with _path -> _prune_after}``.
    """
    prune_key = meta_key.replace("_backup_path", "_backup_prune_after")
    when = (_utcnow() + timedelta(hours=float(grace_hours))).isoformat().replace("+00:00", "Z")
    conn.execute(
        """
        INSERT INTO meta(key, value) VALUES (?, ?)
        ON CONFLICT(key) DO UPDATE SET value=excluded.value
        """,
        (prune_key, when),
    )
    return when
