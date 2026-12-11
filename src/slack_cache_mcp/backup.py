"""SQLite backup-API snapshot of archive.db (PLAN §12.2 / slackpipe pattern)."""

from __future__ import annotations

import contextlib
import os
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

# Per-process marker so concurrent backups cannot clear each other's in-progress signal.
# Legacy single-file name still recognized by housekeeping.
BACKUP_IN_PROGRESS_NAME = ".backup.in_progress"
BACKUP_IN_PROGRESS_PREFIX = ".backup.in_progress."


def _utc_stamp() -> str:
    # Milliseconds avoid same-second collisions when v10 and v11 back up in one upgrade.
    return datetime.now(UTC).strftime("%Y%m%d-%H%M%S-%f")[:-3]


def _connect_readonly(path: Path) -> sqlite3.Connection:
    """Open SQLite read-only with a URI-safe path (spaces/special chars on Windows)."""
    # Path.as_uri() percent-encodes; append mode=ro for the sqlite URI query.
    uri = path.resolve().as_uri()
    uri = f"{uri}&mode=ro" if "?" in uri else f"{uri}?mode=ro"
    return sqlite3.connect(uri, uri=True)


def _unlink_tmp_tree(tmp: Path) -> None:
    """Best-effort remove a failed backup .db.tmp and any SQLite WAL/SHM sidecars."""
    for path in (tmp, Path(str(tmp) + "-wal"), Path(str(tmp) + "-shm")):
        with contextlib.suppress(OSError):
            path.unlink(missing_ok=True)


def backup_in_progress_markers(backups_dir: Path) -> list[Path]:
    """Return active-looking backup marker paths under ``backups_dir``."""
    out: list[Path] = []
    if not backups_dir.is_dir():
        return out
    try:
        entries = list(backups_dir.iterdir())
    except OSError:
        return out
    for entry in entries:
        name = entry.name
        if name == BACKUP_IN_PROGRESS_NAME or name.startswith(BACKUP_IN_PROGRESS_PREFIX):
            if entry.is_file() and not entry.is_symlink():
                out.append(entry)
    return out


def backup_archive(
    archive_db: Path,
    backups_dir: Path,
    *,
    label: str | None = None,
) -> dict[str, Any]:
    """Copy archive.db via sqlite3 backup API + integrity_check + atomic replace.

    ``label`` (e.g. ``\"v11\"`` or ``\"pre-issue29\"``) is embedded in the
    filename so successive migration / deploy backups do not overwrite each other.
    On failure, any ``.db.tmp`` (+ WAL/SHM) written for this attempt is removed.
    """
    archive_db = Path(archive_db)
    backups_dir = Path(backups_dir)
    if not archive_db.is_file():
        return {"ok": False, "error": "archive_missing", "path": str(archive_db)}

    # Sanitize label for filenames (deploy scripts pass --label pre-issueNN).
    safe_label: str | None = None
    if label is not None:
        cleaned = "".join(c if c.isalnum() or c in "-_" else "-" for c in label.strip())
        cleaned = cleaned.strip("-_")
        if cleaned:
            safe_label = cleaned

    backups_dir.mkdir(parents=True, exist_ok=True)
    stamp = _utc_stamp()
    name = f"archive-{safe_label}-{stamp}.db" if safe_label else f"archive-{stamp}.db"
    dest = backups_dir / name
    tmp = dest.with_suffix(".db.tmp")
    # Unique marker per attempt — concurrent backups must not unlink each other.
    marker = backups_dir / f"{BACKUP_IN_PROGRESS_PREFIX}{os.getpid()}-{stamp}"

    with contextlib.suppress(OSError):
        marker.write_text(f"{tmp.name}\n{datetime.now(UTC).isoformat()}\n", encoding="utf-8")

    src: sqlite3.Connection | None = None
    dst: sqlite3.Connection | None = None
    try:
        src = _connect_readonly(archive_db)
        dst = sqlite3.connect(str(tmp))
        src.backup(dst)
        dst.commit()
        row = dst.execute("PRAGMA integrity_check").fetchone()
        ok = row is not None and row[0] == "ok"
        if not ok:
            dst.close()
            dst = None
            _unlink_tmp_tree(tmp)
            return {
                "ok": False,
                "error": "integrity_check_failed",
                "detail": None if row is None else row[0],
            }
        dst.close()
        dst = None
        tmp.replace(dest)
        return {
            "ok": True,
            "path": str(dest),
            "bytes": dest.stat().st_size,
            "label": safe_label,
        }
    except Exception as exc:
        # Close before unlink — Windows cannot remove an open SQLite file.
        if dst is not None:
            with contextlib.suppress(Exception):
                dst.close()
            dst = None
        _unlink_tmp_tree(tmp)
        return {
            "ok": False,
            "error": type(exc).__name__,
            "detail": str(exc)[:200],
        }
    finally:
        if dst is not None:
            with contextlib.suppress(Exception):
                dst.close()
        if src is not None:
            with contextlib.suppress(Exception):
                src.close()
        with contextlib.suppress(OSError):
            marker.unlink(missing_ok=True)
