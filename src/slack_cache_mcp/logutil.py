"""Structured JSON daemon logs: counts, hashed IDs, durations — never message text/tokens."""

from __future__ import annotations

import hashlib
import json
import logging
import re
from datetime import UTC, datetime
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
from typing import Any


def hash_id(value: str, *, prefix: str = "") -> str:
    """Short irreversible id for logs (e.g. team#3f2a)."""
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:4]
    label = prefix or value[:4]
    return f"{label}#{digest}"


class JsonLineFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        extra = getattr(record, "extra_fields", None)
        if isinstance(extra, dict):
            payload.update(extra)
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, default=str)


def setup_daemon_logging(
    logs_dir: Path,
    *,
    level: int = logging.INFO,
    backup_count: int = 14,
    max_bytes: int | None = None,
) -> logging.Logger:
    logs_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("slackcache.daemon")
    logger.setLevel(level)
    # If setup_daemon_logging() is called multiple times in-process (tests/re-init),
    # make sure we close old handlers to avoid leaking file descriptors.
    for old_handler in list(logger.handlers):
        logger.removeHandler(old_handler)
        try:
            old_handler.close()
        finally:
            pass
    logger.propagate = False
    path = logs_dir / "daemon.log"
    # Timed midnight rotation; optional size cap via housekeeping.rotate_oversized_logs.
    _ = max_bytes  # documented for callers; size rotation is file-based in housekeeping
    handler = TimedRotatingFileHandler(
        path,
        when="midnight",
        backupCount=max(int(backup_count), 1),
        encoding="utf-8",
        utc=True,
    )

    def _daemon_namer(name: str) -> str:
        # Default rotated filename is: <dir>/daemon.log.<YYYYMMDD> (because suffix is appended)
        # Contract/PLAN wants:            <dir>/daemon-<YYYYMMDD>.log
        p = Path(name)
        prefix = "daemon.log."
        if p.name.startswith(prefix):
            date = p.name[len(prefix) :]
            return str(p.with_name(f"daemon-{date}.log"))
        # Fallback: ensure rotated files still end in ".log"
        s = str(p)
        return s.replace(".log", "") + ".log"

    handler.namer = _daemon_namer
    # TimedRotatingFileHandler renames to daemon.log.<suffix>; PLAN wants daemon-YYYYMMDD.log
    handler.suffix = "%Y%m%d"
    # Match custom suffix so backupCount actually prunes daily rotated files.
    handler.extMatch = re.compile(r"^\d{8}(\.\w+)?$", re.ASCII)
    handler.setFormatter(JsonLineFormatter())
    logger.addHandler(handler)
    # Also mirror to stderr for interactive runs
    stream = logging.StreamHandler()
    stream.setFormatter(JsonLineFormatter())
    logger.addHandler(stream)
    return logger


def log_event(logger: logging.Logger, msg: str, **fields: Any) -> None:
    logger.info(msg, extra={"extra_fields": fields})
