"""IdbBackend for Chromium IndexedDB SQLite backing store (copy-then-open)."""

from __future__ import annotations

import base64
import json
import re
import shutil
import sqlite3
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from slack_cache_mcp.desktop.chromium.idb_backend import IdbRecord
from slack_cache_mcp.desktop.chromium.idb_values import unwrap
from slack_cache_mcp.desktop.sanitize import sanitize

# Cap heuristic harvest so a large IndexedDB SQLite store cannot OOM the daemon.
_MAX_ROWS_PER_TABLE = 5_000

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _quote_ident(name: str) -> str:
    """Quote a SQLite identifier; reject NUL / empty names."""
    if not name or "\x00" in name:
        raise ValueError("invalid SQL identifier")
    # Always quote; escape embedded double quotes per SQLite rules.
    return '"' + name.replace('"', '""') + '"'


def _safe_column(name: str, allowed: set[str]) -> str | None:
    """Return quoted column only if it appears in PRAGMA table_info output."""
    if name not in allowed:
        return None
    if not _IDENT_RE.match(name) and '"' in name:
        # Still quote non-plain names that PRAGMA reported.
        pass
    return _quote_ident(name)


def _encode_sqlite_key_part(value: Any) -> dict[str, Any]:
    """Typed JSON-friendly encoding of one SQLite key component (issue #29)."""
    if value is None:
        return {"t": "n", "v": None}
    if isinstance(value, bool):
        return {"t": "i", "v": int(value)}
    if isinstance(value, int):
        return {"t": "i", "v": value}
    if isinstance(value, float):
        return {"t": "f", "v": value}
    if isinstance(value, str):
        return {"t": "s", "v": value}
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {
            "t": "b",
            "v": base64.b64encode(bytes(value)).decode("ascii"),
        }
    return {"t": "s", "v": str(value)}


def _encode_idb_record_key(parts: list[Any]) -> str:
    """Unambiguous record-key string from one or more SQLite key parts."""
    return json.dumps(
        [_encode_sqlite_key_part(p) for p in parts],
        separators=(",", ":"),
        ensure_ascii=False,
    )


def _copy_sqlite_bundle(src_db: Path, dest_dir: Path) -> Path:
    """Copy db + wal/shm/journal siblings into dest_dir; return dest db path."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / src_db.name
    shutil.copy2(src_db, dest)
    for suffix in ("-wal", "-shm", "-journal"):
        sib = Path(str(src_db) + suffix)
        if sib.is_file():
            shutil.copy2(sib, dest_dir / sib.name)
    return dest


def _open_copy_readonly(db_path: Path) -> sqlite3.Connection:
    """Replay WAL on the copy (RW once), then open immutable RO."""
    # Opening RW on the copy applies WAL; never touch the live file.
    rw = sqlite3.connect(str(db_path))
    try:
        rw.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    except sqlite3.Error:
        pass
    finally:
        rw.close()
    uri = f"file:{db_path.as_posix()}?mode=ro&immutable=1"
    return sqlite3.connect(uri, uri=True)


class SqliteIdbBackend:
    """Detect and read SQLite-backed IndexedDB from a mirror copy."""

    def __init__(self, mirror: Path) -> None:
        self.mirror = Path(mirror)
        self._dbs = self._find_sqlite_files()

    def _find_sqlite_files(self) -> list[Path]:
        idb = self.mirror / "IndexedDB"
        found: list[Path] = []
        if not idb.is_dir():
            return found
        for p in idb.rglob("*"):
            if not p.is_file() or p.name == "LOCK":
                continue
            name = p.name
            if name.endswith(("-wal", "-shm", "-journal")):
                continue
            try:
                with open(p, "rb") as fh:
                    head = fh.read(16)
            except OSError:
                continue
            if head.startswith(b"SQLite format 3"):
                found.append(p)
        return found

    def list_databases(self) -> list[str]:
        return [p.stem for p in self._dbs]

    def read_blob(self, ref: int | str) -> bytes | None:
        return None

    def iter_records(
        self,
        database: str | None = None,
        store: str | None = None,
        *,
        include_deleted: bool = True,
    ) -> Iterator[IdbRecord]:
        del include_deleted  # SQLite IDB deleted rows not always retained
        for src in self._dbs:
            db_name = src.stem
            if database is not None and database not in (db_name, src.name):
                continue
            with tempfile.TemporaryDirectory(prefix="slackcache-idb-sqlite-") as tmp:
                dest = _copy_sqlite_bundle(src, Path(tmp))
                try:
                    conn = _open_copy_readonly(dest)
                except sqlite3.Error as exc:
                    yield IdbRecord(
                        database=db_name,
                        store=store or "unknown",
                        key="",
                        value=None,
                        seq=None,
                        state="unknown",
                        source="idb.sqlite",
                        error=f"{type(exc).__name__}: {exc}",
                    )
                    continue
                try:
                    yield from self._scan_conn(conn, db_name=db_name, store=store)
                finally:
                    conn.close()

    def _scan_conn(
        self,
        conn: sqlite3.Connection,
        *,
        db_name: str,
        store: str | None,
    ) -> Iterator[IdbRecord]:
        # Chromium SQLite IDB schema varies; pull BLOB columns heuristically.
        tables = [
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        ]
        for table in tables:
            if not isinstance(table, str) or not table:
                continue
            if store is not None and store != table:
                continue
            try:
                qtable = _quote_ident(table)
                pragma_rows = list(conn.execute(f"PRAGMA table_info({qtable})").fetchall())
                cols = [str(r[1]) for r in pragma_rows if r[1] is not None]
            except (sqlite3.Error, ValueError):
                continue
            allowed = set(cols)
            blob_cols = [c for c in cols if c.lower() in {"value", "value_data", "data", "blob"}]
            # Prefer the full declared PRIMARY KEY when present (may include
            # object_store_id + key — using key alone would collide across
            # stores; Copilot R10). Else key/key_data. Never bare object_store_id
            # alone, and never unstable implicit rowids (R8/R9). Otherwise empty
            # key + blob-only scan (payload-scoped seq-less slots in pipeline).
            cols_by_lower = {str(c).lower(): c for c in cols}
            pk_ordered = sorted(
                (
                    (int(r[5]), str(r[1]))
                    for r in pragma_rows
                    if r[1] is not None and int(r[5] or 0) > 0
                ),
                key=lambda t: t[0],
            )
            key_cols: list[str] = [name for _ord, name in pk_ordered]
            if not key_cols:
                for pref in ("key", "key_data"):
                    if pref in cols_by_lower:
                        key_cols = [cols_by_lower[pref]]
                        break
            # Logical Slack/IDB key column (canvas syncer.*) — may sit outside
            # the declared PRIMARY KEY (e.g. id INTEGER PK + key TEXT).
            logical_col: str | None = None
            for pref in ("key", "key_data"):
                if pref in cols_by_lower:
                    logical_col = cols_by_lower[pref]
                    break
            # Intentionally ignore lone object_store_id (not a record key).
            if not blob_cols:
                continue
            blob_col = blob_cols[0]
            q_blob = _safe_column(blob_col, allowed)
            if q_blob is None:
                continue
            q_keys: list[str] = []
            for kc in key_cols:
                qk = _safe_column(kc, allowed)
                if qk is None:
                    q_keys = []
                    break
                q_keys.append(qk)
            logical_idx: int | None = None
            select_cols = list(q_keys)
            if logical_col is not None and logical_col not in key_cols:
                q_logical = _safe_column(logical_col, allowed)
                if q_logical is not None:
                    logical_idx = len(select_cols)
                    select_cols.append(q_logical)
            select_cols.append(q_blob)
            blob_idx = len(select_cols) - 1
            sql = (
                f"SELECT {', '.join(select_cols)} FROM {qtable} LIMIT {_MAX_ROWS_PER_TABLE}"
            )
            try:
                cur = conn.execute(sql)
            except sqlite3.Error:
                # WITHOUT ROWID / odd schemas: still harvest values with empty keys
                # rather than silently dropping the table (Copilot R8/R9).
                if q_keys or logical_idx is not None:
                    try:
                        cur = conn.execute(
                            f"SELECT {q_blob} FROM {qtable} LIMIT {_MAX_ROWS_PER_TABLE}"
                        )
                    except sqlite3.Error:
                        continue
                    q_keys = []
                    logical_idx = None
                    blob_idx = 0
                else:
                    continue
            for row in cur:
                raw_val = row[blob_idx]
                identity_key: str | None = None
                key_s = ""
                logical_val: Any = None
                if logical_idx is not None:
                    logical_val = row[logical_idx]
                elif q_keys and key_cols:
                    for col_name, val in zip(
                        key_cols, [row[i] for i in range(len(q_keys))], strict=True
                    ):
                        if str(col_name).lower() in {"key", "key_data"}:
                            logical_val = val
                            break
                if isinstance(logical_val, str):
                    key_s = logical_val
                elif logical_val is not None and not q_keys:
                    key_s = str(logical_val)

                if q_keys:
                    parts = [row[i] for i in range(len(q_keys))]
                    # Any NULL in a PK makes SQLite allow duplicates — treat as
                    # keyless for generation identity (Copilot R12–R14). Use ""
                    # (not None) so pipeline does not fall back to logical key.
                    if any(p is None for p in parts):
                        identity_key = ""
                        if not key_s and len(parts) == 1 and isinstance(parts[0], str):
                            key_s = parts[0]
                    else:
                        try:
                            identity_key = _encode_idb_record_key(parts)
                        except (TypeError, ValueError) as exc:
                            # Never abort the harvest on one bad key row (R10).
                            yield IdbRecord(
                                database=db_name,
                                store=table,
                                key=key_s,
                                value=None,
                                seq=None,
                                state="live",
                                source="idb.sqlite",
                                error=f"key-encode:{type(exc).__name__}: {exc}",
                            )
                            continue
                        if not key_s:
                            if len(parts) == 1 and isinstance(parts[0], str):
                                key_s = parts[0]
                            elif len(parts) == 1:
                                key_s = str(parts[0])
                            else:
                                key_s = identity_key
                decoded: Any | None = None
                err: str | None = None
                if isinstance(raw_val, (bytes, memoryview)):
                    try:
                        decoded = unwrap(bytes(raw_val))
                        decoded = sanitize(decoded)
                    except Exception as exc:  # noqa: BLE001
                        err = f"{type(exc).__name__}: {exc}"
                yield IdbRecord(
                    database=db_name,
                    store=table,
                    key=key_s,
                    value=decoded,
                    seq=None,
                    state="live",
                    source="idb.sqlite",
                    error=err,
                    identity_key=identity_key,
                )
