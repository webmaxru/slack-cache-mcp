"""SQLite ArchiveRepository implementation."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import json
import os
import re
import sqlite3
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TextIO

from slack_cache_mcp.domain.models import (
    CanvasDoc,
    Channel,
    Draft,
    FileMeta,
    MessageObservation,
    ReactionSet,
    SavedItem,
    User,
    Workspace,
)
from slack_cache_mcp.ingest.projection import (
    VersionCandidate,
    choose_current,
    deleted_state_for,
    max_merge_thread_meta,
)

SCHEMA_VERSION = "11"
_SCHEMA_PATH = Path(__file__).with_name("schema.sql")

_EXPLICIT_COUNT_SOURCES = frozenset(
    {"captured_floor", "recovered_backup", "thread_replies_slice", "win-store"}
)
_DERIVED_CAPTURED_REPLY_SOURCE = "derived.captured_reply"

# Local Slack capture profile kinds written by locate/pipeline (issue #25 Copilot R3).
# Peers use kind='peer' / 'sync'; tests use 'test' / legacy 'desktop'/'edge'.
_LOCAL_CAPTURE_SOURCE_KINDS = frozenset(
    {
        "win-store",
        "win-direct",
        "win-edge",
        "mac-direct",
        "mac-appstore",
        "linux",
        "linux-flatpak",
        "linux-snap",
        "override",
        "test",
        "desktop",
        "edge",
    }
)
_LOCAL_CAPTURE_KIND_SQL = ", ".join(
    f"'{k}'" for k in sorted(_LOCAL_CAPTURE_SOURCE_KINDS)
)

_XOX_RE = re.compile(rb"xox[a-z]-", re.I)

# Soft-exclude edit-artifact phantoms from reads/counts (issue #12 P0-1).
_NOT_EDIT_ARTIFACT = "COALESCE(is_edit_artifact, 0)=0"
_NOT_EDIT_ARTIFACT_M = "COALESCE(m.is_edit_artifact, 0)=0"

# System subtypes optionally excluded from stats.
_SYSTEM_SUBTYPES = frozenset(
    {
        "channel_join",
        "channel_leave",
        "channel_topic",
        "channel_purpose",
        "channel_name",
        "channel_archive",
        "channel_unarchive",
        "group_join",
        "group_leave",
        "group_topic",
        "group_purpose",
        "group_name",
        "group_archive",
        "group_unarchive",
        "bot_add",
        "bot_remove",
    }
)

_READ_CHANNEL_MAX_LIMIT = 200

# Sentinel used when sync payloads lack observation timestamps.
_EPOCH_SEEN_AT = "1970-01-01T00:00:00.000000Z"
_EPOCH_SEEN_AT_ALIASES = frozenset(
    {
        "1970-01-01T00:00:00Z",
        _EPOCH_SEEN_AT,
    }
)
# Second-precision Zulu ISO (no fractional part) — sorts after padded ``.000001Z``.
_BARE_ISO_Z_GLOB = "????-??-??T??:??:??Z"


def _is_epoch_seen_at(value: str | None) -> bool:
    return value in _EPOCH_SEEN_AT_ALIASES


def _pad_bare_iso_z(value: str) -> str:
    """Pad second-precision ``…:SSZ`` to ``…:SS.000000Z``; leave other values alone."""
    if len(value) == 20 and value.endswith("Z") and value[10:11] == "T" and value[19] == "Z":
        # Fast path for the common bare form YYYY-MM-DDTHH:MM:SSZ
        if value[4] == "-" and value[7] == "-" and value[13] == ":" and value[16] == ":":
            return value[:19] + ".000000Z"
    return value


def _format_iso_z(dt: datetime) -> str:
    """UTC ISO-8601 with always-padded 6-digit fractional seconds."""
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"


def _utc_now() -> str:
    return _format_iso_z(datetime.now(UTC).replace(microsecond=0))


def _hlc_wall_to_iso(hlc: str) -> str | None:
    """Convert ``wall_ms-counter-device`` HLC wall time to UTC ISO-8601, if parseable."""
    try:
        from slack_cache_mcp.ingest.hlc import parse_hlc

        wall_ms, _counter, _device = parse_hlc(hlc)
    except ValueError:
        return None
    if wall_ms <= 0:
        return None
    return _format_iso_z(
        datetime.fromtimestamp(wall_ms / 1000.0, tz=UTC).replace(microsecond=0)
    )


def _ensure_hlc_after(candidate: str, previous: str | None) -> str:
    """Return an HLC strictly greater than ``previous`` (seq-monotonic guard)."""
    if not previous:
        return candidate
    try:
        from slack_cache_mcp.ingest.hlc import parse_hlc

        cw, cc, cd = parse_hlc(candidate)
        pw, pc, _pd = parse_hlc(previous)
    except ValueError:
        return candidate
    if (cw, cc) > (pw, pc):
        return candidate
    return f"{pw}-{pc + 1}-{cd}"


def _ts_num(ts: str) -> float:
    try:
        return float(ts)
    except ValueError:
        return 0.0


def _encode_ts_cursor(ts: str) -> str:
    payload = json.dumps({"ts": ts}, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def _decode_ts_cursor(cursor: str) -> str:
    pad = "=" * (-len(cursor) % 4)
    try:
        data = json.loads(base64.urlsafe_b64decode(cursor + pad).decode("utf-8"))
    except (ValueError, json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(f"Invalid cursor: {cursor!r}") from exc
    ts = data.get("ts") if isinstance(data, dict) else None
    if not isinstance(ts, str) or not ts:
        raise ValueError(f"Invalid cursor payload: {cursor!r}")
    return ts


def _raw_has_blocks_or_files(raw_json: str | None) -> bool:
    if not raw_json:
        return False
    try:
        obj = json.loads(raw_json)
    except (TypeError, json.JSONDecodeError):
        return False
    if not isinstance(obj, dict):
        return False
    files = obj.get("files")
    if isinstance(files, list) and any(isinstance(f, dict) and f.get("id") for f in files):
        return True
    blocks = obj.get("blocks")
    if isinstance(blocks, list) and blocks:
        return True
    return False


def _parse_reply_users_json(raw: str | None) -> list[str]:
    if not raw:
        return []
    try:
        data = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return []
    if not isinstance(data, list):
        return []
    return [str(u) for u in data if isinstance(u, str) and u]


def _reply_count_is_unknown(
    reply_count: int,
    *,
    thread_ts: str,
    latest_reply: str | None,
    reply_users_json: str | None,
) -> bool:
    """Treat reply_count=0 as UNKNOWN when Slack still shows reply evidence."""
    if reply_count != 0:
        return False
    if _parse_reply_users_json(reply_users_json):
        return True
    if latest_reply and _ts_num(latest_reply) > _ts_num(thread_ts):
        return True
    return False


def _compute_coverage_state(
    reply_count_reported: int | None,
    replies_captured: int,
    *,
    last_reply_ts: str | None = None,
    reply_users: list[str] | None = None,
) -> str:
    reported = int(reply_count_reported or 0)
    evidence = (
        reported > 0
        or bool(reply_users)
        or bool(last_reply_ts and str(last_reply_ts).strip())
    )
    if not evidence and replies_captured <= 0:
        return "no_replies"
    if evidence and replies_captured <= 0:
        return "never_opened"
    if replies_captured > reported:
        return "stale"
    if replies_captured > 0 and replies_captured < reported:
        return "partial"
    if replies_captured == reported and reported > 0:
        return "complete"
    return "partial"


def _is_count_verified(
    *,
    coverage_state: str,
    count_source: str | None,
    reply_count_reported: int | None,
    replies_captured: int,
) -> bool:
    """True when reply_count_reported came from an authoritative observation rather than a floor."""
    if not count_source or count_source == "captured_floor":
        return False
    if reply_count_reported is None:
        return False
    if replies_captured > int(reply_count_reported):
        return False
    return not (coverage_state == "never_opened" and int(reply_count_reported) <= 0)


# Sentinel field clock for migrated values with unknown provenance. Stable across
# later unrelated row-HLC bumps; remote observations never overwrite it.
_UNKNOWN_FIELD_HLC = "*"
# Bumped by directory clock repair; peers with a lower epoch have their field
# clocks ignored, and a higher epoch force-applies values (receiver-side repair).
_DIRECTORY_CLOCK_EPOCH_META = "directory_clock_epoch"
_DIRECTORY_CLOCK_EPOCH_REPAIR = 1
# Internal field-map key: last winning clock_repair HLC (not a Slack field).
_REPAIR_HLC_KEY = "_repair_hlc"
# Distinct marker for stub-association resets so directory clock_repair backfills
# do not permanently block legacy workspace_keys unions.
_ASSOC_REPAIR_HLC_KEY = "_assoc_repair_hlc"


def _hlc_dominates(incoming: str, existing: str | None) -> bool:
    """True when ``incoming`` should win field-level LWW (tie → device_id lex)."""
    if not existing:
        return True
    if existing == _UNKNOWN_FIELD_HLC or incoming == _UNKNOWN_FIELD_HLC:
        return False
    from slack_cache_mcp.ingest.hlc import parse_hlc

    try:
        return parse_hlc(incoming) >= parse_hlc(existing)
    except ValueError:
        return incoming >= existing


def _load_field_hlcs(raw: str | None) -> dict[str, str]:
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return {}
    if not isinstance(data, dict):
        return {}
    out: dict[str, str] = {}
    for key, value in data.items():
        if isinstance(key, str) and isinstance(value, str):
            out[key] = value
    return out


def _dump_field_hlcs(field_hlcs: dict[str, str]) -> str:
    return json.dumps(field_hlcs, sort_keys=True, separators=(",", ":"))


def _real_field_hlc(clock: str | None) -> str | None:
    """Return ``clock`` when it is a trustworthy (non-sentinel) field HLC."""
    if not clock or clock == _UNKNOWN_FIELD_HLC:
        return None
    return clock


def _merge_sparse_field(
    existing_val: Any,
    existing_field_hlc: str | None,
    incoming_val: Any,
    incoming_hlc: str | None,
    *,
    replace_unknown: bool = False,
) -> tuple[Any, str | None]:
    """Per-field LWW: null incoming is a no-op; non-null keeps its own clock.

    ``incoming_hlc is None`` = unknown incoming (sparse-fill nulls only).
    ``*`` = stable unknown local provenance; remotes cannot overwrite; local
    writes pass ``replace_unknown=True`` to set a real clock.
    """
    if incoming_val is None:
        return existing_val, existing_field_hlc
    if existing_val is None:
        return incoming_val, incoming_hlc if incoming_hlc is not None else _UNKNOWN_FIELD_HLC
    pinned = existing_field_hlc if existing_field_hlc is not None else _UNKNOWN_FIELD_HLC
    if pinned == _UNKNOWN_FIELD_HLC:
        # Convergent: any real HLC wins over unknown (local or peer). Two unknowns
        # pick the lexicographically greater value for order-independence.
        if incoming_hlc and incoming_hlc != _UNKNOWN_FIELD_HLC:
            return incoming_val, incoming_hlc
        if str(incoming_val) > str(existing_val):
            return incoming_val, _UNKNOWN_FIELD_HLC
        return existing_val, _UNKNOWN_FIELD_HLC
    if incoming_hlc is None or incoming_hlc == _UNKNOWN_FIELD_HLC:
        return existing_val, pinned
    if _hlc_dominates(incoming_hlc, pinned):
        return incoming_val, incoming_hlc
    return existing_val, pinned


def _filter_clause(filters: dict[str, Any], *, alias: str = "m") -> tuple[str, list[Any]]:
    """Shared WHERE fragments for FTS, trigram, and filter-only search."""
    sql = ""
    params: list[Any] = []
    # Soft-exclude edit artifacts unless explicitly requested.
    if not filters.get("include_edit_artifacts"):
        sql += f" AND COALESCE({alias}.is_edit_artifact, 0)=0"
    channel_ids = filters.get("channel_ids") or (
        [filters["channel_id"]] if filters.get("channel_id") else None
    )
    user_ids = filters.get("user_ids") or ([filters["user_id"]] if filters.get("user_id") else None)
    if channel_ids:
        placeholders = ",".join("?" for _ in channel_ids)
        sql += f" AND {alias}.channel_id IN ({placeholders})"
        params.extend(channel_ids)
    if user_ids:
        placeholders = ",".join("?" for _ in user_ids)
        sql += f" AND {alias}.user_id IN ({placeholders})"
        params.extend(user_ids)
    if filters.get("workspace_key"):
        sql += f" AND {alias}.workspace_key=?"
        params.append(filters["workspace_key"])
    deleted_mode = filters.get("deleted_mode", "exclude")
    if deleted_mode == "exclude":
        sql += f" AND {alias}.deleted_state='none'"
    elif deleted_mode == "only":
        sql += f" AND {alias}.deleted_state!='none'"
    # deleted_mode == "include" → no predicate
    if filters.get("after") is not None:
        sql += f" AND {alias}.ts_num >= ?"
        params.append(float(filters["after"]))
    if filters.get("before") is not None:
        sql += f" AND {alias}.ts_num < ?"
        params.append(float(filters["before"]))
    if filters.get("has_files"):
        sql += f" AND {alias}.has_files=1"
    if filters.get("has_links"):
        sql += f" AND {alias}.has_links=1"
    if filters.get("is_thread"):
        sql += f" AND ({alias}.thread_ts IS NOT NULL OR COALESCE({alias}.reply_count, 0) > 0)"
    if filters.get("is_reply"):
        sql += f" AND {alias}.is_reply=1"
    if filters.get("is_edited"):
        sql += f" AND {alias}.edited_ts IS NOT NULL"
    if filters.get("has_reaction"):
        sql += (
            f" AND EXISTS (SELECT 1 FROM reactions rx "
            f"WHERE rx.channel_id={alias}.channel_id AND rx.ts={alias}.ts)"
        )
    with_ids = filters.get("with_user_ids") or []
    if with_ids:
        # Participant: author OR another message in the same thread by that user.
        placeholders = ",".join("?" for _ in with_ids)
        sql += (
            f" AND ("
            f" {alias}.user_id IN ({placeholders})"
            f" OR EXISTS ("
            f"   SELECT 1 FROM messages w"
            f"   WHERE w.channel_id={alias}.channel_id"
            f"     AND COALESCE(w.is_edit_artifact, 0)=0"
            f"     AND w.user_id IN ({placeholders})"
            f"     AND ("
            f"       COALESCE({alias}.thread_ts, {alias}.ts) = COALESCE(w.thread_ts, w.ts)"
            f"     )"
            f" )"
            f")"
        )
        params.extend(with_ids)
        params.extend(with_ids)
    return sql, params


class SqliteRepository:
    def __init__(self, path: Path, *, read_only: bool = False) -> None:
        self.path = Path(path)
        # Canonicalize so symlink aliases share lock identity within this build.
        with contextlib.suppress(OSError):
            if self.path.exists():
                self.path = self.path.resolve()
        self.read_only = read_only
        if read_only:
            if not self.path.exists():
                raise FileNotFoundError(self.path)
            from urllib.parse import quote

            # Quote so resolved targets containing `?`/`#` stay in the path.
            encoded = quote(self.path.as_posix(), safe="/:")
            uri = f"file:{encoded}?mode=ro"
            self._conn = sqlite3.connect(uri, uri=True, check_same_thread=False)
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(str(self.path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA busy_timeout=5000")
        # Best-effort sqlite-vec; lexical search still works if unavailable.
        from slack_cache_mcp.store.sqlite.vec import try_load_sqlite_vec

        self._vec_ready = try_load_sqlite_vec(self._conn)
        if not read_only:
            self.ensure_schema()
            # schema.sql sets WAL via executescript; re-assert so it sticks.
            self.ensure_wal()
        # Defer docs_vec creation until embedder dimension is known (worker).
        # Crash-released OS file locks for embedding rebuilds (see acquire_*).
        self._embed_lock_fhs: list[TextIO] = []
        self._embed_lock_owner: str | None = None
        # Serialize overlapping read_txn callers on the shared connection.
        self._read_txn_lock = threading.RLock()
        self._read_txn_depth = 0

    def close(self) -> None:
        if self._embed_lock_fhs:
            with contextlib.suppress(Exception):
                self._release_embed_file_lock()
        self._conn.close()

    def ensure_schema(self) -> None:
        sql = _SCHEMA_PATH.read_text(encoding="utf-8")
        self._conn.executescript(sql)
        self._migrate_schema()
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('schema_version', ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (SCHEMA_VERSION,),
        )
        self._conn.commit()

    def _migrate_schema(self) -> None:
        """Bring older on-disk DBs up to SCHEMA_VERSION (additive only)."""
        # state_generations.vault_path existed in M1 schema.sql; still guard partial DBs.
        cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(state_generations)").fetchall()
        }
        if cols and "vault_path" not in cols:
            self._conn.execute("ALTER TABLE state_generations ADD COLUMN vault_path TEXT")
        # suspected_streaks is CREATE IF NOT EXISTS in schema.sql; no-op if present.
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS suspected_streaks (
              channel_id TEXT NOT NULL,
              ts TEXT NOT NULL,
              streak INTEGER NOT NULL,
              last_state_sha256 TEXT,
              last_seen TEXT NOT NULL,
              PRIMARY KEY (channel_id, ts)
            ) STRICT
            """
        )
        # M3 tables (additive; schema.sql CREATE IF NOT EXISTS also covers fresh DBs)
        for ddl in (
            """
            CREATE TABLE IF NOT EXISTS reactions (
              channel_id TEXT NOT NULL, ts TEXT NOT NULL, emoji TEXT NOT NULL,
              count INTEGER NOT NULL, users_json TEXT, observed_hlc TEXT NOT NULL,
              PRIMARY KEY (channel_id, ts, emoji)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS files (
              file_id TEXT PRIMARY KEY, workspace_key TEXT, user_id TEXT,
              name TEXT, title TEXT, mimetype TEXT, filetype TEXT, size INTEGER,
              created REAL, preview_text TEXT, local_path TEXT, local_sha256 TEXT,
              thumb_vault_path TEXT, ocr_text TEXT, raw_json TEXT NOT NULL,
              first_seen TEXT NOT NULL, last_seen TEXT NOT NULL, updated_hlc TEXT NOT NULL
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS message_files (
              channel_id TEXT NOT NULL, ts TEXT NOT NULL, file_id TEXT NOT NULL,
              PRIMARY KEY (channel_id, ts, file_id)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS saved_items (
              workspace_key TEXT NOT NULL, item_type TEXT NOT NULL, item_id TEXT NOT NULL,
              channel_id TEXT, ts TEXT, state TEXT, date_created REAL, date_due REAL,
              raw_json TEXT NOT NULL, first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
              PRIMARY KEY (workspace_key, item_type, item_id)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS canvases (
              canvas_id TEXT PRIMARY KEY, workspace_key TEXT, channel_id TEXT, title TEXT,
              text TEXT NOT NULL, raw_json TEXT NOT NULL, content_sha256 TEXT NOT NULL,
              first_seen TEXT NOT NULL, last_seen TEXT NOT NULL
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS canvas_versions (
              canvas_id TEXT NOT NULL, content_sha256 TEXT NOT NULL, text TEXT NOT NULL,
              first_seen TEXT NOT NULL, PRIMARY KEY (canvas_id, content_sha256)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS drafts (
              workspace_key TEXT NOT NULL, draft_id TEXT NOT NULL, channel_id TEXT,
              thread_ts TEXT, text TEXT NOT NULL, last_updated REAL, raw_json TEXT NOT NULL,
              first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
              PRIMARY KEY (workspace_key, draft_id)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS source_yield (
              snapshot_id TEXT NOT NULL, source_name TEXT NOT NULL,
              messages INTEGER NOT NULL DEFAULT 0, files INTEGER NOT NULL DEFAULT 0,
              canvases INTEGER NOT NULL DEFAULT 0, reactions INTEGER NOT NULL DEFAULT 0,
              saved_items INTEGER NOT NULL DEFAULT 0, drafts INTEGER NOT NULL DEFAULT 0,
              cache_entries INTEGER NOT NULL DEFAULT 0, errors INTEGER NOT NULL DEFAULT 0,
              extras_json TEXT NOT NULL DEFAULT '{}',
              PRIMARY KEY (snapshot_id, source_name)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS search_docs (
              doc_id INTEGER PRIMARY KEY,
              kind TEXT NOT NULL,
              workspace_key TEXT NOT NULL,
              channel_id TEXT,
              anchor_ts TEXT,
              start_ts TEXT,
              end_ts TEXT,
              text TEXT NOT NULL,
              text_sha256 TEXT NOT NULL,
              embedded_model TEXT,
              embedded_at TEXT,
              message_rowid INTEGER,
              UNIQUE (kind, workspace_key, channel_id, anchor_ts, start_ts, end_ts)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS doc_embeddings (
              doc_id INTEGER PRIMARY KEY,
              dim INTEGER NOT NULL,
              embedding BLOB NOT NULL,
              model_id TEXT NOT NULL
            ) STRICT
            """,
        ):
            self._conn.execute(ddl)
        self._conn.execute(
            """
            CREATE INDEX IF NOT EXISTS search_docs_pending
              ON search_docs(embedded_model) WHERE embedded_model IS NULL
            """
        )
        self._conn.execute(
            """
            CREATE INDEX IF NOT EXISTS search_docs_channel
              ON search_docs(channel_id, anchor_ts)
            """
        )
        # Per-device outbox cursor lookups (issue #25 Copilot R6).
        self._conn.execute(
            """
            CREATE INDEX IF NOT EXISTS change_log_device_seq
              ON change_log(device_id, seq)
            """
        )
        # M5 sync cursors (additive)
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sync_cursors (
              peer TEXT NOT NULL,
              direction TEXT NOT NULL,
              cursor TEXT NOT NULL,
              updated_at TEXT NOT NULL,
              PRIMARY KEY (peer, direction)
            ) STRICT
            """
        )
        # Per-field HLC maps for sparse directory LWW (additive).
        for table in ("workspaces", "channels", "users"):
            cols = {row[1] for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()}
            if cols and "field_hlcs_json" not in cols:
                self._conn.execute(
                    f"ALTER TABLE {table} ADD COLUMN field_hlcs_json TEXT NOT NULL DEFAULT '{{}}'"
                )
        self._pin_unknown_directory_field_hlcs()
        self._migrate_issue12_schema()
        self._migrate_issue25_schema()
        self._ensure_content_sha_aliases_table()
        self._ensure_change_log_sha_aliases_table()

    def _ensure_content_sha_aliases_table(self) -> None:
        """Persist old→canonical content hashes across sync imports (issue #15)."""
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS content_sha_aliases (
              channel_id TEXT NOT NULL,
              ts TEXT NOT NULL,
              old_sha TEXT NOT NULL,
              new_sha TEXT NOT NULL,
              PRIMARY KEY (channel_id, ts, old_sha)
            ) STRICT
            """
        )

    def record_content_sha_alias(
        self, channel_id: str, ts: str, old_sha: str, new_sha: str
    ) -> None:
        """Remember a legacy→canonical content hash mapping."""
        if not channel_id or not ts or not old_sha or not new_sha or old_sha == new_sha:
            return
        self._ensure_content_sha_aliases_table()
        self._conn.execute(
            """
            INSERT INTO content_sha_aliases(channel_id, ts, old_sha, new_sha)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(channel_id, ts, old_sha) DO UPDATE SET new_sha=excluded.new_sha
            """,
            (channel_id, ts, old_sha, new_sha),
        )

    def _migrate_issue12_schema(self) -> None:
        """Schema v6: edit artifacts, thread observations, content/bot columns."""
        msg_cols = {row[1] for row in self._conn.execute("PRAGMA table_info(messages)").fetchall()}
        if msg_cols:
            for col, ddl in (
                ("is_edit_artifact", "INTEGER NOT NULL DEFAULT 0"),
                ("bot_id", "TEXT"),
                ("username", "TEXT"),
                ("content_kind", "TEXT"),
                ("file_ids_json", "TEXT"),
            ):
                if col not in msg_cols:
                    self._conn.execute(f"ALTER TABLE messages ADD COLUMN {col} {ddl}")
        ver_cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(message_versions)").fetchall()
        }
        if ver_cols:
            if "is_edit_artifact" not in ver_cols:
                self._conn.execute(
                    "ALTER TABLE message_versions ADD COLUMN is_edit_artifact INTEGER NOT NULL DEFAULT 0"
                )
            # Version-scoped count fields (updated on conflict; unlike raw_json).
            if "reply_count" not in ver_cols:
                self._conn.execute("ALTER TABLE message_versions ADD COLUMN reply_count INTEGER")
            if "latest_reply" not in ver_cols:
                self._conn.execute("ALTER TABLE message_versions ADD COLUMN latest_reply TEXT")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS thread_observations (
              channel_id TEXT NOT NULL,
              thread_ts TEXT NOT NULL,
              reply_count INTEGER,
              latest_reply TEXT,
              reply_users_json TEXT,
              observed_at TEXT NOT NULL,
              source TEXT NOT NULL,
              first_seen TEXT NOT NULL DEFAULT '',
              last_seen TEXT NOT NULL DEFAULT '',
              sightings INTEGER NOT NULL DEFAULT 1,
              PRIMARY KEY (channel_id, thread_ts, observed_at, source)
            ) STRICT
            """
        )
        obs_cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(thread_observations)").fetchall()
        }
        if obs_cols:
            if "first_seen" not in obs_cols:
                self._conn.execute(
                    "ALTER TABLE thread_observations ADD COLUMN first_seen TEXT NOT NULL DEFAULT ''"
                )
            if "last_seen" not in obs_cols:
                self._conn.execute(
                    "ALTER TABLE thread_observations ADD COLUMN last_seen TEXT NOT NULL DEFAULT ''"
                )
            if "sightings" not in obs_cols:
                self._conn.execute(
                    "ALTER TABLE thread_observations ADD COLUMN sightings INTEGER NOT NULL DEFAULT 1"
                )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS thread_observation_sightings (
              channel_id TEXT NOT NULL,
              thread_ts TEXT NOT NULL,
              source TEXT NOT NULL,
              run_observed_at TEXT NOT NULL,
              sighting_at TEXT NOT NULL,
              sighting_count INTEGER NOT NULL DEFAULT 1,
              PRIMARY KEY (channel_id, thread_ts, source, run_observed_at, sighting_at)
            ) STRICT
            """
        )
        thr_cols = {row[1] for row in self._conn.execute("PRAGMA table_info(threads)").fetchall()}
        if thr_cols:
            if "coverage_state" not in thr_cols:
                self._conn.execute(
                    "ALTER TABLE threads ADD COLUMN coverage_state TEXT NOT NULL DEFAULT 'never_opened'"
                )
            if "reply_count_observed_at" not in thr_cols:
                self._conn.execute("ALTER TABLE threads ADD COLUMN reply_count_observed_at TEXT")
            if "reply_count_last_seen" not in thr_cols:
                self._conn.execute("ALTER TABLE threads ADD COLUMN reply_count_last_seen TEXT")
            if "reply_count_reported_source" not in thr_cols:
                self._conn.execute("ALTER TABLE threads ADD COLUMN reply_count_reported_source TEXT")
            if "count_source" not in thr_cols:
                self._conn.execute("ALTER TABLE threads ADD COLUMN count_source TEXT")
            if "reply_users_json" not in thr_cols:
                self._conn.execute("ALTER TABLE threads ADD COLUMN reply_users_json TEXT")
            # Seed / re-seed watermark as the greatest of reply_count_observed_at
            # and MAX(count observation times). COALESCE prefers observed_at even
            # when history has a later unchanged-count sighting; max() does not.
            if self.get_meta("reply_count_last_seen_backfill_v8") != "1":
                # SQLite scalar max(a,NULL) is NULL — use NULL-safe CASE.
                self._conn.execute(
                    """
                    UPDATE threads SET reply_count_last_seen = (
                      CASE
                        WHEN reply_count_observed_at IS NULL THEN (
                          SELECT MAX(o.observed_at) FROM thread_observations o
                          WHERE o.channel_id=threads.channel_id
                            AND o.thread_ts=threads.thread_ts
                            AND o.reply_count IS NOT NULL
                        )
                        WHEN (
                          SELECT MAX(o.observed_at) FROM thread_observations o
                          WHERE o.channel_id=threads.channel_id
                            AND o.thread_ts=threads.thread_ts
                            AND o.reply_count IS NOT NULL
                        ) IS NULL THEN reply_count_observed_at
                        WHEN reply_count_observed_at >= (
                          SELECT MAX(o.observed_at) FROM thread_observations o
                          WHERE o.channel_id=threads.channel_id
                            AND o.thread_ts=threads.thread_ts
                            AND o.reply_count IS NOT NULL
                        ) THEN reply_count_observed_at
                        ELSE (
                          SELECT MAX(o.observed_at) FROM thread_observations o
                          WHERE o.channel_id=threads.channel_id
                            AND o.thread_ts=threads.thread_ts
                            AND o.reply_count IS NOT NULL
                        )
                      END
                    )
                    WHERE reply_count_last_seen IS NULL
                       OR reply_count_last_seen < COALESCE(reply_count_observed_at, '')
                       OR reply_count_last_seen < COALESCE((
                          SELECT MAX(o.observed_at) FROM thread_observations o
                          WHERE o.channel_id=threads.channel_id
                            AND o.thread_ts=threads.thread_ts
                            AND o.reply_count IS NOT NULL
                       ), '')
                    """
                )
                self._conn.execute(
                    """
                    INSERT INTO meta(key, value)
                    VALUES ('reply_count_last_seen_backfill_v8', '1')
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    """
                )
        self._migrate_edit_artifacts()
        self._purge_already_marked_edit_artifact_search_docs()
        self._drain_pending_thread_doc_rebuilds()
        self._backfill_thread_coverage()
        self._backfill_reply_count_reresolve_v7()
        self._backfill_thread_coverage_v7()
        self._backfill_message_version_rehash_dedupe_v7()
        self._backfill_message_version_rehash_dedupe_v8()
        self._backfill_thread_provenance_v8()
        # Normalize bare-second ISO before v9 coalesce so lexical merges never
        # mix ``…:SSZ`` with ``…:SS.000000Z`` (issue #23 Copilot follow-up).
        self._normalize_bare_iso_timestamps_v10()
        self._migrate_issue19_schema()
        self._migrate_issue23_schema()

    def _migrate_issue19_schema(self) -> None:
        """One-shot v9 migration: zero-with-users cleanup + observation coalescing (issue #19)."""
        if self.get_meta("thread_observations_coalesce_v9") == "1":
            return
        self._conn.execute(
            """
            UPDATE thread_observations
            SET first_seen=CASE WHEN first_seen='' THEN observed_at ELSE first_seen END,
                last_seen=CASE WHEN last_seen='' THEN observed_at ELSE last_seen END,
                sightings=CASE WHEN sightings < 1 THEN 1 ELSE sightings END,
                latest_reply=CASE WHEN latest_reply='' THEN NULL ELSE latest_reply END,
                reply_users_json=CASE
                  WHEN reply_users_json='' OR reply_users_json='[]' THEN NULL
                  ELSE reply_users_json
                END
            """
        )
        zero_cleared = 0
        for zr in self._conn.execute(
            """
            SELECT channel_id, thread_ts, observed_at, source, latest_reply, reply_users_json
            FROM thread_observations
            WHERE reply_count=0
            """
        ).fetchall():
            if _reply_count_is_unknown(
                0,
                thread_ts=str(zr["thread_ts"]),
                latest_reply=zr["latest_reply"],
                reply_users_json=zr["reply_users_json"],
            ):
                self._conn.execute(
                    """
                    UPDATE thread_observations SET reply_count=NULL
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (zr["channel_id"], zr["thread_ts"], zr["observed_at"], zr["source"]),
                )
                zero_cleared += 1

        rows = self._conn.execute(
            """
            SELECT channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
                   observed_at, source, first_seen, last_seen, sightings
            FROM thread_observations
            ORDER BY channel_id, thread_ts, source,
                     COALESCE(NULLIF(first_seen, ''), observed_at) ASC,
                     observed_at ASC
            """
        ).fetchall()

        remap: dict[tuple[str, str, str, str], str] = {}
        merged = 0
        cur_group: tuple[str, str, str] | None = None
        keeper: dict[str, Any] | None = None

        def _seed_missing_child_sightings(
            cid: str, tts: str, src: str, run_oa: str, target_oa: str,
            fs: str, ls: str, sg: int,
        ) -> None:
            existing_children = self._conn.execute(
                """
                SELECT sighting_at, sighting_count
                FROM thread_observation_sightings
                WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                """,
                (cid, tts, src, run_oa),
            ).fetchall()
            if existing_children:
                if run_oa != target_oa:
                    for ch in existing_children:
                        self._conn.execute(
                            """
                            INSERT INTO thread_observation_sightings(
                              channel_id, thread_ts, source, run_observed_at,
                              sighting_at, sighting_count
                            ) VALUES (?, ?, ?, ?, ?, ?)
                            ON CONFLICT(channel_id, thread_ts, source, run_observed_at, sighting_at)
                            DO UPDATE SET sighting_count = sighting_count + excluded.sighting_count
                            """,
                            (cid, tts, src, target_oa, ch["sighting_at"], ch["sighting_count"]),
                        )
                    self._conn.execute(
                        """
                        DELETE FROM thread_observation_sightings
                        WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                        """,
                        (cid, tts, src, run_oa),
                    )
                return
            pairs = (
                [(fs, max(1, sg - 1)), (ls, 1)]
                if ls > fs and sg >= 2
                else [(run_oa, sg)]
            )
            for sa, cnt in pairs:
                self._conn.execute(
                    """
                    INSERT INTO thread_observation_sightings(
                      channel_id, thread_ts, source, run_observed_at,
                      sighting_at, sighting_count
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(channel_id, thread_ts, source, run_observed_at, sighting_at)
                    DO UPDATE SET sighting_count = sighting_count + excluded.sighting_count
                    """,
                    (cid, tts, src, target_oa, sa, cnt),
                )

        def _flush_keeper(k: dict[str, Any] | None) -> None:
            if k is None:
                return
            if k["dirty"]:
                self._conn.execute(
                    """
                    UPDATE thread_observations
                    SET first_seen=?, last_seen=?, sightings=?
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (
                        k["first_seen"],
                        k["last_seen"],
                        k["sightings"],
                        k["channel_id"],
                        k["thread_ts"],
                        k["observed_at"],
                        k["source"],
                    ),
                )

        for r in rows:
            grp = (str(r["channel_id"]), str(r["thread_ts"]), str(r["source"]))
            sig = (r["reply_count"], r["latest_reply"], r["reply_users_json"])
            oa = str(r["observed_at"])
            fs = str(r["first_seen"] or oa)
            ls = str(r["last_seen"] or oa)
            sg = max(1, int(r["sightings"] or 1))
            if grp != cur_group or keeper is None or sig != keeper["sig"]:
                _flush_keeper(keeper)
                cur_group = grp
                keeper = {
                    "channel_id": grp[0],
                    "thread_ts": grp[1],
                    "source": grp[2],
                    "observed_at": oa,
                    "first_seen": fs,
                    "last_seen": ls,
                    "sightings": sg,
                    "sig": sig,
                    "dirty": False,
                }
                _seed_missing_child_sightings(grp[0], grp[1], grp[2], oa, oa, fs, ls, sg)
                continue
            # Consecutive identical observation in same (channel_id, thread_ts, source): coalesce.
            _seed_missing_child_sightings(
                grp[0], grp[1], grp[2], oa, keeper["observed_at"], fs, ls, sg
            )
            if fs < keeper["first_seen"]:
                keeper["first_seen"] = fs
            if ls > keeper["last_seen"]:
                keeper["last_seen"] = ls
            keeper["sightings"] += sg
            keeper["dirty"] = True
            remap[(grp[0], grp[1], grp[2], oa)] = keeper["observed_at"]
            self._conn.execute(
                """
                DELETE FROM thread_observations
                WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                """,
                (grp[0], grp[1], r["observed_at"], grp[2]),
            )
            merged += 1
        _flush_keeper(keeper)

        if remap:
            for tr in self._conn.execute(
                """
                SELECT channel_id, thread_ts, reply_count_reported_source
                FROM threads
                WHERE reply_count_reported_source IS NOT NULL
                  AND reply_count_reported_source != ''
                """
            ).fetchall():
                with contextlib.suppress(TypeError, json.JSONDecodeError):
                    parsed = json.loads(str(tr["reply_count_reported_source"]))
                    if isinstance(parsed, dict):
                        src = str(parsed.get("source") or "")
                        oa = str(parsed.get("observed_at") or "")
                        key = (str(tr["channel_id"]), str(tr["thread_ts"]), src, oa)
                        if key in remap:
                            new_src = json.dumps(
                                {"source": src, "observed_at": remap[key]},
                                separators=(",", ":"),
                            )
                            self._conn.execute(
                                """
                                UPDATE threads SET reply_count_reported_source=?
                                WHERE channel_id=? AND thread_ts=?
                                """,
                                (new_src, tr["channel_id"], tr["thread_ts"]),
                            )

        # Ensure threads.reply_count_last_seen accounts for coalesced last_seen watermarks.
        self._conn.execute(
            """
            UPDATE threads SET reply_count_last_seen = (
              SELECT MAX(COALESCE(NULLIF(o.last_seen, ''), o.observed_at))
              FROM thread_observations o
              WHERE o.channel_id=threads.channel_id
                AND o.thread_ts=threads.thread_ts
                AND o.reply_count IS NOT NULL
            )
            WHERE (
              SELECT MAX(COALESCE(NULLIF(o.last_seen, ''), o.observed_at))
              FROM thread_observations o
              WHERE o.channel_id=threads.channel_id
                AND o.thread_ts=threads.thread_ts
                AND o.reply_count IS NOT NULL
            ) > COALESCE(reply_count_last_seen, '')
            """
        )

        for k, v in (
            ("thread_observations_coalesce_v9", "1"),
            ("thread_observations_coalesce_v9_merged", str(merged)),
            ("thread_observations_coalesce_v9_zero_cleared", str(zero_cleared)),
        ):
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (k, v),
            )
        self._conn.commit()

    def _migrate_issue23_schema(self) -> None:
        """Schema v10: chimera repair, ingested_at, snapshot status (issue #23)."""
        if self.get_meta("issue23_observation_integrity_v10") != "1":
            self._migrate_issue23_schema_main()
        # Additive follow-up: normalize legacy bare-second ISO so lexical order
        # matches padded stamps written by pipeline/repo ``_utc_now``.
        self._normalize_bare_iso_timestamps_v10()

    def _migrate_issue23_schema_main(self) -> None:
        """One-shot v10 repair/backfill (idempotent via meta flag)."""
        # Best-effort local backup before destructive observation repair.
        backup_path = ""
        with contextlib.suppress(Exception):
            from slack_cache_mcp.backup import backup_archive

            db_path = Path(self._conn.execute("PRAGMA database_list").fetchone()[2] or "")
            if db_path.is_file():
                backups_dir = db_path.parent / "backups"
                result = backup_archive(db_path, backups_dir)
                if result.get("ok"):
                    backup_path = str(result.get("path") or "")

        # Additive columns
        msg_cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(messages)").fetchall()
        }
        if msg_cols and "ingested_at" not in msg_cols:
            self._conn.execute(
                "ALTER TABLE messages ADD COLUMN ingested_at TEXT NOT NULL DEFAULT ''"
            )
        ver_cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(message_versions)").fetchall()
        }
        if ver_cols and "ingested_at" not in ver_cols:
            self._conn.execute(
                "ALTER TABLE message_versions ADD COLUMN ingested_at TEXT NOT NULL DEFAULT ''"
            )
        sight_cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(message_sightings)").fetchall()
        }
        if sight_cols and "ingested_at" not in sight_cols:
            self._conn.execute(
                "ALTER TABLE message_sightings ADD COLUMN ingested_at TEXT NOT NULL DEFAULT ''"
            )
        snap_cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(snapshots)").fetchall()
        }
        if snap_cols and "status" not in snap_cols:
            self._conn.execute(
                "ALTER TABLE snapshots ADD COLUMN status TEXT NOT NULL DEFAULT 'ok'"
            )

        # Backfill ingested_at from change_log seq order / nearest monotonic neighbour HLC.
        ingested_backfilled = self._backfill_ingested_at_v10()

        # Abort unfinished snapshots from prior crashes.
        aborted = self._conn.execute(
            """
            UPDATE snapshots
            SET finished_at=COALESCE(finished_at, started_at),
                status='aborted',
                stats_json=CASE
                  WHEN json_valid(stats_json)
                  THEN json_set(stats_json, '$.abort_reason', 'unfinished_at_v10_migration')
                  ELSE json_object('abort_reason', 'unfinished_at_v10_migration')
                END
            WHERE finished_at IS NULL AND COALESCE(status, 'ok') != 'aborted'
            """
        ).rowcount

        # Ensure orphan snapshot ids referenced by sightings exist.
        orphan_inserted = 0
        for col in ("first_snapshot_id", "last_snapshot_id"):
            if col not in sight_cols and col not in {
                row[1]
                for row in self._conn.execute("PRAGMA table_info(message_sightings)").fetchall()
            }:
                continue
            orphans = self._conn.execute(
                f"""
                SELECT DISTINCT ms.{col} AS sid
                FROM message_sightings ms
                WHERE ms.{col} IS NOT NULL AND ms.{col} != ''
                  AND NOT EXISTS (
                    SELECT 1 FROM snapshots s WHERE s.snapshot_id = ms.{col}
                  )
                """
            ).fetchall()
            for o in orphans:
                sid = str(o["sid"])
                # Prefer a real source_id; fall back to any device source.
                src = self._conn.execute(
                    "SELECT source_id FROM sources ORDER BY first_seen ASC LIMIT 1"
                ).fetchone()
                if src is None:
                    continue
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO snapshots(
                      snapshot_id, source_id, started_at, finished_at, trigger,
                      stats_json, status
                    ) VALUES (?, ?, ?, ?, 'recovered_orphan', ?, 'aborted')
                    """,
                    (
                        sid,
                        src["source_id"],
                        _utc_now(),
                        _utc_now(),
                        json.dumps(
                            {"abort_reason": "orphan_sighting_ref", "recovered_at_v10": True},
                            separators=(",", ":"),
                        ),
                    ),
                )
                orphan_inserted += 1

        # Delete chimera raw-source observation rows (both v5 + strengthened invariants).
        deleted = self._delete_chimera_thread_observations_v10()

        for k, v in (
            ("issue23_observation_integrity_v10", "1"),
            ("issue23_v10_backup_path", backup_path),
            ("issue23_v10_chimeras_deleted", str(deleted)),
            ("issue23_v10_ingested_at_backfilled", str(ingested_backfilled)),
            ("issue23_v10_snapshots_aborted", str(aborted)),
            ("issue23_v10_orphan_snapshots_inserted", str(orphan_inserted)),
            ("issue23_needs_observation_rederive", "1"),
        ):
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (k, v),
            )
        self._conn.commit()

    def _normalize_bare_iso_timestamps_v10(self) -> int:
        """Rewrite bare ``…:SSZ`` stamps to ``…:SS.000000Z`` for lexical order.

        Pre-v10 rows and older writers used second-precision ISO without a
        fractional part. Those strings sort *after* padded ``.000001Z`` values
        even when they represent an earlier instant.

        Collision-safe for PK columns (``thread_observations.observed_at``,
        sightings keys): merge into the padded row when both forms exist, then
        delete the bare row. Also normalizes snapshot times and repairs any
        ``first_seen > last_seen`` inversions left by mixed-format coalescing.
        Idempotent via meta flag ``issue23_normalize_iso_frac_v10_safe3``.
        """
        if self.get_meta("issue23_normalize_iso_frac_v10_safe5") == "1":
            return 0

        total = 0
        total += self._normalize_thread_observation_iso_pks()
        total += self._normalize_thread_sighting_iso_pks()

        targets: list[tuple[str, tuple[str, ...]]] = [
            ("thread_observations", ("first_seen", "last_seen")),
            ("messages", ("first_seen", "last_seen", "ingested_at")),
            ("message_versions", ("first_seen", "last_seen", "ingested_at")),
            ("message_sightings", ("first_seen", "last_seen", "ingested_at")),
            ("threads", ("reply_count_observed_at", "reply_count_last_seen")),
            ("state_generations", ("first_seen", "last_seen")),
            ("snapshots", ("started_at", "finished_at")),
            ("sources", ("first_seen", "last_seen")),
        ]
        for table, cols in targets:
            present = {
                row[1]
                for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            if not present:
                continue
            for col in cols:
                if col not in present:
                    continue
                total += self._conn.execute(
                    f"""
                    UPDATE {table}
                    SET {col} = substr({col}, 1, 19) || '.000000Z'
                    WHERE {col} GLOB ?
                    """,
                    (_BARE_ISO_Z_GLOB,),
                ).rowcount

        # Repair inverted windows from mixed bare/padded coalescing.
        for table in ("thread_observations", "messages", "message_versions", "message_sightings"):
            present = {
                row[1]
                for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            if not {"first_seen", "last_seen"} <= present:
                continue
            total += self._conn.execute(
                f"""
                UPDATE {table}
                SET first_seen = min(first_seen, last_seen),
                    last_seen = max(first_seen, last_seen)
                WHERE first_seen != '' AND last_seen != ''
                  AND first_seen > last_seen
                """
            ).rowcount

        for k, v in (
            ("issue23_normalize_iso_frac_v10_safe5", "1"),
            ("issue23_normalize_iso_frac_v10_safe4", "1"),
            ("issue23_normalize_iso_frac_v10_safe3", "1"),
            ("issue23_normalize_iso_frac_v10_safe2", "1"),
            ("issue23_normalize_iso_frac_v10_safe", "1"),
            ("issue23_normalize_iso_frac_v10", "1"),
            ("issue23_v10_iso_frac_normalized", str(total)),
        ):
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (k, v),
            )
        self._conn.commit()
        return total

    def _normalize_thread_observation_iso_pks(self) -> int:
        """Pad ``observed_at`` PK values, merging collisions into the padded row."""
        cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(thread_observations)").fetchall()
        }
        if not cols:
            return 0
        changed = 0
        collisions = self._conn.execute(
            """
            SELECT b.channel_id, b.thread_ts, b.observed_at, b.source,
                   b.first_seen, b.last_seen, b.sightings,
                   b.reply_count AS b_rc, b.latest_reply AS b_lr,
                   b.reply_users_json AS b_ru,
                   p.observed_at AS padded_oa,
                   p.first_seen AS p_first, p.last_seen AS p_last, p.sightings AS p_sightings,
                   p.reply_count AS p_rc, p.latest_reply AS p_lr,
                   p.reply_users_json AS p_ru
            FROM thread_observations b
            JOIN thread_observations p
              ON p.channel_id=b.channel_id AND p.thread_ts=b.thread_ts AND p.source=b.source
             AND p.observed_at = substr(b.observed_at, 1, 19) || '.000000Z'
            WHERE b.observed_at GLOB ?
            """,
            (_BARE_ISO_Z_GLOB,),
        ).fetchall()
        for row in collisions:
            bare_oa = str(row["observed_at"])
            padded_oa = str(row["padded_oa"])
            # Pad before lexical min/max so bare ``…:17Z`` cannot beat ``…:17.000001Z``.
            fs = min(
                _pad_bare_iso_z(str(row["first_seen"] or bare_oa)),
                _pad_bare_iso_z(str(row["p_first"] or padded_oa)),
            )
            ls = max(
                _pad_bare_iso_z(str(row["last_seen"] or bare_oa)),
                _pad_bare_iso_z(str(row["p_last"] or padded_oa)),
            )
            bare_sg = max(1, int(row["sightings"] or 1))
            pad_sg = max(1, int(row["p_sightings"] or 1))
            sg = bare_sg + pad_sg
            # Preserve observation evidence: prefer a complete (rc, lr) pair;
            # never invent a chimera by cross-filling from both sides.
            b_rc, b_lr, b_ru = row["b_rc"], row["b_lr"], row["b_ru"]
            p_rc, p_lr, p_ru = row["p_rc"], row["p_lr"], row["p_ru"]
            bare_complete = b_rc is not None and bool(b_lr)
            pad_complete = p_rc is not None and bool(p_lr)
            if pad_complete and not bare_complete:
                m_rc, m_lr, m_ru = p_rc, p_lr, p_ru
            elif bare_complete and not pad_complete:
                m_rc, m_lr, m_ru = b_rc, b_lr, b_ru
            elif bare_complete and pad_complete:
                # Keep the chosen pair and its users together (no cross-row mix).
                m_rc, m_lr, m_ru = p_rc, p_lr, p_ru
            else:
                m_rc = p_rc if p_rc is not None else b_rc
                m_lr = p_lr if p_lr else b_lr
                m_ru = p_ru if p_ru else b_ru
                # Reject cross-fill chimera when each side supplies a different field.
                if (b_rc is not None and p_rc is None and b_lr is None and p_lr) or (
                    p_rc is not None and b_rc is None and p_lr is None and b_lr
                ):
                    m_rc, m_lr, m_ru = p_rc, p_lr, p_ru
            self._conn.execute(
                """
                UPDATE thread_observations
                SET first_seen=?, last_seen=?, sightings=?,
                    reply_count=?, latest_reply=?, reply_users_json=?
                WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                """,
                (
                    fs,
                    ls,
                    sg,
                    m_rc,
                    m_lr,
                    m_ru,
                    row["channel_id"],
                    row["thread_ts"],
                    padded_oa,
                    row["source"],
                ),
            )
            # Remap child sightings from bare run key to padded, merging counts.
            remapped_kids = 0
            if {"run_observed_at", "sighting_at", "sighting_count"} <= {
                c[1]
                for c in self._conn.execute(
                    "PRAGMA table_info(thread_observation_sightings)"
                ).fetchall()
            }:
                bare_kids = self._conn.execute(
                    """
                    SELECT sighting_at, sighting_count
                    FROM thread_observation_sightings
                    WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                    """,
                    (row["channel_id"], row["thread_ts"], row["source"], bare_oa),
                ).fetchall()
                for kid in bare_kids:
                    padded_sa = _pad_bare_iso_z(str(kid["sighting_at"]))
                    cnt = max(1, int(kid["sighting_count"] or 1))
                    self._conn.execute(
                        """
                        INSERT INTO thread_observation_sightings(
                          channel_id, thread_ts, source, run_observed_at,
                          sighting_at, sighting_count
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        ON CONFLICT(channel_id, thread_ts, source, run_observed_at, sighting_at)
                        DO UPDATE SET
                          sighting_count = sighting_count + excluded.sighting_count
                        """,
                        (
                            row["channel_id"],
                            row["thread_ts"],
                            row["source"],
                            padded_oa,
                            padded_sa,
                            cnt,
                        ),
                    )
                    remapped_kids += 1
                self._conn.execute(
                    """
                    DELETE FROM thread_observation_sightings
                    WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                    """,
                    (row["channel_id"], row["thread_ts"], row["source"], bare_oa),
                )
                # Reconcile child ledger to the merged parent aggregate. Remapped
                # bare children alone can under-count when the padded parent had
                # aggregate sightings but no child rows (or vice versa).
                pad_kids = self._conn.execute(
                    """
                    SELECT COALESCE(SUM(sighting_count), 0) AS total
                    FROM thread_observation_sightings
                    WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                    """,
                    (row["channel_id"], row["thread_ts"], row["source"], padded_oa),
                ).fetchone()
                child_total = int(pad_kids["total"] or 0) if pad_kids else 0
                missing = sg - child_total
                if missing > 0:
                    self._conn.execute(
                        """
                        INSERT INTO thread_observation_sightings(
                          channel_id, thread_ts, source, run_observed_at,
                          sighting_at, sighting_count
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        ON CONFLICT(channel_id, thread_ts, source, run_observed_at, sighting_at)
                        DO UPDATE SET
                          sighting_count = sighting_count + excluded.sighting_count
                        """,
                        (
                            row["channel_id"],
                            row["thread_ts"],
                            row["source"],
                            padded_oa,
                            fs,
                            missing,
                        ),
                    )
            self._conn.execute(
                """
                DELETE FROM thread_observations
                WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                """,
                (row["channel_id"], row["thread_ts"], bare_oa, row["source"]),
            )
            changed += 1

        changed += self._conn.execute(
            """
            UPDATE thread_observations
            SET observed_at = substr(observed_at, 1, 19) || '.000000Z'
            WHERE observed_at GLOB ?
            """,
            (_BARE_ISO_Z_GLOB,),
        ).rowcount
        return changed

    def _normalize_thread_sighting_iso_pks(self) -> int:
        """Pad sighting PK timestamps, merging ``sighting_count`` on collisions."""
        cols = {
            row[1]
            for row in self._conn.execute(
                "PRAGMA table_info(thread_observation_sightings)"
            ).fetchall()
        }
        if not {"run_observed_at", "sighting_at", "sighting_count"} <= cols:
            return 0
        changed = 0
        bare_rows = self._conn.execute(
            """
            SELECT channel_id, thread_ts, source, run_observed_at, sighting_at, sighting_count
            FROM thread_observation_sightings
            WHERE run_observed_at GLOB ? OR sighting_at GLOB ?
            """,
            (_BARE_ISO_Z_GLOB, _BARE_ISO_Z_GLOB),
        ).fetchall()
        for row in bare_rows:
            padded_roa = _pad_bare_iso_z(str(row["run_observed_at"]))
            padded_sa = _pad_bare_iso_z(str(row["sighting_at"]))
            bare_roa = str(row["run_observed_at"])
            bare_sa = str(row["sighting_at"])
            if padded_roa == bare_roa and padded_sa == bare_sa:
                continue
            cnt = max(1, int(row["sighting_count"] or 1))
            self._conn.execute(
                """
                INSERT INTO thread_observation_sightings(
                  channel_id, thread_ts, source, run_observed_at,
                  sighting_at, sighting_count
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(channel_id, thread_ts, source, run_observed_at, sighting_at)
                DO UPDATE SET
                  sighting_count = sighting_count + excluded.sighting_count
                """,
                (
                    row["channel_id"],
                    row["thread_ts"],
                    row["source"],
                    padded_roa,
                    padded_sa,
                    cnt,
                ),
            )
            self._conn.execute(
                """
                DELETE FROM thread_observation_sightings
                WHERE channel_id=? AND thread_ts=? AND source=?
                  AND run_observed_at=? AND sighting_at=?
                """,
                (
                    row["channel_id"],
                    row["thread_ts"],
                    row["source"],
                    bare_roa,
                    bare_sa,
                ),
            )
            changed += 1
        return changed

    def _backfill_ingested_at_v10(self) -> int:
        """Fill ingested_at as MIN(local HLC wall time, first_seen seed).

        Walks local message_version change_log in seq order and keeps the
        earliest wall time (``ingested_at > ?``). P1-4 / issue #25: capture
        first_seen must not leave a later write-time cursor that hides early
        history from ``whats_new``. Later v11 rebackfill applies the same MIN
        with an explicit local-capture filter.
        """
        # Seed empty ingested_at from first_seen as a baseline.
        self._conn.execute(
            """
            UPDATE messages
            SET ingested_at=CASE
              WHEN ingested_at IS NULL OR ingested_at='' THEN first_seen
              ELSE ingested_at
            END
            """
        )
        self._conn.execute(
            """
            UPDATE message_versions
            SET ingested_at=CASE
              WHEN ingested_at IS NULL OR ingested_at='' THEN first_seen
              ELSE ingested_at
            END
            """
        )
        self._conn.execute(
            """
            UPDATE message_sightings
            SET ingested_at=CASE
              WHEN ingested_at IS NULL OR ingested_at='' THEN first_seen
              ELSE ingested_at
            END
            """
        )
        # Prefer change_log HLC wall time ordered by seq for message_version entities.
        # Restrict to local capture profile kinds (issue #25 Copilot R3).
        updated = 0
        rows = self._conn.execute(
            f"""
            SELECT cl.seq, cl.hlc, cl.entity_key, cl.payload_json
            FROM change_log cl
            WHERE cl.entity='message_version'
              AND EXISTS (
                SELECT 1 FROM sources s
                WHERE s.device_id=cl.device_id
                  AND s.kind IN ({_LOCAL_CAPTURE_KIND_SQL})
              )
            ORDER BY cl.seq ASC
            """
        ).fetchall()
        prev_monotonic_iso: str | None = None
        for r in rows:
            hlc = str(r["hlc"] or "")
            iso = _hlc_wall_to_iso(hlc) or prev_monotonic_iso
            if iso is None:
                continue
            if prev_monotonic_iso and iso < prev_monotonic_iso:
                iso = prev_monotonic_iso
            prev_monotonic_iso = iso
            key = str(r["entity_key"] or "")
            parts = key.split("|")
            if len(parts) < 3:
                with contextlib.suppress(TypeError, json.JSONDecodeError):
                    payload = json.loads(r["payload_json"] or "{}")
                    if isinstance(payload, dict):
                        parts = [
                            str(payload.get("channel_id") or ""),
                            str(payload.get("ts") or ""),
                            str(payload.get("content_sha256") or ""),
                        ]
            if len(parts) < 3 or not parts[0] or not parts[1]:
                continue
            channel_id, ts, sha = parts[0], parts[1], parts[2]
            cur = self._conn.execute(
                """
                UPDATE messages SET ingested_at=?
                WHERE channel_id=? AND ts=?
                  AND (ingested_at='' OR ingested_at IS NULL OR ingested_at > ?)
                """,
                (iso, channel_id, ts, iso),
            )
            updated += int(cur.rowcount or 0)
            if sha:
                self._conn.execute(
                    """
                    UPDATE message_versions SET ingested_at=?
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                      AND (ingested_at='' OR ingested_at IS NULL OR ingested_at > ?)
                    """,
                    (iso, channel_id, ts, sha, iso),
                )
        # Repair non-monotonic change_log HLC in seq order.
        self._repair_change_log_hlc_monotonic_v10()
        return updated

    def _repair_change_log_hlc_monotonic_v10(self) -> int:
        """Force change_log.hlc to be strictly increasing with seq."""
        # Stream the cursor — do not fetchall() the whole outbox (R14 #6).
        rows = self._conn.execute(
            "SELECT seq, hlc, device_id FROM change_log ORDER BY seq ASC"
        )
        fixed = 0
        previous: dict[str, tuple[int, int]] = {}
        for r in rows:
            hlc = str(r["hlc"] or "")
            row_device = str(r["device_id"] or "repair")
            try:
                from slack_cache_mcp.ingest.hlc import parse_hlc

                wall, counter, device = parse_hlc(hlc)
            except ValueError:
                wall, counter, device = 0, 0, row_device
            prev = previous.get(row_device)
            if prev is not None:
                pw, pc = prev
                if (wall, counter) <= (pw, pc):
                    wall, counter = pw, pc + 1
                    new_hlc = f"{wall}-{counter}-{device}"
                    self._conn.execute(
                        "UPDATE change_log SET hlc=? WHERE seq=?",
                        (new_hlc, r["seq"]),
                    )
                    fixed += 1
                    previous[row_device] = (wall, counter)
                    continue
            previous[row_device] = (wall, counter)
        return fixed

    def _delete_chimera_thread_observations_v10(self) -> int:
        """Delete raw-source observation rows that fail inventory chimera invariants.

        Tip-only cross-observation deletes (older higher-rc vs newer lower-rc, or
        tip behind ``threads.last_reply_ts``) are unsafe: genuine reply deletions
        produce valid ``(5,150)`` then ``(4,200)`` history that v11 must still see.
        Only inventory-backed lag/under-cover on complete threads are removed here
        (same evidence as v11; issue #25 Copilot R5).
        """
        deleted = 0
        touched: set[tuple[str, str]] = set()
        cleared_by_thread: dict[tuple[str, str], set[str]] = {}

        def _delete_rows(rows: list[Any]) -> None:
            nonlocal deleted
            for r in rows:
                channel_id = str(r["channel_id"])
                thread_ts = str(r["thread_ts"])
                observed_at = str(r["observed_at"])
                source = str(r["source"])
                lr = r["latest_reply"]
                self._conn.execute(
                    """
                    DELETE FROM thread_observation_sightings
                    WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                    """,
                    (channel_id, thread_ts, source, observed_at),
                )
                cur = self._conn.execute(
                    """
                    DELETE FROM thread_observations
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (channel_id, thread_ts, observed_at, source),
                )
                deleted += int(cur.rowcount or 0)
                touched.add((channel_id, thread_ts))
                if lr:
                    cleared_by_thread.setdefault((channel_id, thread_ts), set()).add(
                        str(lr)
                    )

        lag_rows = self._conn.execute(
            """
            SELECT o.channel_id, o.thread_ts, o.observed_at, o.source, o.latest_reply
            FROM thread_observations o
            JOIN threads t ON t.channel_id=o.channel_id AND t.thread_ts=o.thread_ts
            WHERE t.coverage_state='complete'
              AND o.source NOT IN ('captured_floor','recovered_backup')
              AND o.source NOT LIKE 'derived.%'
              AND o.reply_count IS NOT NULL AND o.latest_reply IS NOT NULL
              AND o.reply_count < (
                SELECT COUNT(*) FROM messages m
                WHERE m.channel_id=o.channel_id AND m.thread_ts=o.thread_ts
                  AND m.is_reply=1 AND COALESCE(m.is_edit_artifact,0)=0
                  AND m.deleted_state='none'
                  AND m.ts_num <= CAST(o.latest_reply AS REAL)
              )
            """
        ).fetchall()
        _delete_rows(lag_rows)
        chimera_rows = self._conn.execute(
            """
            SELECT o.channel_id, o.thread_ts, o.observed_at, o.source, o.latest_reply
            FROM thread_observations o
            JOIN threads t ON t.channel_id=o.channel_id AND t.thread_ts=o.thread_ts
            WHERE t.coverage_state='complete'
              AND o.source NOT IN ('captured_floor','recovered_backup')
              AND o.source NOT LIKE 'derived.%'
              AND o.source NOT LIKE '%historical%'
              AND o.reply_count IS NOT NULL AND o.latest_reply IS NOT NULL
              AND o.reply_count > (
                SELECT COUNT(*) FROM messages m
                WHERE m.channel_id=o.channel_id AND m.thread_ts=o.thread_ts
                  AND m.is_reply=1 AND COALESCE(m.is_edit_artifact,0)=0
                  AND m.ts_num <= CAST(o.latest_reply AS REAL)
              )
            """
        ).fetchall()
        _delete_rows(chimera_rows)
        for channel_id, thread_ts in touched:
            self._reresolve_thread_reply_meta(
                channel_id,
                thread_ts,
                cleanup=True,
                cleared_tips=cleared_by_thread.get((channel_id, thread_ts)),
            )
        return deleted

    def _migrate_issue25_schema(self) -> None:
        """Schema v11: leftover chimera/lag cleanup, ingested_at MIN, orphans (issue #25)."""
        if self.get_meta("issue25_observation_integrity_v11") == "1":
            # Archives that completed v11 before R23 still need a one-shot
            # multi-version reproject (hist-inflated projections stay stale).
            if self.get_meta("issue25_multi_version_reprojected") is None:
                n = self._reproject_multi_version_messages_v11()
                self._conn.execute(
                    """
                    INSERT INTO meta(key, value) VALUES (?, ?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    """,
                    ("issue25_multi_version_reprojected", str(n)),
                )
                self._conn.commit()
            return
        # Best-effort local backup before destructive observation/change-log repair.
        # v10 archives skip the v10 backup path, so v11 must take its own snapshot.
        backup_path = ""
        with contextlib.suppress(Exception):
            from slack_cache_mcp.backup import backup_archive

            db_path = Path(
                self._conn.execute("PRAGMA database_list").fetchone()[2] or ""
            )
            if db_path.is_file():
                backups_dir = db_path.parent / "backups"
                # Distinct v11 label so a same-second v10 backup is not overwritten.
                result = backup_archive(db_path, backups_dir, label="v11")
                if result.get("ok"):
                    backup_path = str(result.get("path") or "")
        deleted = self._delete_chimera_and_lag_observations_v11()
        ingested_fixed = self._rebackfill_ingested_at_min_v11()
        orphans_fixed = self._repair_orphan_snapshot_refs_v11()
        hlc_fixed = self._repair_change_log_hlc_monotonic_v10()
        rehashed = self._rehash_change_log_canonical_identity_v11()
        # Selection rules changed under v11 (live_selection_last_seen); rebuild
        # multi-version projections + search docs before the completion marker
        # so reads are not stuck on a hist-inflated winner (R23 #1).
        reprojected = self._reproject_multi_version_messages_v11()
        for k, v in (
            ("issue25_observation_integrity_v11", "1"),
            ("issue25_v11_backup_path", backup_path),
            ("issue25_chimeras_deleted", str(deleted)),
            ("issue25_ingested_at_rebackfilled", str(ingested_fixed)),
            ("issue25_orphan_snapshots_repaired", str(orphans_fixed)),
            ("issue25_hlc_monotonic_fixed", str(hlc_fixed)),
            ("issue25_change_log_rehashed", str(rehashed)),
            ("issue25_multi_version_reprojected", str(reprojected)),
        ):
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (k, v),
            )
        self._conn.commit()

    def _reproject_multi_version_messages_v11(self) -> int:
        """Rebuild projections for messages with rival versions (issue #25 R23 #1)."""
        rows = self._conn.execute(
            """
            SELECT channel_id, ts FROM message_versions
            GROUP BY channel_id, ts
            HAVING COUNT(*) > 1
            ORDER BY channel_id, ts
            """
        ).fetchall()
        count = 0
        for i, r in enumerate(rows, 1):
            channel_id = str(r["channel_id"])
            ts = str(r["ts"])
            meta = self.reproject_message(channel_id, ts, commit=False)
            if meta is None:
                continue
            self.refresh_message_search_docs(
                channel_id,
                ts,
                previous_thread_ts=meta.get("previous_thread_ts"),
                is_new_msg=bool(meta.get("is_new_msg")),
                commit=False,
            )
            count += 1
            if i % 200 == 0:
                self._conn.commit()
        return count

    def _delete_chimera_and_lag_observations_v11(self) -> int:
        """Delete raw-source rows where reply_count ≠ captured replies ≤ latest_reply.

        Covers same-rc wrong-latest_reply chimeras (rc > captured_le_lr) and the
        rc-lags-by-one artefact (rc < captured_le_lr). Limited to complete threads;
        genuine reply deletions on incomplete threads are left alone.

        Lag rows are removed *before* the strengthened v6 pass so a true higher-rc
        pair with the same ``latest_reply`` is not mistaken for a chimera.
        """
        deleted = 0
        touched: set[tuple[str, str]] = set()
        cleared_by_thread: dict[tuple[str, str], set[str]] = {}

        def _delete_rows(rows: list[Any]) -> None:
            nonlocal deleted
            for r in rows:
                channel_id = str(r["channel_id"])
                thread_ts = str(r["thread_ts"])
                observed_at = str(r["observed_at"])
                source = str(r["source"])
                lr = r["latest_reply"]
                self._conn.execute(
                    """
                    DELETE FROM thread_observation_sightings
                    WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                    """,
                    (channel_id, thread_ts, source, observed_at),
                )
                cur = self._conn.execute(
                    """
                    DELETE FROM thread_observations
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (channel_id, thread_ts, observed_at, source),
                )
                deleted += int(cur.rowcount or 0)
                touched.add((channel_id, thread_ts))
                if lr:
                    cleared_by_thread.setdefault((channel_id, thread_ts), set()).add(
                        str(lr)
                    )

        # Lag: live replies only (deleted archived replies must not inflate lag).
        lag_rows = self._conn.execute(
            """
            SELECT o.channel_id, o.thread_ts, o.observed_at, o.source, o.latest_reply
            FROM thread_observations o
            JOIN threads t ON t.channel_id=o.channel_id AND t.thread_ts=o.thread_ts
            WHERE t.coverage_state='complete'
              AND o.source NOT IN ('captured_floor','recovered_backup')
              AND o.source NOT LIKE 'derived.%'
              AND o.reply_count IS NOT NULL AND o.latest_reply IS NOT NULL
              AND o.reply_count < (
                SELECT COUNT(*) FROM messages m
                WHERE m.channel_id=o.channel_id AND m.thread_ts=o.thread_ts
                  AND m.is_reply=1 AND COALESCE(m.is_edit_artifact,0)=0
                  AND m.deleted_state='none'
                  AND m.ts_num <= CAST(o.latest_reply AS REAL)
              )
            """
        ).fetchall()
        _delete_rows(lag_rows)
        # Under-cover / chimera: include deleted archived replies so a valid
        # pre-deletion (rc, tip) is not deleted when live count alone is lower.
        # Historical pairs are exempt: complete inventory today does not prove
        # every past reply was archived (R7 write-path / R9 migration).
        chimera_rows = self._conn.execute(
            """
            SELECT o.channel_id, o.thread_ts, o.observed_at, o.source, o.latest_reply
            FROM thread_observations o
            JOIN threads t ON t.channel_id=o.channel_id AND t.thread_ts=o.thread_ts
            WHERE t.coverage_state='complete'
              AND o.source NOT IN ('captured_floor','recovered_backup')
              AND o.source NOT LIKE 'derived.%'
              AND o.source NOT LIKE '%historical%'
              AND o.reply_count IS NOT NULL AND o.latest_reply IS NOT NULL
              AND o.reply_count > (
                SELECT COUNT(*) FROM messages m
                WHERE m.channel_id=o.channel_id AND m.thread_ts=o.thread_ts
                  AND m.is_reply=1 AND COALESCE(m.is_edit_artifact,0)=0
                  AND m.ts_num <= CAST(o.latest_reply AS REAL)
              )
            """
        ).fetchall()
        _delete_rows(chimera_rows)

        # Do not delete older higher-rc pairs solely because a later lower-rc
        # observation has a newer tip: deletions can produce genuine (5,100)
        # then (4,200). Inventory lag/under-cover deletes above already cover
        # complete-thread evidence (issue #25 Copilot R4).

        for channel_id, thread_ts in touched:
            self._reresolve_thread_reply_meta(
                channel_id,
                thread_ts,
                cleanup=True,
                cleared_tips=cleared_by_thread.get((channel_id, thread_ts)),
            )
        return deleted

    def _rebackfill_ingested_at_min_v11(self) -> int:
        """Force ingested_at to the earliest *local* version HLC / first_seen (issue #25 P1-4).

        Peer change_log HLCs record the peer's write clock, not this archive's
        ingestion time, so they are excluded from the MIN walk.
        """
        updated = 0
        # Seed empty from first_seen.
        for table in ("messages", "message_versions", "message_sightings"):
            cols = {
                row[1] for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            if "ingested_at" not in cols or "first_seen" not in cols:
                continue
            self._conn.execute(
                f"""
                UPDATE {table}
                SET ingested_at=CASE
                  WHEN ingested_at IS NULL OR ingested_at='' THEN first_seen
                  WHEN first_seen IS NOT NULL AND first_seen!='' AND first_seen < ingested_at
                  THEN first_seen
                  ELSE ingested_at
                END
                """
            )
        # Walk local message_version change_log in seq order; keep MIN wall time.
        # Iterate the cursor (no fetchall) so large outboxes do not load every
        # payload into memory at once (issue #25 Copilot R7).
        earliest: dict[tuple[str, str], str] = {}
        version_earliest: dict[tuple[str, str, str], str] = {}
        # Positive local-capture filter: devices with real Slack profile kinds.
        # Negative peer filters miss peers that never got kind='peer'.
        rows = self._conn.execute(
            f"""
            SELECT cl.seq, cl.hlc, cl.entity_key, cl.payload_json
            FROM change_log cl
            WHERE cl.entity='message_version'
              AND EXISTS (
                SELECT 1 FROM sources s
                WHERE s.device_id=cl.device_id
                  AND s.kind IN ({_LOCAL_CAPTURE_KIND_SQL})
              )
            ORDER BY cl.seq ASC
            """
        )
        for r in rows:
            iso = _hlc_wall_to_iso(str(r["hlc"] or ""))
            if iso is None:
                continue
            key = str(r["entity_key"] or "")
            parts = key.split("|")
            if len(parts) < 3:
                with contextlib.suppress(TypeError, json.JSONDecodeError):
                    payload = json.loads(r["payload_json"] or "{}")
                    if isinstance(payload, dict):
                        parts = [
                            str(payload.get("channel_id") or ""),
                            str(payload.get("ts") or ""),
                            str(payload.get("content_sha256") or ""),
                        ]
            if len(parts) < 3 or not parts[0] or not parts[1]:
                continue
            channel_id, ts, sha = parts[0], parts[1], parts[2]
            msg_key = (channel_id, ts)
            prev = earliest.get(msg_key)
            if prev is None or iso < prev:
                earliest[msg_key] = iso
            if sha:
                vkey = (channel_id, ts, sha)
                vprev = version_earliest.get(vkey)
                if vprev is None or iso < vprev:
                    version_earliest[vkey] = iso
        for (channel_id, ts), iso in earliest.items():
            cur = self._conn.execute(
                """
                UPDATE messages SET ingested_at=?
                WHERE channel_id=? AND ts=?
                  AND (ingested_at='' OR ingested_at IS NULL OR ingested_at > ?)
                """,
                (iso, channel_id, ts, iso),
            )
            updated += int(cur.rowcount or 0)
        for (channel_id, ts, sha), iso in version_earliest.items():
            self._conn.execute(
                """
                UPDATE message_versions SET ingested_at=?
                WHERE channel_id=? AND ts=? AND content_sha256=?
                  AND (ingested_at='' OR ingested_at IS NULL OR ingested_at > ?)
                """,
                (iso, channel_id, ts, sha, iso),
            )
        return updated

    def _ensure_change_log_sha_aliases_table(self) -> None:
        """Persist pre-rehash payload hashes so peer replay stays idempotent."""
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS change_log_sha_aliases (
              device_id TEXT NOT NULL,
              entity TEXT NOT NULL,
              entity_key TEXT NOT NULL,
              old_sha TEXT NOT NULL,
              new_sha TEXT NOT NULL,
              PRIMARY KEY (device_id, entity, entity_key, old_sha)
            ) STRICT
            """
        )

    def record_change_log_sha_alias(
        self,
        *,
        device_id: str,
        entity: str,
        entity_key: str,
        old_sha: str,
        new_sha: str,
    ) -> None:
        """Remember a legacy→canonical change_log payload hash mapping."""
        if (
            not device_id
            or not entity
            or not entity_key
            or not old_sha
            or not new_sha
            or old_sha == new_sha
        ):
            return
        self._ensure_change_log_sha_aliases_table()
        self._conn.execute(
            """
            INSERT INTO change_log_sha_aliases(
              device_id, entity, entity_key, old_sha, new_sha
            ) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(device_id, entity, entity_key, old_sha)
            DO UPDATE SET new_sha=excluded.new_sha
            """,
            (device_id, entity, entity_key, old_sha, new_sha),
        )

    def _rehash_change_log_canonical_identity_v11(self) -> int:
        """Rewrite change_log.payload_sha256 with canonical_payload_identity (issue #25)."""
        import hashlib

        from slack_cache_mcp.sync.outbox import payload_sha256 as _payload_sha256

        self._ensure_change_log_sha_aliases_table()
        # Bounded batches: large archives with repeated payloads can OOM if
        # every row is loaded at once. Advance the cursor before processing
        # because the loop may delete rows (issue #25 Copilot R6).
        batch_size = 500
        last_seq = 0
        updated = 0
        while True:
            rows = self._conn.execute(
                """
                SELECT seq, device_id, entity, entity_key, payload_json, payload_sha256
                FROM change_log
                WHERE seq > ?
                ORDER BY seq ASC
                LIMIT ?
                """,
                (last_seq, batch_size),
            ).fetchall()
            if not rows:
                break
            last_seq = int(rows[-1]["seq"])
            for r in rows:
                try:
                    payload = json.loads(r["payload_json"] or "{}")
                except (TypeError, json.JSONDecodeError):
                    continue
                if not isinstance(payload, dict):
                    continue
                new_sha = _payload_sha256(payload)
                old_sha = str(r["payload_sha256"] or "")
                if new_sha == old_sha:
                    continue
                clash = self._conn.execute(
                    """
                    SELECT 1 FROM change_log
                    WHERE device_id=? AND entity=? AND entity_key=? AND payload_sha256=?
                      AND seq!=?
                    """,
                    (r["device_id"], r["entity"], r["entity_key"], new_sha, r["seq"]),
                ).fetchone()
                if clash:
                    # A→B→A returns (message_version *and* directory) share a
                    # canonical identity with the first A. Prefer keeping the later
                    # transition by salting with the row HLC (issue #25 Copilot R3/R5).
                    hlc_row = self._conn.execute(
                        "SELECT hlc FROM change_log WHERE seq=?",
                        (r["seq"],),
                    ).fetchone()
                    hlc_val = (
                        str(hlc_row["hlc"] or r["seq"]) if hlc_row else str(r["seq"])
                    )
                    salted = hashlib.sha256(f"{new_sha}|{hlc_val}".encode()).hexdigest()
                    still = self._conn.execute(
                        """
                        SELECT 1 FROM change_log
                        WHERE device_id=? AND entity=? AND entity_key=?
                          AND payload_sha256=? AND seq!=?
                        """,
                        (
                            r["device_id"],
                            r["entity"],
                            r["entity_key"],
                            salted,
                            r["seq"],
                        ),
                    ).fetchone()
                    if still:
                        # Alias legacy transport hash to the surviving canonical
                        # row before deleting, so peer replay stays idempotent (R5).
                        self.record_change_log_sha_alias(
                            device_id=str(r["device_id"]),
                            entity=str(r["entity"]),
                            entity_key=str(r["entity_key"]),
                            old_sha=old_sha,
                            new_sha=new_sha,
                        )
                        self._conn.execute(
                            "DELETE FROM change_log WHERE seq=?", (r["seq"],)
                        )
                        updated += 1
                        continue
                    new_sha = salted
                self._conn.execute(
                    "UPDATE change_log SET payload_sha256=? WHERE seq=?",
                    (new_sha, r["seq"]),
                )
                # Keep the pre-rehash transport id so peer replay of old bundles
                # still hits has_change_log (issue #25 Copilot R4).
                self.record_change_log_sha_alias(
                    device_id=str(r["device_id"]),
                    entity=str(r["entity"]),
                    entity_key=str(r["entity_key"]),
                    old_sha=old_sha,
                    new_sha=new_sha,
                )
                updated += 1
        return updated

    def _repair_orphan_snapshot_refs_v11(self) -> int:
        """Ensure every sighting snapshot id exists (null-safe insert of placeholders)."""
        sight_cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(message_sightings)").fetchall()
        }
        if not sight_cols:
            return 0
        repaired = 0
        for col in ("first_snapshot_id", "last_snapshot_id"):
            if col not in sight_cols:
                continue
            orphans = self._conn.execute(
                f"""
                SELECT DISTINCT ms.{col} AS sid, ms.device_id AS device_id
                FROM message_sightings ms
                WHERE ms.{col} IS NOT NULL AND ms.{col} != ''
                  AND NOT EXISTS (
                    SELECT 1 FROM snapshots s WHERE s.snapshot_id = ms.{col}
                  )
                """
            ).fetchall()
            for o in orphans:
                sid = str(o["sid"])
                device_id = str(o["device_id"] or "")
                self._ensure_snapshot_for_sighting(sid, device_id or "orphan")
                repaired += 1
        return repaired

    def _migrate_edit_artifacts(self) -> None:
        """Mark phantom edit-stamp rows as is_edit_artifact=1 (idempotent).

        Strict match (issue #12 P0-1): same channel; ``ts`` equals a peer's current
        *or historical* ``edited_ts`` (any ``message_versions`` row); same user
        (peer message author *or* ``edited.user`` on that version); empty text;
        no files/blocks; subtype null.
        """
        candidates = self._conn.execute(
            """
            SELECT m.channel_id, m.ts, m.user_id, m.text, m.subtype, m.has_files,
                   m.rowid AS m_rowid
            FROM messages m
            WHERE COALESCE(m.is_edit_artifact, 0)=0
              AND (m.subtype IS NULL OR m.subtype='')
              AND (m.text IS NULL OR m.text='')
              AND COALESCE(m.has_files, 0)=0
              AND (
                EXISTS (
                  SELECT 1 FROM messages o
                  WHERE o.channel_id=m.channel_id
                    AND o.edited_ts=m.ts
                    AND o.ts!=m.ts
                    AND (
                      (o.user_id IS NULL AND m.user_id IS NULL)
                      OR o.user_id=m.user_id
                    )
                    AND COALESCE(o.is_edit_artifact, 0)=0
                )
                OR EXISTS (
                  SELECT 1 FROM message_versions v
                  WHERE v.channel_id=m.channel_id
                    AND v.edited_ts=m.ts
                    AND v.ts!=m.ts
                    AND COALESCE(v.is_edit_artifact, 0)=0
                    AND (
                      (v.user_id IS NULL AND m.user_id IS NULL)
                      OR v.user_id=m.user_id
                      OR (
                        m.user_id IS NOT NULL
                        AND json_extract(v.raw_json, '$.edited.user')=m.user_id
                      )
                    )
                )
              )
            """
        ).fetchall()
        marked = 0
        for row in candidates:
            # Confirm no blocks/files in any version raw
            vers = self._conn.execute(
                """
                SELECT raw_json FROM message_versions
                WHERE channel_id=? AND ts=?
                """,
                (row["channel_id"], row["ts"]),
            ).fetchall()
            if any(_raw_has_blocks_or_files(v["raw_json"]) for v in vers):
                continue
            self._mark_edit_artifact(row["channel_id"], row["ts"])
            marked += 1
        # Always refresh meta so re-runs stay idempotent and report cumulative total.
        total = self._conn.execute(
            "SELECT COUNT(*) AS c FROM messages WHERE COALESCE(is_edit_artifact,0)=1"
        ).fetchone()["c"]
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('edit_artifact_migration_count', ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (str(total),),
        )
        # Keep marked count available for tests that inspect the last pass.
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('edit_artifact_migration_last_pass', ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (str(marked),),
        )

    def _mark_edit_artifact(self, channel_id: str, ts: str) -> None:
        """Sticky soft-exclude: mark message + all versions as edit artifacts."""
        self._conn.execute(
            "UPDATE messages SET is_edit_artifact=1 WHERE channel_id=? AND ts=?",
            (channel_id, ts),
        )
        self._conn.execute(
            """
            UPDATE message_versions SET is_edit_artifact=1
            WHERE channel_id=? AND ts=?
            """,
            (channel_id, ts),
        )
        self._purge_search_docs_after_edit_artifact(channel_id, ts)

    def _purge_search_docs_after_edit_artifact(self, channel_id: str, ts: str) -> None:
        """Drop retrieval docs that could still surface a newly marked phantom.

        Narrow scope: message doc for this ts, thread doc anchored at this ts
        *or* the message's parent ``thread_ts``, and window docs whose
        [start_ts, end_ts] span this ts. Unrelated thread/window docs in the
        channel are left intact; windows are marked dirty so the daemon
        rebuilds them without the artifact.
        """
        row = self._conn.execute(
            "SELECT rowid, thread_ts FROM messages WHERE channel_id=? AND ts=?",
            (channel_id, ts),
        ).fetchone()
        message_rowid = int(row["rowid"]) if row else None
        thread_ts = str(row["thread_ts"]) if row and row["thread_ts"] else None
        # Parent thread anchor (reply phantoms) OR the artifact ts itself.
        thread_anchors = [ts]
        if thread_ts and thread_ts != ts:
            thread_anchors.append(thread_ts)
        thread_placeholders = ",".join("?" for _ in thread_anchors)
        if message_rowid is not None:
            docs = self._conn.execute(
                f"""
                SELECT doc_id FROM search_docs
                WHERE channel_id=? AND (
                  (kind='message' AND (anchor_ts=? OR message_rowid=?))
                  OR (kind='thread' AND anchor_ts IN ({thread_placeholders}))
                  OR (
                    kind='window'
                    AND start_ts IS NOT NULL AND end_ts IS NOT NULL
                    AND CAST(start_ts AS REAL) <= CAST(? AS REAL)
                    AND CAST(end_ts AS REAL) >= CAST(? AS REAL)
                  )
                )
                """,
                (channel_id, ts, message_rowid, *thread_anchors, ts, ts),
            ).fetchall()
        else:
            docs = self._conn.execute(
                f"""
                SELECT doc_id FROM search_docs
                WHERE channel_id=? AND (
                  (kind='message' AND anchor_ts=?)
                  OR (kind='thread' AND anchor_ts IN ({thread_placeholders}))
                  OR (
                    kind='window'
                    AND start_ts IS NOT NULL AND end_ts IS NOT NULL
                    AND CAST(start_ts AS REAL) <= CAST(? AS REAL)
                    AND CAST(end_ts AS REAL) >= CAST(? AS REAL)
                  )
                )
                """,
                (channel_id, ts, *thread_anchors, ts, ts),
            ).fetchall()
        self._delete_search_doc_ids([int(d["doc_id"]) for d in docs])
        # Rebuild legitimate parent thread docs (daemon only drains windows).
        for anchor in thread_anchors:
            if anchor == ts and thread_ts and thread_ts != ts:
                # Skip rebuilding a thread doc anchored on the phantom itself.
                continue
            self._rebuild_thread_search_doc(channel_id, anchor)
        with contextlib.suppress(Exception):
            self.mark_windows_dirty(channel_id)

    def _queue_thread_doc_rebuild(self, channel_id: str, thread_ts: str) -> None:
        """Durably queue a thread search-doc rebuild (survives failed attempts)."""
        key = f"{channel_id}|{thread_ts}"
        raw = self.get_meta("pending_thread_doc_rebuilds") or "[]"
        try:
            pending = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            pending = []
        if not isinstance(pending, list):
            pending = []
        if key not in pending:
            pending.append(key)
        self.set_meta("pending_thread_doc_rebuilds", json.dumps(pending), commit=False)

    def _drain_pending_thread_doc_rebuilds(self) -> None:
        """Rebuild queued thread docs; keep failures queued for the next open."""
        raw = self.get_meta("pending_thread_doc_rebuilds") or "[]"
        try:
            pending = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            pending = []
        if not isinstance(pending, list) or not pending:
            return
        remaining: list[str] = []
        for key in pending:
            if not isinstance(key, str) or "|" not in key:
                continue
            channel_id, thread_ts = key.split("|", 1)
            try:
                from slack_cache_mcp.search.docs import SearchDocsBuilder

                SearchDocsBuilder(self)._upsert_thread_doc(channel_id, thread_ts)  # noqa: SLF001
            except Exception:
                remaining.append(key)
        self.set_meta("pending_thread_doc_rebuilds", json.dumps(remaining), commit=False)

    def _rebuild_thread_search_doc(self, channel_id: str, thread_ts: str) -> None:
        """Recreate a thread retrieval doc after artifact purge invalidated it."""
        self._queue_thread_doc_rebuild(channel_id, thread_ts)
        self._drain_pending_thread_doc_rebuilds()

    def _delete_search_doc_ids(self, ids: list[int]) -> None:
        if not ids:
            return
        placeholders = ",".join("?" for _ in ids)
        with contextlib.suppress(Exception):
            self._conn.execute(f"DELETE FROM docs_vec WHERE doc_id IN ({placeholders})", ids)
        with contextlib.suppress(Exception):
            self._conn.execute(
                f"DELETE FROM doc_embeddings WHERE doc_id IN ({placeholders})",
                ids,
            )
        self._conn.execute(f"DELETE FROM search_docs WHERE doc_id IN ({placeholders})", ids)

    def _purge_already_marked_edit_artifact_search_docs(self) -> None:
        """One-shot: purge message/thread/window docs for already-marked artifacts.

        v8: after dropping phantom message docs and parent thread docs, rebuild
        each legitimate parent thread doc (daemon only drains dirty windows, not
        deleted thread docs). Windows stay dirty for daemon rebuild.
        """
        if self.get_meta("edit_artifact_search_docs_purged_v8") == "1":
            return
        # Table may be absent on very old schemas mid-migrate.
        has_docs = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='search_docs'"
        ).fetchone()
        if has_docs:
            rows = self._conn.execute(
                """
                SELECT channel_id, ts, thread_ts, rowid AS m_rowid
                FROM messages
                WHERE COALESCE(is_edit_artifact, 0)=1
                """
            ).fetchall()
            dirty_channels: set[str] = set()
            rebuild_threads: set[tuple[str, str]] = set()
            for row in rows:
                channel_id = str(row["channel_id"])
                ts = str(row["ts"])
                m_rowid = int(row["m_rowid"])
                # Parent thread anchor: COALESCE(thread_ts, ts).
                thread_anchor = str(row["thread_ts"]) if row["thread_ts"] else ts
                thread_anchors = [ts] if thread_anchor == ts else [ts, thread_anchor]
                thread_ph = ",".join("?" for _ in thread_anchors)
                docs = self._conn.execute(
                    f"""
                    SELECT doc_id FROM search_docs
                    WHERE channel_id=? AND (
                      (kind='message' AND (anchor_ts=? OR message_rowid=?))
                      OR (kind='thread' AND anchor_ts IN ({thread_ph}))
                      OR (
                        kind='window'
                        AND start_ts IS NOT NULL AND end_ts IS NOT NULL
                        AND CAST(start_ts AS REAL) <= CAST(? AS REAL)
                        AND CAST(end_ts AS REAL) >= CAST(? AS REAL)
                      )
                    )
                    """,
                    (channel_id, ts, m_rowid, *thread_anchors, ts, ts),
                ).fetchall()
                self._delete_search_doc_ids([int(d["doc_id"]) for d in docs])
                dirty_channels.add(channel_id)
                # Queue parent thread rebuild (not the phantom ts itself).
                if thread_anchor != ts:
                    rebuild_threads.add((channel_id, thread_anchor))
                elif thread_anchor == ts:
                    # Top-level phantom: only rebuild if a real root still exists.
                    real = self._conn.execute(
                        """
                        SELECT 1 FROM messages
                        WHERE channel_id=? AND ts=? AND COALESCE(is_edit_artifact,0)=0
                        """,
                        (channel_id, ts),
                    ).fetchone()
                    if real:
                        rebuild_threads.add((channel_id, ts))
            for channel_id, anchor in sorted(rebuild_threads):
                self._rebuild_thread_search_doc(channel_id, anchor)
            for channel_id in sorted(dirty_channels):
                with contextlib.suppress(Exception):
                    self.mark_windows_dirty(channel_id)
        self._conn.execute(
            """
            INSERT INTO meta(key, value)
            VALUES ('edit_artifact_search_docs_purged_v8', '1')
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """
        )

    def _coalesce_or_insert_thread_observation(
        self,
        *,
        channel_id: str,
        thread_ts: str,
        reply_count: int | None,
        latest_reply: str | None,
        reply_users_json: str | None,
        observed_at: str,
        source: str,
        max_merge_on_conflict: bool = False,
    ) -> str:
        """Coalesce adjacent identical observations in O(1) or split runs losslessly."""
        observed_at = _pad_bare_iso_z(observed_at)

        def _norm_sig(
            rc: int | None, lr: str | None, ru: str | None
        ) -> tuple[int | None, str | None, str | None]:
            nlr = lr if lr else None
            nru = None if ru in (None, "", "[]") else ru
            nrc = (
                None
                if rc == 0
                and _reply_count_is_unknown(
                    0,
                    thread_ts=thread_ts,
                    latest_reply=nlr,
                    reply_users_json=nru,
                )
                else rc
            )
            return (nrc, nlr, nru)

        def _row_sig(r: sqlite3.Row) -> tuple[int | None, str | None, str | None]:
            return _norm_sig(r["reply_count"], r["latest_reply"], r["reply_users_json"])

        def _record_sighting(run_oa: str, sighting_at: str, count: int = 1) -> None:
            self._conn.execute(
                """
                INSERT INTO thread_observation_sightings(
                  channel_id, thread_ts, source, run_observed_at, sighting_at, sighting_count
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(channel_id, thread_ts, source, run_observed_at, sighting_at)
                DO UPDATE SET sighting_count = sighting_count + excluded.sighting_count
                """,
                (channel_id, thread_ts, source, run_oa, sighting_at, count),
            )

        def _ensure_run_seeded(r: sqlite3.Row) -> None:
            run_oa = str(r["observed_at"])
            has_child = self._conn.execute(
                """
                SELECT 1 FROM thread_observation_sightings
                WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                LIMIT 1
                """,
                (channel_id, thread_ts, source, run_oa),
            ).fetchone()
            if has_child is not None:
                return
            fs = str(r["first_seen"] or run_oa)
            ls = str(r["last_seen"] or run_oa)
            sg = max(1, int(r["sightings"] or 1))
            if ls > fs and sg >= 2:
                _record_sighting(run_oa, fs, sg - 1)
                _record_sighting(run_oa, ls, 1)
            else:
                _record_sighting(run_oa, run_oa, sg)

        def _load_sightings(r: sqlite3.Row) -> list[tuple[str, int]]:
            run_oa = str(r["observed_at"])
            rows = self._conn.execute(
                """
                SELECT sighting_at, sighting_count
                FROM thread_observation_sightings
                WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                ORDER BY sighting_at ASC
                """,
                (channel_id, thread_ts, source, run_oa),
            ).fetchall()
            if rows:
                return [(str(s["sighting_at"]), max(1, int(s["sighting_count"] or 1))) for s in rows]
            fs = str(r["first_seen"] or run_oa)
            ls = str(r["last_seen"] or run_oa)
            sg = max(1, int(r["sightings"] or 1))
            if ls > fs and sg >= 2:
                return [(fs, sg - 1), (ls, 1)]
            return [(run_oa, sg)]

        def _merge_sigs(
            old_sig: tuple[int | None, str | None, str | None],
            new_sig: tuple[int | None, str | None, str | None],
        ) -> tuple[int | None, str | None, str | None]:
            o_rc, o_lr, o_ru = old_sig
            n_rc, n_lr, n_ru = new_sig
            if max_merge_on_conflict:
                if o_rc is None:
                    m_rc = n_rc
                elif n_rc is None:
                    m_rc = o_rc
                else:
                    m_rc = max(o_rc, n_rc)
                if not o_lr:
                    m_lr = n_lr
                elif not n_lr:
                    m_lr = o_lr
                else:
                    m_lr = n_lr if _ts_num(n_lr) > _ts_num(o_lr) else o_lr
                m_ru = n_ru or o_ru
                return _norm_sig(m_rc, m_lr, m_ru)
            # Non-max: prefer new concrete fields, but never invent a chimera
            # (rc, lr) pair by filling rc from one signature and lr from another
            # — including when one side omits lr entirely (None).
            m_rc = n_rc if n_rc is not None else o_rc
            m_lr = n_lr if n_lr is not None else o_lr
            m_ru = n_ru if n_ru is not None else o_ru
            cross_rc = (o_rc is not None and n_rc is None) or (n_rc is not None and o_rc is None)
            cross_lr = (o_lr is not None and n_lr is None) or (n_lr is not None and o_lr is None)
            conflicting_lr = (
                o_lr is not None and n_lr is not None and o_lr != n_lr
            )
            if cross_rc and (cross_lr or conflicting_lr):
                # Keep the side that carries reply_count; do not adopt the other lr.
                if o_rc is not None and n_rc is None:
                    return _norm_sig(o_rc, o_lr, n_ru if n_ru is not None else o_ru)
                return _norm_sig(n_rc, n_lr, n_ru if n_ru is not None else o_ru)
            return _norm_sig(m_rc, m_lr, m_ru)

        def _insert_run(
            run_sig: tuple[int | None, str | None, str | None],
            pairs: list[tuple[str, int]],
        ) -> str:
            ordered = sorted(pairs, key=lambda p: p[0])
            oa = ordered[0][0]
            last = ordered[-1][0]
            total_sg = sum(c for _, c in ordered)
            self._conn.execute(
                """
                INSERT INTO thread_observations(
                  channel_id, thread_ts, reply_count, latest_reply,
                  reply_users_json, observed_at, source,
                  first_seen, last_seen, sightings
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    channel_id,
                    thread_ts,
                    run_sig[0],
                    run_sig[1],
                    run_sig[2],
                    oa,
                    source,
                    oa,
                    last,
                    total_sg,
                ),
            )
            for sa, cnt in ordered:
                _record_sighting(oa, sa, cnt)
            return oa

        def _merge_adjacent_runs() -> dict[str, str]:
            runs = self._conn.execute(
                """
                SELECT reply_count, latest_reply, reply_users_json, observed_at,
                       COALESCE(NULLIF(first_seen, ''), observed_at) AS first_seen,
                       COALESCE(NULLIF(last_seen, ''), observed_at) AS last_seen,
                       COALESCE(sightings, 1) AS sightings
                FROM thread_observations
                WHERE channel_id=? AND thread_ts=? AND source=?
                ORDER BY COALESCE(NULLIF(first_seen, ''), observed_at) ASC, observed_at ASC
                """,
                (channel_id, thread_ts, source),
            ).fetchall()
            remap: dict[str, str] = {}
            keeper: dict[str, Any] | None = None

            def _flush(k: dict[str, Any] | None) -> None:
                if k is not None and k["dirty"]:
                    self._conn.execute(
                        """
                        UPDATE thread_observations
                        SET first_seen=?, last_seen=?, sightings=?
                        WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                        """,
                        (
                            k["first_seen"],
                            k["last_seen"],
                            k["sightings"],
                            channel_id,
                            thread_ts,
                            k["observed_at"],
                            source,
                        ),
                    )

            for r in runs:
                r_sig = _row_sig(r)
                r_oa = str(r["observed_at"])
                r_fs = str(r["first_seen"] or r_oa)
                r_ls = str(r["last_seen"] or r_oa)
                r_sg = max(1, int(r["sightings"] or 1))
                if keeper is None or r_sig != keeper["sig"]:
                    _flush(keeper)
                    keeper = {
                        "observed_at": r_oa,
                        "first_seen": r_fs,
                        "last_seen": r_ls,
                        "sightings": r_sg,
                        "sig": r_sig,
                        "dirty": False,
                    }
                    continue
                for sa, cnt in _load_sightings(r):
                    _record_sighting(keeper["observed_at"], sa, cnt)
                self._conn.execute(
                    """
                    DELETE FROM thread_observation_sightings
                    WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                    """,
                    (channel_id, thread_ts, source, r_oa),
                )
                self._conn.execute(
                    """
                    DELETE FROM thread_observations
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (channel_id, thread_ts, r_oa, source),
                )
                if r_fs < keeper["first_seen"]:
                    keeper["first_seen"] = r_fs
                if r_ls > keeper["last_seen"]:
                    keeper["last_seen"] = r_ls
                keeper["sightings"] += r_sg
                keeper["dirty"] = True
                remap[r_oa] = keeper["observed_at"]
            _flush(keeper)
            return remap

        def _remap_thread_provenance(remap: dict[str, str]) -> None:
            if not remap:
                return
            tr = self._conn.execute(
                """
                SELECT reply_count_reported_source FROM threads
                WHERE channel_id=? AND thread_ts=?
                """,
                (channel_id, thread_ts),
            ).fetchone()
            if not tr or not tr["reply_count_reported_source"]:
                return
            with contextlib.suppress(TypeError, json.JSONDecodeError):
                parsed = json.loads(str(tr["reply_count_reported_source"]))
                if isinstance(parsed, dict) and str(parsed.get("source") or "") == source:
                    old_oa = str(parsed.get("observed_at") or "")
                    if old_oa in remap:
                        new_src = json.dumps(
                            {"source": source, "observed_at": remap[old_oa]},
                            separators=(",", ":"),
                        )
                        self._conn.execute(
                            """
                            UPDATE threads SET reply_count_reported_source=?
                            WHERE channel_id=? AND thread_ts=?
                            """,
                            (new_src, channel_id, thread_ts),
                        )

        sig = _norm_sig(reply_count, latest_reply, reply_users_json)
        existing = self._conn.execute(
            """
            SELECT reply_count, latest_reply, reply_users_json, observed_at,
                   COALESCE(NULLIF(first_seen, ''), observed_at) AS first_seen,
                   COALESCE(NULLIF(last_seen, ''), observed_at) AS last_seen,
                   COALESCE(sightings, 1) AS sightings
            FROM thread_observations
            WHERE channel_id=? AND thread_ts=? AND source=?
            ORDER BY COALESCE(NULLIF(first_seen, ''), observed_at) ASC, observed_at ASC
            """,
            (channel_id, thread_ts, source),
        ).fetchall()

        def _is_edge_or_historical(src: str) -> bool:
            s = str(src or "")
            return s.startswith("edge.") or "historical" in s

        def _is_historical_replay(src: str) -> bool:
            # Live edge.redux captures may advance last_seen; only historical
            # replays clamp to the producing generation (issue #25 Copilot R3).
            return "historical" in str(src or "")

        covering = next(
            (
                r
                for r in existing
                if str(r["observed_at"]) == observed_at
                or str(r["first_seen"]) <= observed_at <= str(r["last_seen"])
            ),
            None,
        )
        if covering is not None:
            cov_sig = _row_sig(covering)
            cov_oa = str(covering["observed_at"])
            if cov_sig == sig:
                _ensure_run_seeded(covering)
                if _is_historical_replay(source):
                    # Historical re-sight: bump count only; clamp later µs replays.
                    self._conn.execute(
                        """
                        UPDATE thread_observations
                        SET first_seen=MIN(COALESCE(NULLIF(first_seen, ''), observed_at), ?),
                            sightings=COALESCE(sightings, 1) + 1
                        WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                        """,
                        (observed_at, channel_id, thread_ts, cov_oa, source),
                    )
                    cov_last = str(covering["last_seen"] or cov_oa)
                    seed_at = observed_at if observed_at <= cov_last else cov_last
                    _record_sighting(cov_oa, seed_at, 1)
                else:
                    self._conn.execute(
                        """
                        UPDATE thread_observations
                        SET first_seen=MIN(COALESCE(NULLIF(first_seen, ''), observed_at), ?),
                            last_seen=MAX(COALESCE(NULLIF(last_seen, ''), observed_at), ?),
                            sightings=COALESCE(sightings, 1) + 1
                        WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                        """,
                        (
                            observed_at,
                            observed_at,
                            channel_id,
                            thread_ts,
                            cov_oa,
                            source,
                        ),
                    )
                    _record_sighting(cov_oa, observed_at, 1)
                return cov_oa

            # Rare delayed change inside/at covering run: split using child sighting table.
            pairs = _load_sightings(covering)
            left_pairs = [(sa, cnt) for sa, cnt in pairs if sa < observed_at]
            same_count = sum(cnt for sa, cnt in pairs if sa == observed_at)
            right_pairs = [(sa, cnt) for sa, cnt in pairs if sa > observed_at]
            self._conn.execute(
                """
                DELETE FROM thread_observation_sightings
                WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                """,
                (channel_id, thread_ts, source, cov_oa),
            )
            self._conn.execute(
                """
                DELETE FROM thread_observations
                WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                """,
                (channel_id, thread_ts, cov_oa, source),
            )
            if left_pairs:
                _insert_run(cov_sig, left_pairs)
            mid_sig = _merge_sigs(cov_sig, sig) if same_count > 0 else sig
            mid_oa = _insert_run(mid_sig, [(observed_at, same_count + 1)])
            if right_pairs:
                _insert_run(cov_sig, right_pairs)
            remap = _merge_adjacent_runs()
            surviving_cov = self._conn.execute(
                """
                SELECT 1 FROM thread_observations
                WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                """,
                (channel_id, thread_ts, cov_oa, source),
            ).fetchone()
            final_mid = remap.get(mid_oa, mid_oa)
            if surviving_cov is None and cov_oa not in remap:
                remap[cov_oa] = final_mid
            _remap_thread_provenance(remap)
            return final_mid

        # Strictly between existing runs: coalesce only with an adjacent identical run in O(1).
        pred: sqlite3.Row | None = None
        succ: sqlite3.Row | None = None
        for r in existing:
            if str(r["last_seen"]) < observed_at:
                pred = r
            elif succ is None and str(r["first_seen"]) > observed_at:
                succ = r

        def _merge_into_existing_run(r: sqlite3.Row, *, extend_last: bool) -> str:
            """Merge a re-sight into an existing same-signature run (issue #25 P1-3)."""
            _ensure_run_seeded(r)
            keeper_oa = str(r["observed_at"])
            if extend_last and not _is_historical_replay(source):
                self._conn.execute(
                    """
                    UPDATE thread_observations
                    SET first_seen=MIN(COALESCE(NULLIF(first_seen, ''), observed_at), ?),
                        last_seen=MAX(COALESCE(NULLIF(last_seen, ''), observed_at), ?),
                        sightings=COALESCE(sightings, 1) + 1
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (observed_at, observed_at, channel_id, thread_ts, keeper_oa, source),
                )
                _record_sighting(keeper_oa, observed_at, 1)
            elif _is_historical_replay(source):
                # Historical: never move last_seen past the producing generation.
                self._conn.execute(
                    """
                    UPDATE thread_observations
                    SET first_seen=MIN(COALESCE(NULLIF(first_seen, ''), observed_at), ?),
                        sightings=COALESCE(sightings, 1) + 1
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (observed_at, channel_id, thread_ts, keeper_oa, source),
                )
                keeper_last = str(r["last_seen"] or keeper_oa)
                seed_at = observed_at if observed_at <= keeper_last else keeper_last
                _record_sighting(keeper_oa, seed_at, 1)
            else:
                # Live edge / ordinary succ merge: preserve earlier observed_at;
                # allow last_seen to advance on real later captures.
                self._conn.execute(
                    """
                    UPDATE thread_observations
                    SET first_seen=MIN(COALESCE(NULLIF(first_seen, ''), observed_at), ?),
                        last_seen=MAX(COALESCE(NULLIF(last_seen, ''), observed_at), ?),
                        sightings=COALESCE(sightings, 1) + 1
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (observed_at, observed_at, channel_id, thread_ts, keeper_oa, source),
                )
                _record_sighting(keeper_oa, observed_at, 1)
            return keeper_oa

        if pred is not None and _row_sig(pred) == sig:
            return _merge_into_existing_run(pred, extend_last=True)
        if succ is not None and _row_sig(succ) == sig:
            return _merge_into_existing_run(succ, extend_last=False)

        # Non-adjacent same-signature runs stay distinct: a later return to an
        # earlier (rc, lr) is a real transition (issue #19 P3-2 / #25 R6),
        # including within one historical harvest (A→B→A). Covering + adjacent
        # merge above already absorb true re-sights / tip-aligned re-harvests
        # without fabricating µs timestamps (issue #25 P1-3).
        return _insert_run(sig, [(observed_at, 1)])

    def _upsert_synthetic_thread_observation(
        self,
        channel_id: str,
        thread_ts: str,
        *,
        reply_count: int | None,
        latest_reply: str | None,
        reply_users_json: str | None,
        observed_at: str,
        source: str,
    ) -> str:
        """Upsert a provenance-backed thread_observations row and return JSON ref."""
        keeper_oa = self._coalesce_or_insert_thread_observation(
            channel_id=channel_id,
            thread_ts=thread_ts,
            reply_count=reply_count,
            latest_reply=latest_reply,
            reply_users_json=reply_users_json,
            observed_at=observed_at,
            source=source,
            max_merge_on_conflict=True,
        )
        return json.dumps(
            {"source": source, "observed_at": keeper_oa},
            separators=(",", ":"),
        )

    def _captured_floor_meta(
        self,
        channel_id: str,
        thread_ts: str,
        *,
        fallback_last_reply: str | None = None,
        fallback_obs_at: str | None = None,
    ) -> tuple[str | None, str | None]:
        """Return (floor_latest_ts, floor_observed_at) for captured replies."""
        latest_row = self._conn.execute(
            """
            SELECT ts, last_seen FROM messages
            WHERE channel_id=? AND thread_ts=? AND ts!=?
              AND COALESCE(is_edit_artifact, 0)=0
            ORDER BY ts_num DESC LIMIT 1
            """,
            (channel_id, thread_ts, thread_ts),
        ).fetchone()
        max_seen_row = self._conn.execute(
            """
            SELECT MAX(last_seen) AS max_seen FROM messages
            WHERE channel_id=? AND thread_ts=? AND ts!=?
              AND COALESCE(is_edit_artifact, 0)=0
              AND last_seen IS NOT NULL AND last_seen != ''
              AND last_seen NOT IN ('1970-01-01T00:00:00Z', '1970-01-01T00:00:00.000000Z')
            """,
            (channel_id, thread_ts, thread_ts),
        ).fetchone()
        floor_latest = str(latest_row["ts"]) if latest_row else None
        if fallback_last_reply and (
            not floor_latest or _ts_num(str(fallback_last_reply)) > _ts_num(floor_latest)
        ):
            floor_latest = str(fallback_last_reply)
        floor_obs_at: str | None = None
        if max_seen_row and max_seen_row["max_seen"]:
            floor_obs_at = str(max_seen_row["max_seen"])
        elif fallback_obs_at and not _is_epoch_seen_at(fallback_obs_at):
            floor_obs_at = str(fallback_obs_at)
        elif (
            latest_row
            and latest_row["last_seen"]
            and not _is_epoch_seen_at(str(latest_row["last_seen"]))
        ):
            floor_obs_at = str(latest_row["last_seen"])
        return floor_latest, floor_obs_at

    def _refresh_thread_coverage(self, channel_id: str, thread_ts: str) -> None:
        """Recompute replies_captured + coverage_state after projection.

        Also raises ``reply_count_reported`` to the captured floor when replies
        land before / without a matching observation, so the first captured
        reply is reflected immediately (ingest and deferred sync projection).
        """
        row = self._conn.execute(
            """
            SELECT reply_count_reported, last_reply_ts, reply_users_json,
                   count_source, reply_count_observed_at, reply_count_last_seen
            FROM threads
            WHERE channel_id=? AND thread_ts=?
            """,
            (channel_id, thread_ts),
        ).fetchone()
        if not row:
            return
        captured = int(
            self._conn.execute(
                """
                SELECT COUNT(*) AS c FROM messages
                WHERE channel_id=? AND thread_ts=? AND ts!=?
                  AND COALESCE(is_edit_artifact, 0)=0
                """,
                (channel_id, thread_ts, thread_ts),
            ).fetchone()["c"]
        )
        reported = row["reply_count_reported"]
        reported_i = int(reported) if reported is not None else 0
        count_source = row["count_source"]
        last_reply_ts = row["last_reply_ts"]
        if captured > reported_i:
            reported_i = captured
            count_source = "captured_floor"
            floor_latest, floor_obs_at = self._captured_floor_meta(
                channel_id,
                thread_ts,
                fallback_last_reply=last_reply_ts,
                fallback_obs_at=(
                    row["reply_count_last_seen"] or row["reply_count_observed_at"]
                ),
            )
            if floor_latest and (
                not last_reply_ts or _ts_num(floor_latest) > _ts_num(str(last_reply_ts))
            ):
                last_reply_ts = floor_latest
            reported_source_json: str | None = None
            obs_at_to_store = row["reply_count_observed_at"]
            if floor_obs_at and not _is_epoch_seen_at(floor_obs_at):
                reported_source_json = self._upsert_synthetic_thread_observation(
                    channel_id,
                    thread_ts,
                    reply_count=reported_i,
                    latest_reply=floor_latest,
                    reply_users_json=row["reply_users_json"],
                    observed_at=floor_obs_at,
                    source="captured_floor",
                )
                if not obs_at_to_store:
                    obs_at_to_store = floor_obs_at
            self._conn.execute(
                """
                UPDATE threads
                SET reply_count_reported=?,
                    count_source=?,
                    reply_count_reported_source=?,
                    reply_count_observed_at=?,
                    last_reply_ts=?
                WHERE channel_id=? AND thread_ts=?
                """,
                (
                    reported_i,
                    count_source,
                    reported_source_json,
                    obs_at_to_store,
                    last_reply_ts,
                    channel_id,
                    thread_ts,
                ),
            )
        coverage = _compute_coverage_state(
            reported_i,
            captured,
            last_reply_ts=last_reply_ts,
            reply_users=_parse_reply_users_json(row["reply_users_json"]),
        )
        self._conn.execute(
            """
            UPDATE threads
            SET replies_captured=?, coverage_state=?
            WHERE channel_id=? AND thread_ts=?
            """,
            (captured, coverage, channel_id, thread_ts),
        )

    def _backfill_thread_coverage(self) -> None:
        """One-shot: recompute coverage_state for every thread after schema v6."""
        done = self.get_meta("thread_coverage_backfill_v6")
        if done == "1":
            return
        rows = self._conn.execute("SELECT channel_id, thread_ts FROM threads").fetchall()
        for row in rows:
            self._refresh_thread_coverage(row["channel_id"], row["thread_ts"])
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('thread_coverage_backfill_v6', '1')
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """
        )

    def _backfill_reply_count_reresolve_v7(self) -> None:
        """One-shot: re-resolve reply_count_reported from observations (schema v7)."""
        if self.get_meta("reply_count_reresolve_v7") == "1":
            return
        rows = self._conn.execute("SELECT channel_id, thread_ts FROM threads").fetchall()
        for row in rows:
            self._reresolve_thread_reply_meta(row["channel_id"], row["thread_ts"])
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('reply_count_reresolve_v7', '1')
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """
        )

    def _backfill_thread_coverage_v7(self) -> None:
        """One-shot: recompute coverage including no_replies (schema v7)."""
        if self.get_meta("thread_coverage_backfill_v7") == "1":
            return
        rows = self._conn.execute("SELECT channel_id, thread_ts FROM threads").fetchall()
        for row in rows:
            self._refresh_thread_coverage(row["channel_id"], row["thread_ts"])
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('thread_coverage_backfill_v7', '1')
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """
        )

    def _backfill_message_version_rehash_dedupe_v7(self) -> None:
        """Rehash message_versions with tightened content_sha256; merge collisions.

        Issue #15 P1-6: older hashes included username / whisper_* / attachment
        fallback noise. Recompute from raw_json; when multiple rows canonicalize
        to the same sha for one (channel_id, ts), keep one (prefer higher
        source_rank, then later last_seen), retarget sightings, delete losers,
        and reproject version_count.
        """
        if self.get_meta("message_version_rehash_dedupe_v7") == "1":
            return
        from slack_cache_mcp.ingest.hashing import content_sha256 as _content_sha256

        keys = self._conn.execute(
            "SELECT DISTINCT channel_id, ts FROM message_versions ORDER BY channel_id, ts"
        ).fetchall()
        merged = 0
        rehashed = 0
        batch = 0
        for key in keys:
            channel_id = key["channel_id"]
            ts = key["ts"]
            rows = self._conn.execute(
                """
                SELECT channel_id, ts, content_sha256, source_rank, first_seen, last_seen,
                       edited_ts, is_deletion, is_partial, is_edit_artifact, user_id,
                       thread_ts, subtype, text, search_text, raw_json, reply_count,
                       latest_reply
                FROM message_versions WHERE channel_id=? AND ts=?
                """,
                (channel_id, ts),
            ).fetchall()
            if not rows:
                continue
            by_new: dict[str, list[sqlite3.Row]] = {}
            for r in rows:
                try:
                    raw = json.loads(r["raw_json"])
                except (TypeError, json.JSONDecodeError):
                    raw = {}
                if not isinstance(raw, dict):
                    raw = {}
                new_sha = _content_sha256(raw)
                by_new.setdefault(new_sha, []).append(r)
            for new_sha, group in by_new.items():
                # Prefer a row that already stores new_sha; else best provenance.
                keeper = max(
                    group,
                    key=lambda r: (
                        1 if r["content_sha256"] == new_sha else 0,
                        int(r["source_rank"] or 0),
                        str(r["last_seen"] or ""),
                        str(r["first_seen"] or ""),
                    ),
                )
                losers = [r for r in group if r["content_sha256"] != keeper["content_sha256"]]
                for loser in losers:
                    self.record_content_sha_alias(
                        channel_id,
                        ts,
                        str(loser["content_sha256"]),
                        str(keeper["content_sha256"]),
                    )
                    self._retarget_message_sightings(
                        channel_id,
                        ts,
                        old_sha=loser["content_sha256"],
                        new_sha=keeper["content_sha256"],
                    )
                    # Fold provenance windows onto keeper.
                    self._conn.execute(
                        """
                        UPDATE message_versions SET
                          first_seen=MIN(first_seen, ?),
                          last_seen=MAX(last_seen, ?),
                          source_rank=MAX(source_rank, ?),
                          is_partial=MIN(is_partial, ?),
                          is_deletion=MAX(is_deletion, ?),
                          is_edit_artifact=MAX(is_edit_artifact, ?),
                          reply_count=COALESCE(reply_count, ?),
                          latest_reply=COALESCE(latest_reply, ?)
                        WHERE channel_id=? AND ts=? AND content_sha256=?
                        """,
                        (
                            loser["first_seen"],
                            loser["last_seen"],
                            int(loser["source_rank"] or 0),
                            int(loser["is_partial"] or 0),
                            int(loser["is_deletion"] or 0),
                            int(loser["is_edit_artifact"] or 0),
                            loser["reply_count"],
                            loser["latest_reply"],
                            channel_id,
                            ts,
                            keeper["content_sha256"],
                        ),
                    )
                    self._conn.execute(
                        """
                        DELETE FROM message_versions
                        WHERE channel_id=? AND ts=? AND content_sha256=?
                        """,
                        (channel_id, ts, loser["content_sha256"]),
                    )
                    merged += 1
                # Refresh keeper row after merges (sha may still be old).
                keeper_sha = keeper["content_sha256"]
                if losers:
                    refreshed = self._conn.execute(
                        """
                        SELECT content_sha256, source_rank, first_seen, last_seen
                        FROM message_versions
                        WHERE channel_id=? AND ts=? AND content_sha256=?
                        """,
                        (channel_id, ts, keeper_sha),
                    ).fetchone()
                    if refreshed:
                        keeper_sha = refreshed["content_sha256"]
                if keeper_sha != new_sha:
                    # Rename keeper sha → new_sha (no collision left in this group).
                    self.record_content_sha_alias(
                        channel_id, ts, str(keeper_sha), str(new_sha)
                    )
                    # Retarget any prior loser→keeper aliases onto the final sha.
                    self._conn.execute(
                        """
                        UPDATE content_sha_aliases SET new_sha=?
                        WHERE channel_id=? AND ts=? AND new_sha=?
                        """,
                        (new_sha, channel_id, ts, keeper_sha),
                    )
                    self._retarget_message_sightings(
                        channel_id, ts, old_sha=keeper_sha, new_sha=new_sha
                    )
                    self._conn.execute(
                        """
                        UPDATE message_versions SET content_sha256=?
                        WHERE channel_id=? AND ts=? AND content_sha256=?
                        """,
                        (new_sha, channel_id, ts, keeper_sha),
                    )
                    self._conn.execute(
                        """
                        UPDATE messages SET current_sha256=?
                        WHERE channel_id=? AND ts=? AND current_sha256=?
                        """,
                        (new_sha, channel_id, ts, keeper_sha),
                    )
                    rehashed += 1
            # Always reproject so empty→unknown_attachment and file upserts apply
            # even when the content hash was already canonical.
            self.reproject_message(channel_id, ts, commit=False)
            batch += 1
            if batch % 200 == 0:
                self._conn.commit()
        self._rewrite_change_log_content_hashes()
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('message_version_rehash_dedupe_v7', '1')
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """
        )
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('message_version_rehash_dedupe_v7_merged', ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (str(merged),),
        )
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('message_version_rehash_dedupe_v7_rehashed', ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (str(rehashed),),
        )
        self._conn.commit()

    def _merge_version_rows(
        self,
        channel_id: str,
        ts: str,
        *,
        keeper_sha: str,
        loser: sqlite3.Row,
    ) -> None:
        """Fold loser version row + sightings into keeper_sha and delete loser."""
        loser_sha = str(loser["content_sha256"])
        if loser_sha == keeper_sha:
            return
        self.record_content_sha_alias(channel_id, ts, loser_sha, keeper_sha)
        self._conn.execute(
            """
            UPDATE content_sha_aliases SET new_sha=?
            WHERE channel_id=? AND ts=? AND new_sha=?
            """,
            (keeper_sha, channel_id, ts, loser_sha),
        )
        self._retarget_message_sightings(
            channel_id, ts, old_sha=loser_sha, new_sha=keeper_sha
        )
        self._conn.execute(
            """
            UPDATE message_versions SET
              first_seen=MIN(first_seen, ?),
              last_seen=MAX(last_seen, ?),
              source_rank=MAX(source_rank, ?),
              is_partial=MIN(is_partial, ?),
              is_deletion=MAX(is_deletion, ?),
              is_edit_artifact=MAX(is_edit_artifact, ?),
              reply_count=COALESCE(reply_count, ?),
              latest_reply=COALESCE(latest_reply, ?)
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (
                loser["first_seen"],
                loser["last_seen"],
                int(loser["source_rank"] or 0),
                int(loser["is_partial"] or 0),
                int(loser["is_deletion"] or 0),
                int(loser["is_edit_artifact"] or 0),
                loser["reply_count"],
                loser["latest_reply"],
                channel_id,
                ts,
                keeper_sha,
            ),
        )
        self._conn.execute(
            """
            DELETE FROM message_versions
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (channel_id, ts, loser_sha),
        )

    def _backfill_message_version_rehash_dedupe_v8(self) -> None:
        """Rehash message_versions with v8 canonical hashing + file enrichment dedupe.

        Runs independently of v7 flag so rows inserted between pre-deploy and
        restart (issue #17 P1-2) and unfiled↔filed pairs with identical
        non-file content are also collapsed cleanly.
        """
        if self.get_meta("message_version_rehash_dedupe_v8") == "1":
            return
        from slack_cache_mcp.ingest.hashing import (
            content_sha256 as _content_sha256,
        )
        from slack_cache_mcp.ingest.hashing import (
            content_sha256_without_files as _base_sha256,
        )
        from slack_cache_mcp.ingest.hashing import (
            message_file_ids as _msg_file_ids,
        )

        keys = self._conn.execute(
            "SELECT DISTINCT channel_id, ts FROM message_versions ORDER BY channel_id, ts"
        ).fetchall()
        merged = 0
        rehashed = 0
        file_enriched = 0
        batch = 0
        for key in keys:
            channel_id = key["channel_id"]
            ts = key["ts"]
            rows = self._conn.execute(
                """
                SELECT channel_id, ts, content_sha256, source_rank, first_seen, last_seen,
                       edited_ts, is_deletion, is_partial, is_edit_artifact, user_id,
                       thread_ts, subtype, text, search_text, raw_json, reply_count,
                       latest_reply
                FROM message_versions WHERE channel_id=? AND ts=?
                """,
                (channel_id, ts),
            ).fetchall()
            if not rows:
                continue

            by_new: dict[str, list[sqlite3.Row]] = {}
            parsed_raw: dict[str, dict[str, Any]] = {}
            for r in rows:
                try:
                    raw = json.loads(r["raw_json"])
                except (TypeError, json.JSONDecodeError):
                    raw = {}
                if not isinstance(raw, dict):
                    raw = {}
                sha = str(r["content_sha256"])
                parsed_raw[sha] = raw
                new_sha = _content_sha256(raw)
                by_new.setdefault(new_sha, []).append(r)

            surviving: list[tuple[str, dict[str, Any]]] = []
            for new_sha, group in by_new.items():
                keeper = max(
                    group,
                    key=lambda r: (
                        1 if r["content_sha256"] == new_sha else 0,
                        int(r["source_rank"] or 0),
                        0 if int(r["is_partial"] or 0) else 1,
                        str(r["last_seen"] or ""),
                        str(r["first_seen"] or ""),
                    ),
                )
                keeper_sha = str(keeper["content_sha256"])
                keeper_raw = parsed_raw.get(keeper_sha, {})
                for loser in group:
                    if str(loser["content_sha256"]) == keeper_sha:
                        continue
                    self._merge_version_rows(
                        channel_id, ts, keeper_sha=keeper_sha, loser=loser
                    )
                    merged += 1
                if keeper_sha != new_sha:
                    self.record_content_sha_alias(
                        channel_id, ts, keeper_sha, new_sha
                    )
                    self._conn.execute(
                        """
                        UPDATE content_sha_aliases SET new_sha=?
                        WHERE channel_id=? AND ts=? AND new_sha=?
                        """,
                        (new_sha, channel_id, ts, keeper_sha),
                    )
                    self._retarget_message_sightings(
                        channel_id, ts, old_sha=keeper_sha, new_sha=new_sha
                    )
                    self._conn.execute(
                        """
                        UPDATE message_versions SET content_sha256=?
                        WHERE channel_id=? AND ts=? AND content_sha256=?
                        """,
                        (new_sha, channel_id, ts, keeper_sha),
                    )
                    self._conn.execute(
                        """
                        UPDATE messages SET current_sha256=?
                        WHERE channel_id=? AND ts=? AND current_sha256=?
                        """,
                        (new_sha, channel_id, ts, keeper_sha),
                    )
                    keeper_sha = new_sha
                    rehashed += 1
                surviving.append((keeper_sha, keeper_raw))

            # Collapse unfiled <-> filed pairs with identical non-file canonical content.
            if len(surviving) > 1:
                current_rows = {
                    str(r["content_sha256"]): r
                    for r in self._conn.execute(
                        """
                        SELECT channel_id, ts, content_sha256, source_rank, first_seen,
                               last_seen, edited_ts, is_deletion, is_partial,
                               is_edit_artifact, user_id, thread_ts, subtype, text,
                               search_text, raw_json, reply_count, latest_reply
                        FROM message_versions WHERE channel_id=? AND ts=?
                        """,
                        (channel_id, ts),
                    ).fetchall()
                }
                by_base: dict[str, list[tuple[str, list[str]]]] = {}
                for sha, raw in surviving:
                    if sha not in current_rows:
                        continue
                    by_base.setdefault(_base_sha256(raw), []).append(
                        (sha, _msg_file_ids(raw))
                    )
                for items in by_base.values():
                    unfiled = [sha for sha, fids in items if not fids]
                    filed = [sha for sha, fids in items if fids]
                    if not unfiled or not filed:
                        continue
                    target_sha = max(
                        filed,
                        key=lambda sha: (
                            int(current_rows[sha]["source_rank"] or 0),
                            0 if int(current_rows[sha]["is_partial"] or 0) else 1,
                            str(current_rows[sha]["last_seen"] or ""),
                        ),
                    )
                    for u_sha in unfiled:
                        u_row = current_rows.get(u_sha)
                        if u_row is None:
                            continue
                        self._merge_version_rows(
                            channel_id, ts, keeper_sha=target_sha, loser=u_row
                        )
                        file_enriched += 1

            self.reproject_message(channel_id, ts, commit=False)
            batch += 1
            if batch % 200 == 0:
                self._conn.commit()
        self._rewrite_change_log_content_hashes()
        for k, v in (
            ("message_version_rehash_dedupe_v8", "1"),
            ("message_version_rehash_dedupe_v8_merged", str(merged)),
            ("message_version_rehash_dedupe_v8_rehashed", str(rehashed)),
            ("message_version_rehash_dedupe_v8_file_enriched", str(file_enriched)),
        ):
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (k, v),
            )
        self._conn.commit()

    def _backfill_thread_provenance_v8(self) -> None:
        """One-shot v8: align threads provenance with thread_observations (issue #17 P2-3)."""
        if self.get_meta("thread_provenance_v8") == "1":
            return
        rows = self._conn.execute(
            """
            SELECT channel_id, thread_ts, reply_count_reported, replies_captured,
                   last_reply_ts, reply_users_json, reply_count_observed_at,
                   reply_count_last_seen, reply_count_reported_source, count_source
            FROM threads
            """
        ).fetchall()
        fixed = 0
        for row in rows:
            channel_id = str(row["channel_id"])
            thread_ts = str(row["thread_ts"])
            reported = int(row["reply_count_reported"] or 0)
            last_reply_ts = str(row["last_reply_ts"] or "")
            captured = int(
                self._conn.execute(
                    """
                    SELECT COUNT(*) AS c FROM messages
                    WHERE channel_id=? AND thread_ts=? AND ts!=?
                      AND COALESCE(is_edit_artifact, 0)=0
                    """,
                    (channel_id, thread_ts, thread_ts),
                ).fetchone()["c"]
            )
            obs_rows = self._conn.execute(
                """
                SELECT reply_count, latest_reply, reply_users_json, observed_at, source
                FROM thread_observations
                WHERE channel_id=? AND thread_ts=?
                """,
                (channel_id, thread_ts),
            ).fetchall()

            changed = False
            if captured > reported:
                reported = captured
                floor_latest, floor_obs_at = self._captured_floor_meta(
                    channel_id,
                    thread_ts,
                    fallback_last_reply=last_reply_ts or None,
                    fallback_obs_at=(
                        row["reply_count_last_seen"]
                        or row["reply_count_observed_at"]
                    ),
                )
                obs_at = floor_obs_at or _utc_now()
                new_rep_src = self._upsert_synthetic_thread_observation(
                    channel_id,
                    thread_ts,
                    reply_count=reported,
                    latest_reply=floor_latest or (last_reply_ts or None),
                    reply_users_json=row["reply_users_json"],
                    observed_at=obs_at,
                    source="captured_floor",
                )
                self._conn.execute(
                    """
                    UPDATE threads
                    SET reply_count_reported=?,
                        count_source='captured_floor',
                        reply_count_reported_source=?,
                        reply_count_observed_at=COALESCE(
                            NULLIF(reply_count_observed_at, ''), ?
                        )
                    WHERE channel_id=? AND thread_ts=?
                    """,
                    (reported, new_rep_src, obs_at, channel_id, thread_ts),
                )
                changed = True

            # 1) Ensure reply_count_reported > 0 points to a matching observation row.
            if reported > 0:
                parsed_src: dict[str, Any] | None = None
                if row["reply_count_reported_source"]:
                    with contextlib.suppress(TypeError, json.JSONDecodeError):
                        cand = json.loads(str(row["reply_count_reported_source"]))
                        if isinstance(cand, dict):
                            parsed_src = cand
                src_matches = False
                if parsed_src:
                    for o in obs_rows:
                        if (
                            o["source"] == parsed_src.get("source")
                            and o["observed_at"] == parsed_src.get("observed_at")
                            and o["reply_count"] is not None
                            and int(o["reply_count"]) == reported
                        ):
                            expected_cs = (
                                str(o["source"])
                                if str(o["source"]) in _EXPLICIT_COUNT_SOURCES
                                else "observation"
                            )
                            if row["count_source"] == expected_cs:
                                src_matches = True
                            break

                if not src_matches:
                    matching_obs = [
                        o
                        for o in obs_rows
                        if o["reply_count"] is not None and int(o["reply_count"]) == reported
                    ]
                    if matching_obs:
                        best = max(
                            matching_obs,
                            key=lambda o: (
                                0 if str(o["source"]) == "captured_floor" else 1,
                                _ts_num(str(o["latest_reply"] or "")),
                                str(o["observed_at"] or ""),
                            ),
                        )
                        b_src = str(best["source"])
                        new_cs = (
                            b_src if b_src in _EXPLICIT_COUNT_SOURCES else "observation"
                        )
                        new_rep_src = json.dumps(
                            {"source": b_src, "observed_at": best["observed_at"]},
                            separators=(",", ":"),
                        )
                        self._conn.execute(
                            """
                            UPDATE threads
                            SET count_source=?,
                                reply_count_reported_source=?,
                                reply_count_observed_at=COALESCE(
                                    NULLIF(reply_count_observed_at, ''), ?
                                )
                            WHERE channel_id=? AND thread_ts=?
                            """,
                            (
                                new_cs,
                                new_rep_src,
                                best["observed_at"],
                                channel_id,
                                thread_ts,
                            ),
                        )
                        changed = True
                    elif captured >= reported:
                        floor_latest, floor_obs_at = self._captured_floor_meta(
                            channel_id,
                            thread_ts,
                            fallback_last_reply=last_reply_ts or None,
                            fallback_obs_at=(
                                row["reply_count_last_seen"]
                                or row["reply_count_observed_at"]
                            ),
                        )
                        obs_at = floor_obs_at or _utc_now()
                        new_rep_src = self._upsert_synthetic_thread_observation(
                            channel_id,
                            thread_ts,
                            reply_count=reported,
                            latest_reply=floor_latest or (last_reply_ts or None),
                            reply_users_json=row["reply_users_json"],
                            observed_at=obs_at,
                            source="captured_floor",
                        )
                        self._conn.execute(
                            """
                            UPDATE threads
                            SET count_source='captured_floor',
                                reply_count_reported_source=?,
                                reply_count_observed_at=COALESCE(
                                    NULLIF(reply_count_observed_at, ''), ?
                                )
                            WHERE channel_id=? AND thread_ts=?
                            """,
                            (new_rep_src, obs_at, channel_id, thread_ts),
                        )
                        changed = True
                    else:
                        prev_cs = str(row["count_source"] or "")
                        src = (
                            prev_cs
                            if prev_cs in (_EXPLICIT_COUNT_SOURCES - {"captured_floor"})
                            else "recovered_backup"
                        )
                        max_obs = max(
                            (
                                str(o["observed_at"])
                                for o in obs_rows
                                if o["observed_at"]
                                and not _is_epoch_seen_at(str(o["observed_at"]))
                            ),
                            default="",
                        )
                        obs_at = (
                            str(row["reply_count_observed_at"] or "")
                            or str(row["reply_count_last_seen"] or "")
                            or max_obs
                            or _utc_now()
                        )
                        if _is_epoch_seen_at(obs_at):
                            obs_at = max_obs or _utc_now()
                        new_rep_src = self._upsert_synthetic_thread_observation(
                            channel_id,
                            thread_ts,
                            reply_count=reported,
                            latest_reply=last_reply_ts or None,
                            reply_users_json=row["reply_users_json"],
                            observed_at=obs_at,
                            source=src,
                        )
                        self._conn.execute(
                            """
                            UPDATE threads
                            SET count_source=?,
                                reply_count_reported_source=?,
                                reply_count_observed_at=COALESCE(
                                    NULLIF(reply_count_observed_at, ''), ?
                                )
                            WHERE channel_id=? AND thread_ts=?
                            """,
                            (src, new_rep_src, obs_at, channel_id, thread_ts),
                        )
                        changed = True

            # 2) Ensure non-empty last_reply_ts appears on a thread_observations row.
            if last_reply_ts:
                has_lr = any(
                    o["latest_reply"]
                    and _ts_num(str(o["latest_reply"])) >= _ts_num(last_reply_ts)
                    for o in obs_rows
                )
                if not has_lr:
                    cap_row = self._conn.execute(
                        """
                        SELECT last_seen FROM messages
                        WHERE channel_id=? AND thread_ts=? AND ts=?
                          AND COALESCE(is_edit_artifact, 0)=0
                        """,
                        (channel_id, thread_ts, last_reply_ts),
                    ).fetchone()
                    if (
                        cap_row
                        and cap_row["last_seen"]
                        and not _is_epoch_seen_at(str(cap_row["last_seen"]))
                    ):
                        lr_src = "captured_floor"
                        lr_obs_at = str(cap_row["last_seen"])
                    else:
                        lr_src = "recovered_backup"
                        max_obs = max(
                            (
                                str(o["observed_at"])
                                for o in obs_rows
                                if o["observed_at"]
                                and not _is_epoch_seen_at(str(o["observed_at"]))
                            ),
                            default="",
                        )
                        lr_obs_at = (
                            str(row["reply_count_observed_at"] or "")
                            or str(row["reply_count_last_seen"] or "")
                            or max_obs
                            or _utc_now()
                        )
                        if _is_epoch_seen_at(lr_obs_at):
                            lr_obs_at = max_obs or _utc_now()
                    self._upsert_synthetic_thread_observation(
                        channel_id,
                        thread_ts,
                        reply_count=reported if reported > 0 else None,
                        latest_reply=last_reply_ts,
                        reply_users_json=row["reply_users_json"],
                        observed_at=lr_obs_at,
                        source=lr_src,
                    )
                    changed = True

            if changed:
                fixed += 1
        for k, v in (
            ("thread_provenance_v8", "1"),
            ("thread_provenance_v8_fixed", str(fixed)),
        ):
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (k, v),
            )
        self._conn.commit()

    def _retarget_message_sightings(
        self, channel_id: str, ts: str, *, old_sha: str, new_sha: str
    ) -> None:
        """Move sightings from old_sha → new_sha, merging UNIQUE conflicts."""
        if old_sha == new_sha:
            return
        sights = self._conn.execute(
            """
            SELECT device_id, source, first_seen, last_seen, sightings,
                   first_snapshot_id, last_snapshot_id, last_state_sha256
            FROM message_sightings
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (channel_id, ts, old_sha),
        ).fetchall()
        for s in sights:
            existing = self._conn.execute(
                """
                SELECT first_seen, last_seen, sightings, first_snapshot_id,
                       last_snapshot_id, last_state_sha256
                FROM message_sightings
                WHERE channel_id=? AND ts=? AND content_sha256=? AND device_id=? AND source=?
                """,
                (channel_id, ts, new_sha, s["device_id"], s["source"]),
            ).fetchone()
            if existing:
                first_seen = min(str(existing["first_seen"]), str(s["first_seen"]))
                last_seen = max(str(existing["last_seen"]), str(s["last_seen"]))
                count = int(existing["sightings"] or 0) + int(s["sightings"] or 0)
                first_snap = existing["first_snapshot_id"] or s["first_snapshot_id"]
                last_snap = s["last_snapshot_id"] or existing["last_snapshot_id"]
                last_state = s["last_state_sha256"] or existing["last_state_sha256"]
                self._conn.execute(
                    """
                    UPDATE message_sightings SET
                      first_seen=?, last_seen=?, sightings=?,
                      first_snapshot_id=?, last_snapshot_id=?, last_state_sha256=?
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                      AND device_id=? AND source=?
                    """,
                    (
                        first_seen,
                        last_seen,
                        count,
                        first_snap,
                        last_snap,
                        last_state,
                        channel_id,
                        ts,
                        new_sha,
                        s["device_id"],
                        s["source"],
                    ),
                )
                self._conn.execute(
                    """
                    DELETE FROM message_sightings
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                      AND device_id=? AND source=?
                    """,
                    (channel_id, ts, old_sha, s["device_id"], s["source"]),
                )
            else:
                self._conn.execute(
                    """
                    UPDATE message_sightings SET content_sha256=?
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                      AND device_id=? AND source=?
                    """,
                    (new_sha, channel_id, ts, old_sha, s["device_id"], s["source"]),
                )

    def resolve_content_sha256(
        self,
        channel_id: str,
        ts: str,
        incoming_sha: str,
        *,
        remap: dict[tuple[str, str, str], str] | None = None,
    ) -> str:
        """Map a possibly-legacy content hash onto the canonical local version.

        Used by sync import/export so pre-v7 hashes converge with the v7
        content_sha256 algorithm instead of recreating duplicate versions.
        """
        cur = incoming_sha
        if remap:
            mapped = remap.get((channel_id, ts, cur))
            if mapped:
                cur = mapped
        # Durable old→canonical map (survives across incremental sighting-only bundles).
        # Lookup-only: never write here (callers may be mid-transaction / pre-BEGIN).
        self._ensure_content_sha_aliases_table()
        seen: set[str] = {cur}
        for _ in range(16):
            alias = self._conn.execute(
                """
                SELECT new_sha FROM content_sha_aliases
                WHERE channel_id=? AND ts=? AND old_sha=?
                """,
                (channel_id, ts, cur),
            ).fetchone()
            if not alias or not alias["new_sha"]:
                break
            nxt = str(alias["new_sha"])
            if nxt in seen:
                break
            seen.add(nxt)
            cur = nxt
        exists = self._conn.execute(
            """
            SELECT 1 FROM message_versions
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (channel_id, ts, cur),
        ).fetchone()
        if exists or cur != incoming_sha:
            return cur
        rows = self._conn.execute(
            """
            SELECT content_sha256, raw_json FROM message_versions
            WHERE channel_id=? AND ts=?
            """,
            (channel_id, ts),
        ).fetchall()
        if not rows:
            return cur
        from slack_cache_mcp.ingest.hashing import content_sha256 as _content_sha256

        # Prefer a version whose raw already canonicalizes to cur
        # (incoming was computed with the new algorithm against matching raw).
        for r in rows:
            try:
                raw = json.loads(r["raw_json"] or "{}")
            except (TypeError, json.JSONDecodeError):
                raw = {}
            if isinstance(raw, dict) and _content_sha256(raw) == cur:
                return str(r["content_sha256"])
        if len(rows) == 1:
            return str(rows[0]["content_sha256"])
        return cur

    def _rewrite_change_log_content_hashes(self) -> None:
        """Rewrite queued message_version/sighting change_log rows to canonical hashes."""
        import hashlib

        from slack_cache_mcp.ingest.hashing import content_sha256 as _content_sha256
        from slack_cache_mcp.sync.outbox import payload_sha256 as _payload_sha256

        rows = self._conn.execute(
            """
            SELECT seq, device_id, entity, entity_key, op, payload_json, payload_sha256, hlc
            FROM change_log
            WHERE entity IN ('message_version', 'sighting')
            ORDER BY seq ASC
            """
        ).fetchall()
        remap: dict[tuple[str, str, str], str] = {}
        for r in rows:
            try:
                payload = json.loads(r["payload_json"] or "{}")
            except (TypeError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict):
                continue
            entity = str(r["entity"])
            channel_id = str(payload.get("channel_id") or "")
            ts = str(payload.get("ts") or "")
            old_sha = str(payload.get("content_sha256") or "")
            if not channel_id or not ts or not old_sha:
                continue
            new_sha = old_sha
            if entity == "message_version":
                raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
                if not isinstance(raw, dict):
                    raw = {}
                new_sha = _content_sha256(raw)
                if old_sha != new_sha:
                    remap[(channel_id, ts, old_sha)] = new_sha
            else:
                new_sha = self.resolve_content_sha256(
                    channel_id, ts, old_sha, remap=remap
                )
            if new_sha == old_sha:
                continue
            new_payload = dict(payload)
            new_payload["content_sha256"] = new_sha
            if entity == "message_version":
                new_key = f"{channel_id}|{ts}|{new_sha}"
            else:
                device = str(payload.get("device_id") or r["device_id"])
                source = str(payload.get("source") or "sync")
                new_key = f"{channel_id}|{ts}|{new_sha}|{device}|{source}"
            new_payload_sha = _payload_sha256(new_payload)
            # A→B→A returns collide on canonical identity after rehash — salt
            # with HLC like v11 rather than dropping the later transition (R22 #3).
            clash = self._conn.execute(
                """
                SELECT 1 FROM change_log
                WHERE device_id=? AND entity=? AND entity_key=? AND payload_sha256=?
                  AND seq!=?
                """,
                (r["device_id"], entity, new_key, new_payload_sha, r["seq"]),
            ).fetchone()
            if clash:
                hlc_val = str(r["hlc"] or r["seq"])
                salted = hashlib.sha256(
                    f"{new_payload_sha}|{hlc_val}".encode()
                ).hexdigest()
                still = self._conn.execute(
                    """
                    SELECT 1 FROM change_log
                    WHERE device_id=? AND entity=? AND entity_key=?
                      AND payload_sha256=? AND seq!=?
                    """,
                    (r["device_id"], entity, new_key, salted, r["seq"]),
                ).fetchone()
                if still:
                    self._conn.execute(
                        "DELETE FROM change_log WHERE seq=?", (r["seq"],)
                    )
                    continue
                new_payload_sha = salted
            self._conn.execute(
                """
                UPDATE change_log
                SET entity_key=?, payload_json=?, payload_sha256=?
                WHERE seq=?
                """,
                (
                    new_key,
                    json.dumps(new_payload, ensure_ascii=False),
                    new_payload_sha,
                    r["seq"],
                ),
            )

    def canonicalize_change_log_row(self, row: dict[str, Any]) -> dict[str, Any]:
        """Return a change_log row with message hashes rewritten for export."""
        entity = str(row.get("entity") or "")
        if entity not in {"message_version", "sighting"}:
            return row
        payload = row.get("payload_json")
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except (TypeError, json.JSONDecodeError):
                return row
        if not isinstance(payload, dict):
            return row
        from slack_cache_mcp.ingest.hashing import content_sha256 as _content_sha256
        from slack_cache_mcp.sync.outbox import payload_sha256 as _payload_sha256

        channel_id = str(payload.get("channel_id") or "")
        ts = str(payload.get("ts") or "")
        old_sha = str(payload.get("content_sha256") or "")
        if not channel_id or not ts or not old_sha:
            return row
        new_payload = dict(payload)
        if entity == "message_version":
            raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
            if not isinstance(raw, dict):
                raw = {}
            new_sha = _content_sha256(raw)
            new_key = f"{channel_id}|{ts}|{new_sha}"
        else:
            new_sha = self.resolve_content_sha256(channel_id, ts, old_sha)
            device = str(payload.get("device_id") or row.get("device_id") or "")
            source = str(payload.get("source") or "sync")
            new_key = f"{channel_id}|{ts}|{new_sha}|{device}|{source}"
        if new_sha == old_sha:
            return row
        new_payload["content_sha256"] = new_sha
        out = dict(row)
        out["entity_key"] = new_key
        out["payload_json"] = new_payload
        out["payload_sha256"] = _payload_sha256(new_payload)
        return out

    def _mark_phantoms_for_edited_ts(
        self, channel_id: str, edited_ts: str | None, user_id: str | None
    ) -> None:
        """When a peer with ``edited_ts`` is projected, soft-exclude any phantom at that ts."""
        if not edited_ts:
            return
        cand = self._conn.execute(
            """
            SELECT ts, text, subtype, has_files, user_id, is_edit_artifact
            FROM messages
            WHERE channel_id=? AND ts=?
            """,
            (channel_id, edited_ts),
        ).fetchone()
        if cand is None or int(cand["is_edit_artifact"] or 0) == 1:
            return
        if cand["subtype"] or (cand["text"] or "") or int(cand["has_files"] or 0):
            return
        if user_id is not None and cand["user_id"] is not None and cand["user_id"] != user_id:
            # Still allow match via edited.user on a peer version of the original.
            if not self._peer_edited_ts_matches(channel_id, edited_ts, cand["user_id"]):
                return
        vers = self._conn.execute(
            "SELECT raw_json FROM message_versions WHERE channel_id=? AND ts=?",
            (channel_id, edited_ts),
        ).fetchall()
        if any(_raw_has_blocks_or_files(v["raw_json"]) for v in vers):
            return
        self._mark_edit_artifact(channel_id, edited_ts)

    def _peer_edited_ts_matches(self, channel_id: str, ts: str, user_id: str | None) -> bool:
        """True when a peer message/version has this ``ts`` as (historical) edited_ts."""
        peer = self._conn.execute(
            """
            SELECT 1 FROM messages
            WHERE channel_id=? AND edited_ts=? AND ts!=?
              AND COALESCE(is_edit_artifact,0)=0
              AND ((user_id IS NULL AND ? IS NULL) OR user_id=?)
            LIMIT 1
            """,
            (channel_id, ts, ts, user_id, user_id),
        ).fetchone()
        if peer:
            return True
        peer_v = self._conn.execute(
            """
            SELECT 1 FROM message_versions
            WHERE channel_id=? AND edited_ts=? AND ts!=?
              AND COALESCE(is_edit_artifact,0)=0
              AND (
                (user_id IS NULL AND ? IS NULL) OR user_id=?
                OR (? IS NOT NULL AND json_extract(raw_json, '$.edited.user')=?)
              )
            LIMIT 1
            """,
            (channel_id, ts, ts, user_id, user_id, user_id, user_id),
        ).fetchone()
        return peer_v is not None

    def directory_clock_epoch(self) -> int:
        raw = self.get_meta(_DIRECTORY_CLOCK_EPOCH_META)
        if raw is None:
            return 0
        try:
            return int(raw)
        except (TypeError, ValueError):
            return 0

    def set_directory_clock_epoch(self, epoch: int, *, commit: bool = False) -> None:
        self.set_meta(_DIRECTORY_CLOCK_EPOCH_META, str(int(epoch)), commit=commit)

    def invalidate_directory_field_clocks(self, *, commit: bool = False) -> None:
        """Pin every non-null directory field to ``*`` (epoch repair)."""
        specs: list[tuple[str, str, tuple[str, ...]]] = [
            (
                "workspaces",
                "workspace_key",
                ("team_id", "enterprise_id", "name", "domain", "self_user_id"),
            ),
            (
                "channels",
                "channel_id",
                ("workspace_key", "context_team_id", "name", "topic", "purpose", "im_user_id"),
            ),
            (
                "users",
                "user_id",
                ("team_id", "name", "real_name", "display_name", "title", "tz"),
            ),
        ]
        for table, pk, fields in specs:
            for row in self._conn.execute(f"SELECT * FROM {table}").fetchall():
                repaired = {field: _UNKNOWN_FIELD_HLC for field in fields if row[field] is not None}
                self._conn.execute(
                    f"UPDATE {table} SET field_hlcs_json=? WHERE {pk}=?",
                    (_dump_field_hlcs(repaired), row[pk]),
                )
        if commit:
            self._conn.commit()

    def _pin_unknown_directory_field_hlcs(self) -> None:
        """Repair directory provenance via value recovery, then epoch bump.

        1. Restore each field's value from the dominating ``(value, clock)`` pair
           in ``change_log`` (value and clock stay paired for selection only).
        2. Pin every non-null field clock to ``*`` — historical clocks are not
           trusted as provenance (they may be fabricated).
        3. Bump ``directory_clock_epoch`` and mark ``v8-pending-outbox-purge`` so
           the next export rebuilds local directory outbox with ``clock_repair``.
        """
        policy = self.get_meta("field_hlcs_policy")
        if policy in (
            "v8-epoch-repair",
            "v8-pending-outbox-purge",
        ):
            return
        specs: list[tuple[str, str, str, tuple[str, ...]]] = [
            (
                "workspaces",
                "workspace",
                "workspace_key",
                ("team_id", "enterprise_id", "name", "domain", "self_user_id"),
            ),
            (
                "channels",
                "channel",
                "channel_id",
                ("workspace_key", "context_team_id", "name", "topic", "purpose", "im_user_id"),
            ),
            (
                "users",
                "user",
                "user_id",
                ("team_id", "name", "real_name", "display_name", "title", "tz"),
            ),
        ]
        # Best (value, clock) per field from outbox history — clock and value stay paired.
        # Prefer pairs that already match the current table value (applied state).
        recovered: dict[tuple[str, str, str], tuple[Any, str]] = {}
        for entity in ("workspace", "channel", "user"):
            for row in self._conn.execute(
                "SELECT entity_key, payload_json FROM change_log WHERE entity=?",
                (entity,),
            ).fetchall():
                try:
                    payload = json.loads(row["payload_json"])
                except (TypeError, json.JSONDecodeError):
                    continue
                if not isinstance(payload, dict):
                    continue
                field_hlcs = payload.get("field_hlcs")
                if not isinstance(field_hlcs, dict):
                    continue
                for field, clock in field_hlcs.items():
                    if not isinstance(field, str) or not isinstance(clock, str):
                        continue
                    real = _real_field_hlc(clock)
                    if real is None:
                        continue
                    value = payload.get(field)
                    if value is None:
                        continue
                    key = (entity, str(row["entity_key"]), field)
                    prev = recovered.get(key)
                    if prev is None or _hlc_dominates(real, prev[1]):
                        recovered[key] = (value, real)

        for table, entity, pk, fields in specs:
            for row in self._conn.execute(f"SELECT * FROM {table}").fetchall():
                repaired: dict[str, str] = {}
                updates: dict[str, Any] = {}
                for field in fields:
                    table_val = row[field]
                    pair = recovered.get((entity, str(row[pk]), field))
                    if pair is not None:
                        value, _clock = pair
                        if table_val != value:
                            updates[field] = value
                            table_val = value
                    if table_val is not None:
                        # Never re-export historical clocks as trusted provenance.
                        repaired[field] = _UNKNOWN_FIELD_HLC
                if updates:
                    assignments = ", ".join(f"{col}=?" for col in updates)
                    self._conn.execute(
                        f"UPDATE {table} SET {assignments}, field_hlcs_json=? WHERE {pk}=?",
                        (*updates.values(), _dump_field_hlcs(repaired), row[pk]),
                    )
                else:
                    self._conn.execute(
                        f"UPDATE {table} SET field_hlcs_json=? WHERE {pk}=?",
                        (_dump_field_hlcs(repaired), row[pk]),
                    )
        current_epoch = self.directory_clock_epoch()
        if current_epoch < _DIRECTORY_CLOCK_EPOCH_REPAIR:
            self.set_directory_clock_epoch(_DIRECTORY_CLOCK_EPOCH_REPAIR, commit=False)
        self.set_meta("field_hlcs_policy", "v8-pending-outbox-purge", commit=False)

    def upsert_device(self, device_id: str, label: str, *, public_key: str | None = None) -> None:
        now = _utc_now()
        self._conn.execute(
            """
            INSERT INTO devices(device_id, label, public_key, created_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(device_id) DO UPDATE SET
              label=excluded.label,
              public_key=COALESCE(excluded.public_key, devices.public_key)
            """,
            (device_id, label, public_key, now),
        )
        self._conn.commit()

    def list_devices(self) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT device_id, label, public_key, created_at FROM devices ORDER BY device_id"
        ).fetchall()
        return [dict(r) for r in rows]

    def get_sync_cursor(self, peer: str, direction: str) -> str | None:
        row = self._conn.execute(
            "SELECT cursor FROM sync_cursors WHERE peer=? AND direction=?",
            (peer, direction),
        ).fetchone()
        return str(row["cursor"]) if row else None

    def set_sync_cursor(self, peer: str, direction: str, cursor: str) -> None:
        self._conn.execute(
            """
            INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(peer, direction) DO UPDATE SET
              cursor=excluded.cursor,
              updated_at=excluded.updated_at
            """,
            (peer, direction, cursor, _utc_now()),
        )
        self._conn.commit()

    def cas_sync_cursor(
        self,
        peer: str,
        direction: str,
        *,
        expected: str,
        new: str,
    ) -> bool:
        """Compare-and-swap a sync cursor under ``BEGIN IMMEDIATE``.

        Returns True when the cursor was updated from ``expected`` to ``new``.
        Missing rows are treated as ``expected == "0"``.
        """
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT cursor FROM sync_cursors WHERE peer=? AND direction=?",
                (peer, direction),
            ).fetchone()
            current = str(row["cursor"]) if row else "0"
            if current != expected:
                self._conn.execute("ROLLBACK")
                return False
            now = _utc_now()
            self._conn.execute(
                """
                INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(peer, direction) DO UPDATE SET
                  cursor=excluded.cursor,
                  updated_at=excluded.updated_at
                """,
                (peer, direction, new, now),
            )
            self._conn.commit()
            return True
        except Exception:
            with contextlib.suppress(Exception):
                self._conn.execute("ROLLBACK")
            raise

    def bump_sync_cursor_max(self, peer: str, direction: str, cursor: str) -> str:
        """Atomically keep the numeric max of the existing cursor and ``cursor``."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT cursor FROM sync_cursors WHERE peer=? AND direction=?",
                (peer, direction),
            ).fetchone()
            prev = int(str(row["cursor"])) if row else 0
            nxt = max(prev, int(cursor))
            now = _utc_now()
            self._conn.execute(
                """
                INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(peer, direction) DO UPDATE SET
                  cursor=excluded.cursor,
                  updated_at=excluded.updated_at
                """,
                (peer, direction, str(nxt), now),
            )
            self._conn.commit()
            return str(nxt)
        except Exception:
            with contextlib.suppress(Exception):
                self._conn.execute("ROLLBACK")
            raise

    def advance_push_cursor_if_generation(
        self,
        peer: str,
        *,
        expected_cursor: str,
        new_cursor: str,
        expected_generation: int,
    ) -> bool:
        """Atomically advance a push cursor only if peer generation is unchanged.

        If the generation changed (peers add / recipient reset), force this peer's
        push cursor to ``0`` and return False so the next export is a full re-send.
        """
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            gen_row = self._conn.execute(
                "SELECT value FROM meta WHERE key=?",
                ("sync_peer_generation",),
            ).fetchone()
            gen = 0
            if gen_row is not None:
                with contextlib.suppress(ValueError):
                    gen = int(str(gen_row["value"]))
            now = _utc_now()
            if gen != expected_generation:
                self._conn.execute(
                    """
                    INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
                    VALUES (?, 'push', '0', ?)
                    ON CONFLICT(peer, direction) DO UPDATE SET
                      cursor='0',
                      updated_at=excluded.updated_at
                    """,
                    (peer, now),
                )
                self._conn.commit()
                return False
            cur_row = self._conn.execute(
                "SELECT cursor FROM sync_cursors WHERE peer=? AND direction='push'",
                (peer,),
            ).fetchone()
            current = str(cur_row["cursor"]) if cur_row else "0"
            if current != expected_cursor:
                self._conn.execute("ROLLBACK")
                return False
            self._conn.execute(
                """
                INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
                VALUES (?, 'push', ?, ?)
                ON CONFLICT(peer, direction) DO UPDATE SET
                  cursor=excluded.cursor,
                  updated_at=excluded.updated_at
                """,
                (peer, new_cursor, now),
            )
            self._conn.commit()
            return True
        except Exception:
            with contextlib.suppress(Exception):
                self._conn.execute("ROLLBACK")
            raise

    def list_sync_cursors(self) -> list[dict[str, str]]:
        """Return push/pull watermarks (counts/ids only — no message text)."""
        rows = self._conn.execute(
            """
            SELECT peer, direction, cursor, updated_at
            FROM sync_cursors
            ORDER BY peer, direction
            """
        ).fetchall()
        return [
            {
                "peer": str(r["peer"]),
                "direction": str(r["direction"]),
                "cursor": str(r["cursor"]),
                "updated_at": str(r["updated_at"]),
            }
            for r in rows
        ]

    def get_sync_peer_generation(self) -> int:
        raw = self.get_meta("sync_peer_generation")
        try:
            return int(raw) if raw is not None else 0
        except ValueError:
            return 0

    def reset_push_cursors(self) -> int:
        """Reset every push cursor so the next export re-sends full history."""
        cur = self._conn.execute(
            """
            UPDATE sync_cursors SET cursor='0', updated_at=?
            WHERE direction='push'
            """,
            (_utc_now(),),
        )
        # Ensure the default folder peer exists even if never exported.
        self._conn.execute(
            """
            INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
            VALUES ('folder', 'push', '0', ?)
            ON CONFLICT(peer, direction) DO UPDATE SET
              cursor='0', updated_at=excluded.updated_at
            """,
            (_utc_now(),),
        )
        # Generation bump detects peer-add during an in-flight export even when
        # the cursor was already ``0`` / missing (CAS alone is insufficient).
        gen = self.get_sync_peer_generation() + 1
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            ("sync_peer_generation", str(gen)),
        )
        self._conn.commit()
        return int(cur.rowcount or 0)

    def change_log_count(self) -> int:
        return int(self._conn.execute("SELECT COUNT(*) AS c FROM change_log").fetchone()["c"])

    def max_local_hlc(self, device_id: str) -> str | None:
        row = self._conn.execute(
            "SELECT hlc FROM change_log WHERE device_id=? ORDER BY seq DESC LIMIT 1",
            (device_id,),
        ).fetchone()
        return str(row["hlc"]) if row else None

    def has_change_log(
        self,
        *,
        device_id: str,
        entity: str,
        entity_key: str,
        payload_sha256: str,
    ) -> bool:
        row = self._conn.execute(
            """
            SELECT 1 FROM change_log
            WHERE device_id=? AND entity=? AND entity_key=? AND payload_sha256=?
            """,
            (device_id, entity, entity_key, payload_sha256),
        ).fetchone()
        if row is not None:
            return True
        # Pre-v11 transport hashes rewritten by canonical rehash.
        self._ensure_change_log_sha_aliases_table()
        alias = self._conn.execute(
            """
            SELECT 1 FROM change_log_sha_aliases
            WHERE device_id=? AND entity=? AND entity_key=? AND old_sha=?
            """,
            (device_id, entity, entity_key, payload_sha256),
        ).fetchone()
        return alias is not None

    def insert_change_log_row(
        self,
        *,
        hlc: str,
        device_id: str,
        entity: str,
        entity_key: str,
        op: str,
        payload: dict[str, Any],
        payload_sha256: str,
        commit: bool = True,
    ) -> bool:
        """Insert outbox row. Returns True if a new row was written.

        HLC is forced strictly monotonic in ``seq`` order: max(previous+1, now).
        """
        from slack_cache_mcp.desktop.sanitize import sanitize

        clean = sanitize(payload)
        if not isinstance(clean, dict):
            raise TypeError("change_log payload must sanitize to a dict")
        payload_json = json.dumps(clean, sort_keys=True, ensure_ascii=False)
        # Per-device monotonicity (issue #25 P2-2): do not force HLC past peer rows.
        prev = self._conn.execute(
            "SELECT hlc FROM change_log WHERE device_id=? ORDER BY seq DESC LIMIT 1",
            (device_id,),
        ).fetchone()
        prev_hlc = str(prev["hlc"]) if prev else None
        hlc = _ensure_hlc_after(hlc, prev_hlc)
        cur = self._conn.execute(
            """
            INSERT OR IGNORE INTO change_log(
              hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (hlc, device_id, entity, entity_key, op, payload_json, payload_sha256),
        )
        if commit:
            self._conn.commit()
        return cur.rowcount > 0

    def get_device(self, device_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT device_id, label, public_key, created_at FROM devices WHERE device_id=?",
            (device_id,),
        ).fetchone()
        return dict(row) if row else None

    def get_meta(self, key: str) -> str | None:
        row = self._conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return str(row["value"]) if row else None

    def set_meta(self, key: str, value: str, *, commit: bool = True) -> None:
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (key, value),
        )
        if commit:
            self._conn.commit()

    def get_hlc_watermark(self) -> str | None:
        return self.get_meta("hlc_watermark")

    def set_hlc_watermark(self, hlc: str, *, commit: bool = True) -> None:
        """Monotonic HLC watermark with an atomic compare-and-swap.

        ``BEGIN IMMEDIATE`` serializes concurrent snapshot/import writers on
        separate connections so a stale read cannot overwrite a newer watermark.
        """
        from slack_cache_mcp.ingest.hlc import parse_hlc

        own_tx = commit
        started = False
        if own_tx and not self._conn.in_transaction:
            self._conn.execute("BEGIN IMMEDIATE")
            started = True
        try:
            current = self.get_hlc_watermark()
            if current is not None:
                try:
                    if parse_hlc(hlc) <= parse_hlc(current):
                        if started:
                            self._conn.commit()
                        return
                except ValueError:
                    pass
            self.set_meta("hlc_watermark", hlc, commit=False)
            if started or own_tx:
                self._conn.commit()
        except Exception:
            if started or own_tx:
                with contextlib.suppress(Exception):
                    self._conn.rollback()
            raise

    def delete_incomplete_local_message_outbox(self, device_id: str) -> int:
        """Drop legacy stub message_version outbox rows missing full content fields."""
        rows = self._conn.execute(
            """
            SELECT seq, payload_json FROM change_log
            WHERE device_id=? AND entity='message_version'
            """,
            (device_id,),
        ).fetchall()
        deleted = 0
        for r in rows:
            try:
                payload = json.loads(r["payload_json"])
            except json.JSONDecodeError:
                continue
            if not isinstance(payload, dict):
                continue
            if "text" in payload and "raw" in payload and "workspace_key" in payload:
                continue
            self._conn.execute("DELETE FROM change_log WHERE seq=?", (r["seq"],))
            deleted += 1
        if deleted:
            self._conn.commit()
        return deleted

    def _has_entity_outbox(self, device_id: str, entity: str, entity_key: str) -> bool:
        row = self._conn.execute(
            """
            SELECT 1 FROM change_log
            WHERE device_id=? AND entity=? AND entity_key=?
            LIMIT 1
            """,
            (device_id, entity, entity_key),
        ).fetchone()
        return row is not None

    def _outbox_covers_fields(
        self,
        device_id: str,
        entity: str,
        entity_key: str,
        required: dict[str, Any],
    ) -> bool:
        """True when union of outbox payloads already carries every non-null required field."""
        rows = self._conn.execute(
            """
            SELECT payload_json FROM change_log
            WHERE device_id=? AND entity=? AND entity_key=?
            """,
            (device_id, entity, entity_key),
        ).fetchall()
        if not rows:
            return False
        merged: dict[str, Any] = {}
        for row in rows:
            try:
                payload = json.loads(row["payload_json"])
            except (TypeError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict):
                continue
            for key, value in payload.items():
                if value is not None:
                    merged[key] = value
        for key, value in required.items():
            if value is not None and merged.get(key) is None:
                return False
        return True

    def backfill_outbox(self, *, device_id: str, hlc: str) -> dict[str, int]:
        """Write missing sanitized outbox facts from archive tables (M4→M5 upgrade).

        Preserves each row's original ``updated_hlc`` (falling back to ``hlc`` only
        when absent) so backfill cannot reauthor stale directory facts ahead of
        peer observations. Skips entity keys that already have any outbox row.
        """
        from slack_cache_mcp.domain.models import Channel, User, Workspace

        policy = self.get_meta("field_hlcs_policy")
        emit_clock_repair = policy in (
            "v8-pending-outbox-purge",
            "v7-pending-outbox-purge",
            "v6-pending-outbox-purge",
            "v5-pending-outbox-purge",
        )
        if emit_clock_repair:
            # Drop fabricated local directory facts; peer markers stay for idempotency.
            # Keep policy as *-pending until rebuild finishes so a crash retries with
            # clock_repair authority instead of ordinary backfill.
            self._conn.execute(
                """
                DELETE FROM change_log
                WHERE device_id=? AND entity IN ('workspace', 'channel', 'user')
                """,
                (device_id,),
            )
            self._conn.execute(
                """
                UPDATE sync_cursors SET cursor='0', updated_at=?
                WHERE direction='push'
                """,
                (_utc_now(),),
            )
            self._conn.execute(
                """
                INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
                VALUES ('folder', 'push', '0', ?)
                ON CONFLICT(peer, direction) DO UPDATE SET
                  cursor='0', updated_at=excluded.updated_at
                """,
                (_utc_now(),),
            )
            self._conn.commit()

        self.delete_incomplete_local_message_outbox(device_id)
        counts = {
            "workspaces": 0,
            "channels": 0,
            "users": 0,
            "message_versions": 0,
            "sightings": 0,
        }

        def _row_hlc(row: Any, fallback: str) -> str:
            try:
                value = row["updated_hlc"]
            except (KeyError, IndexError, TypeError):
                value = None
            return str(value) if value else fallback

        for r in self._conn.execute("SELECT * FROM workspaces").fetchall():
            required = {
                "team_id": r["team_id"],
                "enterprise_id": r["enterprise_id"],
                "name": r["name"],
                "domain": r["domain"],
                "self_user_id": r["self_user_id"],
            }
            if self._outbox_covers_fields(device_id, "workspace", r["workspace_key"], required):
                continue
            ws = Workspace(
                workspace_key=r["workspace_key"],
                team_id=r["team_id"],
                enterprise_id=r["enterprise_id"],
                name=r["name"],
                domain=r["domain"],
                self_user_id=r["self_user_id"],
                self_is_guest=bool(r["self_is_guest"]),
                raw=json.loads(r["raw_json"] or "{}"),
            )
            # Export only known clocks — never invent row HLC for unclocked fields.
            field_hlcs = {
                k: v
                for k, v in _load_field_hlcs(r["field_hlcs_json"]).items()
                if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
            }
            if self.append_entity_change(
                hlc=_row_hlc(r, hlc),
                device_id=device_id,
                entity="workspace",
                entity_key=ws.workspace_key,
                payload={
                    "workspace_key": ws.workspace_key,
                    "team_id": ws.team_id,
                    "enterprise_id": ws.enterprise_id,
                    "name": ws.name,
                    "domain": ws.domain,
                    "self_user_id": ws.self_user_id,
                    "self_is_guest": ws.self_is_guest,
                    "raw": ws.raw,
                    "first_seen": r["first_seen"],
                    "last_seen": r["last_seen"],
                    "field_hlcs": field_hlcs,
                    "clock_epoch": self.directory_clock_epoch(),
                    **({"clock_repair": True} if emit_clock_repair else {}),
                },
            ):
                counts["workspaces"] += 1
        for r in self._conn.execute("SELECT * FROM channels").fetchall():
            required = {
                "workspace_key": r["workspace_key"],
                "context_team_id": r["context_team_id"],
                "name": r["name"],
                "topic": r["topic"],
                "purpose": r["purpose"],
                "im_user_id": r["im_user_id"],
            }
            ws_keys = [
                row["workspace_key"]
                for row in self._conn.execute(
                    "SELECT workspace_key FROM channel_workspaces WHERE channel_id=?",
                    (r["channel_id"],),
                ).fetchall()
            ]
            alias_rows = self._conn.execute(
                "SELECT name, first_seen FROM channel_aliases WHERE channel_id=?",
                (r["channel_id"],),
            ).fetchall()
            aliases = [{"name": row["name"], "first_seen": row["first_seen"]} for row in alias_rows]
            # Union coverage: every workspace/alias (with earliest first_seen) must appear.
            covered_ws: set[str] = set()
            covered_alias_seen: dict[str, str] = {}
            for prow in self._conn.execute(
                """
                SELECT payload_json FROM change_log
                WHERE device_id=? AND entity='channel' AND entity_key=?
                """,
                (device_id, r["channel_id"]),
            ).fetchall():
                try:
                    payload = json.loads(prow["payload_json"])
                except (TypeError, json.JSONDecodeError):
                    continue
                if not isinstance(payload, dict):
                    continue
                if isinstance(payload.get("workspace_key"), str):
                    covered_ws.add(payload["workspace_key"])
                for wk in payload.get("workspace_keys") or []:
                    if isinstance(wk, str):
                        covered_ws.add(wk)
                for alias in payload.get("alias_records") or []:
                    if isinstance(alias, dict) and isinstance(alias.get("name"), str):
                        name = alias["name"]
                        seen = str(alias.get("first_seen") or "")
                        prev = covered_alias_seen.get(name)
                        if prev is None or (seen and (not prev or seen < prev)):
                            covered_alias_seen[name] = seen
            # Dual-format coverage: require string aliases list AND earliest first_seen.
            has_string_aliases = False
            for prow2 in self._conn.execute(
                """
                SELECT payload_json FROM change_log
                WHERE device_id=? AND entity='channel' AND entity_key=?
                """,
                (device_id, r["channel_id"]),
            ).fetchall():
                try:
                    p2 = json.loads(prow2["payload_json"])
                except (TypeError, json.JSONDecodeError):
                    continue
                if not isinstance(p2, dict):
                    continue
                if any(isinstance(a, str) for a in (p2.get("aliases") or [])):
                    has_string_aliases = True
                    break
            aliases_covered = has_string_aliases or not aliases
            for alias in aliases:
                name = alias["name"]
                want = str(alias["first_seen"] or "")
                got = covered_alias_seen.get(name)
                if got is None or (want and (not got or got > want)):
                    aliases_covered = False
                    break
            if (
                self._outbox_covers_fields(device_id, "channel", r["channel_id"], required)
                and set(ws_keys).issubset(covered_ws)
                and aliases_covered
            ):
                continue
            ch = Channel(
                channel_id=r["channel_id"],
                workspace_key=r["workspace_key"],
                context_team_id=r["context_team_id"],
                name=r["name"],
                kind=r["kind"],
                is_ext_shared=bool(r["is_ext_shared"]),
                is_archived=bool(r["is_archived"]),
                is_member=bool(r["is_member"]),
                topic=r["topic"],
                purpose=r["purpose"],
                im_user_id=r["im_user_id"],
                raw=json.loads(r["raw_json"] or "{}"),
            )
            field_hlcs = {
                k: v
                for k, v in _load_field_hlcs(r["field_hlcs_json"]).items()
                if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
            }
            if self.append_entity_change(
                hlc=_row_hlc(r, hlc),
                device_id=device_id,
                entity="channel",
                entity_key=ch.channel_id,
                payload={
                    "channel_id": ch.channel_id,
                    "workspace_key": ch.workspace_key,
                    "workspace_keys": ws_keys,
                    "aliases": [a["name"] for a in aliases],
                    "alias_records": aliases,
                    "context_team_id": ch.context_team_id,
                    "name": ch.name,
                    "kind": ch.kind,
                    "is_ext_shared": ch.is_ext_shared,
                    "is_archived": ch.is_archived,
                    "is_member": ch.is_member,
                    "topic": ch.topic,
                    "purpose": ch.purpose,
                    "im_user_id": ch.im_user_id,
                    "raw": ch.raw,
                    "first_seen": r["first_seen"],
                    "last_seen": r["last_seen"],
                    "field_hlcs": field_hlcs,
                    "clock_epoch": self.directory_clock_epoch(),
                    **({"clock_repair": True} if emit_clock_repair else {}),
                },
            ):
                counts["channels"] += 1
        for r in self._conn.execute("SELECT * FROM users").fetchall():
            required = {
                "name": r["name"],
                "real_name": r["real_name"],
                "display_name": r["display_name"],
                "title": r["title"],
                "tz": r["tz"],
                "team_id": r["team_id"],
            }
            ws_keys = [
                row["workspace_key"]
                for row in self._conn.execute(
                    "SELECT workspace_key FROM user_workspaces WHERE user_id=?",
                    (r["user_id"],),
                ).fetchall()
            ]
            required_with_assoc = {
                **required,
                "workspace_keys": ws_keys or None,
            }
            if self._outbox_covers_fields(device_id, "user", r["user_id"], required_with_assoc):
                # Association coverage: every workspace_key must appear in some payload.
                covered_user_ws: set[str] = set()
                for prow in self._conn.execute(
                    """
                    SELECT payload_json FROM change_log
                    WHERE device_id=? AND entity='user' AND entity_key=?
                    """,
                    (device_id, r["user_id"]),
                ).fetchall():
                    try:
                        payload = json.loads(prow["payload_json"])
                    except (TypeError, json.JSONDecodeError):
                        continue
                    if not isinstance(payload, dict):
                        continue
                    if isinstance(payload.get("workspace_key"), str):
                        covered_user_ws.add(payload["workspace_key"])
                    for wk in payload.get("workspace_keys") or []:
                        if isinstance(wk, str):
                            covered_user_ws.add(wk)
                if set(ws_keys).issubset(covered_user_ws):
                    continue
            user = User(
                user_id=r["user_id"],
                team_id=r["team_id"],
                name=r["name"],
                real_name=r["real_name"],
                display_name=r["display_name"],
                title=r["title"],
                email=None,
                is_bot=bool(r["is_bot"]),
                is_deleted=bool(r["is_deleted"]),
                is_restricted=bool(r["is_restricted"]),
                is_ultra_restricted=bool(r["is_ultra_restricted"]),
                is_external=bool(r["is_external"]),
                tz=r["tz"],
                raw=json.loads(r["raw_json"] or "{}"),
                workspace_key=ws_keys[0] if ws_keys else None,
            )
            field_hlcs = {
                k: v
                for k, v in _load_field_hlcs(r["field_hlcs_json"]).items()
                if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
            }
            if self.append_entity_change(
                hlc=_row_hlc(r, hlc),
                device_id=device_id,
                entity="user",
                entity_key=user.user_id,
                payload={
                    "user_id": user.user_id,
                    "team_id": user.team_id,
                    "name": user.name,
                    "real_name": user.real_name,
                    "display_name": user.display_name,
                    "title": user.title,
                    "email": None,
                    "is_bot": user.is_bot,
                    "is_deleted": user.is_deleted,
                    "is_restricted": user.is_restricted,
                    "is_ultra_restricted": user.is_ultra_restricted,
                    "is_external": user.is_external,
                    "tz": user.tz,
                    "raw": user.raw,
                    "workspace_key": user.workspace_key,
                    "workspace_keys": ws_keys,
                    "first_seen": r["first_seen"],
                    "last_seen": r["last_seen"],
                    "field_hlcs": field_hlcs,
                    "clock_epoch": self.directory_clock_epoch(),
                    **({"clock_repair": True} if emit_clock_repair else {}),
                },
            ):
                counts["users"] += 1
        for r in self._conn.execute("SELECT * FROM message_versions").fetchall():
            entity_key = f"{r['channel_id']}|{r['ts']}|{r['content_sha256']}"
            if self._has_entity_outbox(device_id, "message_version", entity_key):
                continue
            ch = self._conn.execute(
                "SELECT workspace_key FROM channels WHERE channel_id=?",
                (r["channel_id"],),
            ).fetchone()
            workspace_key = ch["workspace_key"] if ch else "unknown"
            raw = json.loads(r["raw_json"] or "{}")
            payload = {
                "channel_id": r["channel_id"],
                "ts": r["ts"],
                "workspace_key": workspace_key,
                "content_sha256": r["content_sha256"],
                "edited_ts": r["edited_ts"],
                "is_deletion": bool(r["is_deletion"]),
                "is_partial": bool(r["is_partial"]),
                "source_rank": r["source_rank"],
                "user_id": r["user_id"],
                "thread_ts": r["thread_ts"],
                "subtype": r["subtype"],
                "text": r["text"],
                "search_text": r["search_text"],
                "raw": raw,
                "source": "backfill",
                "first_seen": r["first_seen"],
                "last_seen": r["last_seen"],
            }
            if self.append_entity_change(
                hlc=hlc,
                device_id=device_id,
                entity="message_version",
                entity_key=entity_key,
                payload=payload,
            ):
                counts["message_versions"] += 1
        for r in self._conn.execute(
            """
            SELECT * FROM message_sightings
            WHERE device_id=?
            """,
            (device_id,),
        ).fetchall():
            sighting_key = (
                f"{r['channel_id']}|{r['ts']}|{r['content_sha256']}|{r['device_id']}|{r['source']}"
            )
            if self._has_entity_outbox(device_id, "sighting", sighting_key):
                continue
            if self.append_entity_change(
                hlc=hlc,
                device_id=device_id,
                entity="sighting",
                entity_key=sighting_key,
                payload={
                    "channel_id": r["channel_id"],
                    "ts": r["ts"],
                    "content_sha256": r["content_sha256"],
                    "device_id": r["device_id"],
                    "source": r["source"],
                    "first_seen": r["first_seen"],
                    "last_seen": r["last_seen"],
                    "snapshot_id": r["last_snapshot_id"] or r["first_snapshot_id"] or "backfill",
                    "state_sha256": r["last_state_sha256"] or "backfill",
                },
            ):
                counts["sightings"] += 1
        if emit_clock_repair:
            self.set_meta("field_hlcs_policy", "v8-epoch-repair", commit=True)
        return counts

    def list_change_log_since(self, *, device_id: str, since_seq: int) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            """
            SELECT seq, hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
            FROM change_log
            WHERE device_id=? AND seq > ?
            ORDER BY seq ASC
            """,
            (device_id, since_seq),
        ).fetchall()
        return [dict(r) for r in rows]

    def _export_corrective_selection_watermarks(
        self,
        *,
        channel_id: str,
        ts: str,
        exclude_sha: str,
        device_id: str,
        hlc: str,
        workspace_key: str | None,
    ) -> None:
        """Re-export sibling versions whose live last_seen exceeds outbox tip.

        Solo restamps do not salt (R8 #2). When a rival version first arrives,
        previously suppressed watermark advances on siblings become
        selection-relevant for peers and must be exported (R9 #2).
        """
        import json as _json

        siblings = self._conn.execute(
            """
            SELECT content_sha256, edited_ts, is_deletion, is_partial, source_rank,
                   user_id, thread_ts, subtype, text, search_text, raw_json,
                   reply_count, latest_reply, first_seen, last_seen
            FROM message_versions
            WHERE channel_id=? AND ts=? AND content_sha256!=?
            """,
            (channel_id, ts, exclude_sha),
        ).fetchall()
        for sib in siblings:
            sha = str(sib["content_sha256"])
            # Prefer live sighting watermark over MV.last_seen which may still
            # hold a historical harvest maximum (R11 #2).
            live_ls = self.live_selection_last_seen(channel_id, ts, sha) or str(
                sib["last_seen"] or ""
            )
            if not live_ls:
                continue
            entity_key = f"{channel_id}|{ts}|{sha}"
            tip = self._conn.execute(
                """
                SELECT payload_json FROM change_log
                WHERE device_id=? AND entity='message_version' AND entity_key=?
                ORDER BY seq DESC
                LIMIT 1
                """,
                (device_id, entity_key),
            ).fetchone()
            exported_ls = ""
            tip_payload: dict[str, Any] = {}
            if tip is None:
                # Peer-only sibling: this device never exported it — do not
                # mint a locally authored corrective tip (R12 #3).
                continue
            try:
                parsed = _json.loads(tip["payload_json"] or "{}")
            except (TypeError, _json.JSONDecodeError):
                parsed = {}
            if isinstance(parsed, dict):
                tip_payload = parsed
                exported_ls = str(parsed.get("last_seen") or "")
            if exported_ls and live_ls <= exported_ls:
                continue
            # Provenance of the sighting that produced live_ls — not the old
            # outbox tip source. Historical-first then live must export as live;
            # live-first then historical restamp stays historical and is
            # suppressed by append_entity_change (R10 #1).
            sight = self._conn.execute(
                """
                SELECT source FROM message_sightings
                WHERE channel_id=? AND ts=? AND content_sha256=? AND last_seen=?
                ORDER BY CASE WHEN source LIKE '%historical%' THEN 1 ELSE 0 END,
                         sightings DESC
                LIMIT 1
                """,
                (channel_id, ts, sha, live_ls),
            ).fetchone()
            if sight is not None and sight["source"]:
                wm_source = str(sight["source"])
            else:
                wm_source = str(tip_payload.get("source") or "redux.messages")
            # Do not export a corrective that is still purely historical.
            if "historical" in wm_source:
                continue
            try:
                raw = _json.loads(sib["raw_json"] or "{}")
            except (TypeError, _json.JSONDecodeError):
                raw = {}
            if not isinstance(raw, dict):
                raw = {}
            # Prefer persisted version users (incl. explicit empty) over a
            # stale outbox tip list that may predate a peer reply-meta update
            # (R13 #1).
            if isinstance(raw.get("reply_users"), list):
                reply_users = list(raw["reply_users"])
            elif isinstance(tip_payload.get("reply_users"), list):
                reply_users = list(tip_payload["reply_users"])
            else:
                reply_users = []
            raw = dict(raw)
            raw["reply_users"] = reply_users
            payload = {
                "channel_id": channel_id,
                "ts": ts,
                "workspace_key": workspace_key or tip_payload.get("workspace_key"),
                "content_sha256": sha,
                "edited_ts": sib["edited_ts"],
                "is_deletion": bool(sib["is_deletion"]),
                "is_partial": bool(sib["is_partial"]),
                "source_rank": int(sib["source_rank"] or 0),
                "user_id": sib["user_id"],
                "thread_ts": sib["thread_ts"],
                "subtype": sib["subtype"],
                "text": sib["text"],
                "search_text": sib["search_text"],
                "raw": raw,
                "source": wm_source,
                "reply_count": sib["reply_count"],
                "latest_reply": sib["latest_reply"],
                "reply_users": reply_users,
                "first_seen": sib["first_seen"],
                "last_seen": live_ls,
                # Watermark-only: do not invent thread observations on apply (R14 #4).
                "selection_watermark_only": True,
            }
            self.append_entity_change(
                hlc=hlc,
                device_id=device_id,
                entity="message_version",
                entity_key=entity_key,
                payload=payload,
                commit=False,
            )

    def append_entity_change(
        self,
        *,
        hlc: str,
        device_id: str,
        entity: str,
        entity_key: str,
        payload: dict[str, Any],
        op: str = "upsert",
        commit: bool = True,
    ) -> bool:
        import hashlib

        from slack_cache_mcp.desktop.sanitize import sanitize
        from slack_cache_mcp.sync.outbox import (
            canonical_payload_identity as _canonical_identity,
        )
        from slack_cache_mcp.sync.outbox import payload_sha256 as _payload_sha256

        clean = sanitize(payload)
        if not isinstance(clean, dict):
            raise TypeError("change_log payload must sanitize to a dict")
        # Identity excludes volatile watermarks / __meta__ / source flips (issue #25 P1-2).
        # Sighting last_seen stays volatile by design (R1-11 / R20 #11 decline):
        # salting advances would restore message×cycle outbox growth.
        sha = _payload_sha256(clean)
        # A→B→A returns: salt the first time a prior identity comes back after an
        # intervening fact. Replays of an already-completed return (common on
        # IDB historical re-harvest) must not mint new salted rows.
        # Directory entities (user/channel/workspace) need the same ABA salt —
        # their hashes also ignore last_seen, so is_deleted false→true→false
        # would otherwise INSERT OR IGNORE as a duplicate (R11 #1).
        if entity in ("message_version", "user", "channel", "workspace"):
            # Newest-first: idle same-identity cycles need only the tip row;
            # load full history only when a transition may need salting (R5).
            latest_row = self._conn.execute(
                """
                SELECT payload_json, payload_sha256 FROM change_log
                WHERE device_id=? AND entity=? AND entity_key=?
                ORDER BY seq DESC
                LIMIT 1
                """,
                (device_id, entity, entity_key),
            ).fetchone()
            if latest_row is not None:
                clean_id = _canonical_identity(clean)

                def _row_id(row: Any) -> dict[str, Any] | None:
                    try:
                        payload = json.loads(row["payload_json"] or "{}")
                    except (TypeError, json.JSONDecodeError):
                        return None
                    return (
                        _canonical_identity(payload)
                        if isinstance(payload, dict)
                        else None
                    )

                latest_id = _row_id(latest_row)

                def _id_core(d: dict[str, Any] | None) -> dict[str, Any] | None:
                    if d is None:
                        return None
                    return {k: v for k, v in d.items() if k != "reply_observation"}

                # Presence/body-only empty reply_observed_at must not identity-
                # downgrade a dated tip (R19 #5). Preserve tip eligibility so
                # selection-watermark advances still salt when rivals exist (R20 #2).
                if (
                    entity == "message_version"
                    and latest_id is not None
                    and _id_core(latest_id) == _id_core(clean_id)
                    and bool(latest_id.get("reply_observation"))
                    and not bool(clean_id.get("reply_observation"))
                ):
                    try:
                        tip_payload = json.loads(
                            latest_row["payload_json"] or "{}"
                        )
                    except (TypeError, json.JSONDecodeError):
                        tip_payload = {}
                    tip_roa = (
                        str(tip_payload.get("reply_observed_at") or "")
                        if isinstance(tip_payload, dict)
                        else ""
                    )
                    if tip_roa:
                        clean = dict(clean)
                        clean["reply_observed_at"] = tip_roa
                        sha = _payload_sha256(clean)
                        clean_id = _canonical_identity(clean)
                if latest_id == clean_id and entity != "message_version":
                    # Directory identical tip: drop watermark-only restamps.
                    # Capture cycles refresh last_seen every run (R14 #7);
                    # flag ABA still salts via already_returned below (R11/R12).
                    return False
                if latest_id == clean_id and entity == "message_version":
                    # Selection-only advance: salt when this re-sighting is
                    # selection-relevant for peers (R5/R6), including when the
                    # local winner is already this version (R6 #2). Historical
                    # re-harvest invents fresh stamps — suppress those (R6 #8).
                    src = str(clean.get("source") or "")
                    is_historical = "historical" in src
                    parts = str(entity_key or "").split("|")
                    channel_id = (
                        parts[0] if parts else str(clean.get("channel_id") or "")
                    )
                    ts = (
                        parts[1]
                        if len(parts) > 1
                        else str(clean.get("ts") or "")
                    )
                    this_sha = (
                        parts[2]
                        if len(parts) > 2
                        else str(clean.get("content_sha256") or "")
                    )
                    incoming_ls = str(clean.get("last_seen") or "")
                    if channel_id and ts and this_sha and incoming_ls:
                        if is_historical:
                            # Idle historical restamp — do not grow outbox.
                            return False
                        other = self._conn.execute(
                            """
                            SELECT 1 FROM message_versions
                            WHERE channel_id=? AND ts=? AND content_sha256!=?
                            LIMIT 1
                            """,
                            (channel_id, ts, this_sha),
                        ).fetchone()
                        # Solo versions: do not salt every full-capture restamp —
                        # that restores message×cycle outbox growth (R8 #2).
                        # Winner-changing updates need a local rival (below).
                        if other is None:
                            return False
                        # Salt when the tip watermark advances, even if this
                        # version loses locally — a third device may still need
                        # the advance to beat its own rival (R13 #3 / R14 #3).
                        # Idle same-watermark restamps stay suppressed.
                        try:
                            tip_payload = json.loads(
                                latest_row["payload_json"] or "{}"
                            )
                        except (TypeError, json.JSONDecodeError):
                            tip_payload = {}
                        old_ls = (
                            str(tip_payload.get("last_seen") or "")
                            if isinstance(tip_payload, dict)
                            else ""
                        )
                        if old_ls and incoming_ls <= old_ls:
                            return False
                        sha = hashlib.sha256(
                            f"{sha}|ls|{incoming_ls}".encode()
                        ).hexdigest()
                else:
                    hist = self._conn.execute(
                        """
                        SELECT payload_json, payload_sha256 FROM change_log
                        WHERE device_id=? AND entity=? AND entity_key=?
                        ORDER BY seq ASC
                        """,
                        (device_id, entity, entity_key),
                    ).fetchall()
                    seen_other = False
                    already_returned = False
                    prior_same = False
                    # Historical A→B→A→B must not treat the leading A as an
                    # intervening other for B (R15 #1). Live/directory keep the
                    # broader seen_other so ABA harvest replays stay suppressed.
                    src = str(clean.get("source") or "")
                    is_historical = "historical" in src
                    hist_mv_aba = entity == "message_version" and is_historical
                    for row in hist:
                        rid = _row_id(row)
                        if rid is None:
                            continue
                        if rid == clean_id:
                            prior_same = True
                            if seen_other:
                                already_returned = True
                        elif prior_same or not hist_mv_aba:
                            seen_other = True
                    # Historical replays invent fresh harvest stamps — suppress
                    # already-returned transitions by source identity, not by
                    # harvest-time last_seen (issue #25 Copilot R5).
                    # Live same-second A→B→A→B must still salt when tip differs;
                    # wall-time last_seen is second-resolution and shared across
                    # a cycle (R18 #2 / R22 #1). Idle tip-matching restamps are
                    # handled above (identical-tip branches).
                    if already_returned and latest_id == clean_id:
                        return False
                    if prior_same:
                        sha = hashlib.sha256(f"{sha}|{hlc}".encode()).hexdigest()
        return self.insert_change_log_row(
            hlc=hlc,
            device_id=device_id,
            entity=entity,
            entity_key=entity_key,
            op=op,
            payload=clean,
            payload_sha256=sha,
            commit=commit,
        )

    def upsert_source(
        self,
        source_id: str,
        device_id: str,
        kind: str,
        path_hint: str,
        slack_version: str | None,
    ) -> None:
        now = _utc_now()
        self._conn.execute(
            """
            INSERT INTO sources(source_id, device_id, kind, path_hint, slack_version, first_seen, last_seen)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_id) DO UPDATE SET
              last_seen=excluded.last_seen,
              slack_version=COALESCE(excluded.slack_version, sources.slack_version)
            """,
            (source_id, device_id, kind, path_hint, slack_version, now, now),
        )
        self._conn.commit()

    def _ensure_snapshot_for_sighting(self, snapshot_id: str, device_id: str) -> None:
        """Insert a placeholder snapshot row if missing so sightings never dangle."""
        exists = self._conn.execute(
            "SELECT 1 FROM snapshots WHERE snapshot_id=?",
            (snapshot_id,),
        ).fetchone()
        if exists is not None:
            return
        src = self._conn.execute(
            """
            SELECT source_id FROM sources WHERE device_id=?
            ORDER BY first_seen ASC LIMIT 1
            """,
            (device_id,),
        ).fetchone()
        if src is None:
            src = self._conn.execute(
                "SELECT source_id FROM sources ORDER BY first_seen ASC LIMIT 1"
            ).fetchone()
        if src is None:
            # Last resort: create a synthetic source so the FK-ish reference holds.
            self._conn.execute(
                """
                INSERT OR IGNORE INTO devices(device_id, label, created_at)
                VALUES (?, 'auto', ?)
                """,
                (device_id, _utc_now()),
            )
            self._conn.execute(
                """
                INSERT OR IGNORE INTO sources(
                  source_id, device_id, kind, path_hint, slack_version, first_seen, last_seen
                ) VALUES (?, ?, 'auto', 'auto', NULL, ?, ?)
                """,
                (f"auto-{device_id}", device_id, _utc_now(), _utc_now()),
            )
            source_id = f"auto-{device_id}"
        else:
            source_id = str(src["source_id"])
        snap_cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(snapshots)").fetchall()
        }
        # Anchor placeholders in the past so they never become the "latest cycle"
        # for cache_status / source_yield reporting (issue #25 Copilot).
        placeholder_at = "1970-01-01T00:00:00.000000Z"
        stats = json.dumps(
            {"status": "ok", "auto_created_for_sighting": True},
            separators=(",", ":"),
        )
        if "status" in snap_cols:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO snapshots(
                  snapshot_id, source_id, started_at, finished_at, trigger, stats_json, status
                ) VALUES (?, ?, ?, ?, 'auto_sighting', ?, 'ok')
                """,
                (snapshot_id, source_id, placeholder_at, placeholder_at, stats),
            )
        else:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO snapshots(
                  snapshot_id, source_id, started_at, finished_at, trigger, stats_json
                ) VALUES (?, ?, ?, ?, 'auto_sighting', ?)
                """,
                (snapshot_id, source_id, placeholder_at, placeholder_at, stats),
            )

    def abort_unfinished_snapshots(self, *, reason: str = "superseded_by_new_cycle") -> int:
        """Mark any open snapshots as aborted. Called at the start of a new cycle."""
        snap_cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(snapshots)").fetchall()
        }
        has_status = "status" in snap_cols
        if has_status:
            cur = self._conn.execute(
                """
                UPDATE snapshots
                SET finished_at=COALESCE(finished_at, ?),
                    status='aborted',
                    stats_json=CASE
                      WHEN json_valid(stats_json)
                      THEN json_set(stats_json, '$.abort_reason', ?)
                      ELSE json_object('abort_reason', ?)
                    END
                WHERE finished_at IS NULL AND COALESCE(status, 'ok') != 'aborted'
                """,
                (_utc_now(), reason, reason),
            )
        else:
            cur = self._conn.execute(
                """
                UPDATE snapshots
                SET finished_at=COALESCE(finished_at, ?),
                    stats_json=CASE
                      WHEN json_valid(stats_json)
                      THEN json_set(
                        json_set(stats_json, '$.abort_reason', ?),
                        '$.status', 'aborted'
                      )
                      ELSE json_object('abort_reason', ?, 'status', 'aborted')
                    END
                WHERE finished_at IS NULL
                """,
                (_utc_now(), reason, reason),
            )
        self._conn.commit()
        return int(cur.rowcount or 0)

    def begin_snapshot(
        self,
        snapshot_id: str,
        source_id: str,
        trigger: str,
        *,
        cycle_id: str | None = None,
    ) -> None:
        # Close out any crashed/killed runs before opening a new snapshot row.
        self.abort_unfinished_snapshots(reason="superseded_by_new_cycle")
        stats_init_obj: dict[str, Any] = {"status": "running"}
        if cycle_id:
            stats_init_obj["cycle_id"] = cycle_id
        stats_init = json.dumps(stats_init_obj, separators=(",", ":"))
        snap_cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(snapshots)").fetchall()
        }
        if "status" in snap_cols:
            self._conn.execute(
                """
                INSERT INTO snapshots(
                  snapshot_id, source_id, started_at, trigger, stats_json, status
                ) VALUES (?, ?, ?, ?, ?, 'running')
                """,
                (snapshot_id, source_id, _utc_now(), trigger, stats_init),
            )
        else:
            self._conn.execute(
                """
                INSERT INTO snapshots(snapshot_id, source_id, started_at, trigger, stats_json)
                VALUES (?, ?, ?, ?, ?)
                """,
                (snapshot_id, source_id, _utc_now(), trigger, stats_init),
            )
        self._conn.commit()

    def finish_snapshot(
        self,
        snapshot_id: str,
        *,
        files_copied: int,
        bytes_copied: int,
        states_decoded: int,
        decode_errors: int,
        stats_json: str,
    ) -> None:
        snap_cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(snapshots)").fetchall()
        }
        # Ensure stats carry an explicit ok status for bookkeeping.
        try:
            parsed_stats = json.loads(stats_json or "{}")
            if not isinstance(parsed_stats, dict):
                parsed_stats = {}
        except (TypeError, json.JSONDecodeError):
            parsed_stats = {}
        parsed_stats.setdefault("status", "ok")
        stats_json = json.dumps(parsed_stats, separators=(",", ":"))
        if "status" in snap_cols:
            self._conn.execute(
                """
                UPDATE snapshots SET finished_at=?, files_copied=?, bytes_copied=?,
                  states_decoded=?, decode_errors=?, stats_json=?, status='ok'
                WHERE snapshot_id=?
                """,
                (
                    _utc_now(),
                    files_copied,
                    bytes_copied,
                    states_decoded,
                    decode_errors,
                    stats_json,
                    snapshot_id,
                ),
            )
        else:
            self._conn.execute(
                """
                UPDATE snapshots SET finished_at=?, files_copied=?, bytes_copied=?,
                  states_decoded=?, decode_errors=?, stats_json=?
                WHERE snapshot_id=?
                """,
                (
                    _utc_now(),
                    files_copied,
                    bytes_copied,
                    states_decoded,
                    decode_errors,
                    stats_json,
                    snapshot_id,
                ),
            )
        self._conn.commit()

    def has_state_generation(self, state_sha256: str) -> bool:
        row = self._conn.execute(
            "SELECT 1 FROM state_generations WHERE state_sha256=?",
            (state_sha256,),
        ).fetchone()
        return row is not None

    def touch_state_generation(self, state_sha256: str, seen_at: str) -> None:
        self._conn.execute(
            "UPDATE state_generations SET last_seen=? WHERE state_sha256=?",
            (seen_at, state_sha256),
        )
        self._conn.commit()

    def insert_state_generation(
        self,
        state_sha256: str,
        workspace_key: str,
        self_user_id: str | None,
        blob_ref: str | None,
        snapshot_id: str,
        seen_at: str,
        *,
        vault_path: str | None = None,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO state_generations(
              state_sha256, workspace_key, self_user_id, blob_ref,
              first_seen, last_seen, first_snapshot_id, vault_path
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                state_sha256,
                workspace_key,
                self_user_id,
                blob_ref,
                seen_at,
                seen_at,
                snapshot_id,
                vault_path,
            ),
        )
        self._conn.commit()

    def set_state_vault_path(self, state_sha256: str, vault_path: str) -> None:
        self._conn.execute(
            "UPDATE state_generations SET vault_path=? WHERE state_sha256=?",
            (vault_path, state_sha256),
        )
        self._conn.commit()

    def upsert_coverage_range(
        self,
        channel_id: str,
        start_ts: str,
        end_ts: str,
        *,
        contiguous_to_latest: bool,
        seen_at: str,
    ) -> None:
        existing = self._conn.execute(
            "SELECT start_ts, end_ts FROM coverage_ranges WHERE channel_id=?",
            (channel_id,),
        ).fetchall()
        intervals = [(r["start_ts"], r["end_ts"]) for r in existing]
        from slack_cache_mcp.ingest.coverage import merge_coverage_interval

        merged = merge_coverage_interval(intervals, start_ts, end_ts)
        self._conn.execute("DELETE FROM coverage_ranges WHERE channel_id=?", (channel_id,))
        for s, e in merged:
            cont = 1 if contiguous_to_latest and s == merged[-1][0] and e == merged[-1][1] else 0
            self._conn.execute(
                """
                INSERT INTO coverage_ranges(
                  channel_id, start_ts, end_ts, contiguous_to_latest, first_seen, last_seen
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (channel_id, s, e, cont, seen_at, seen_at),
            )
        self._conn.commit()

    def update_channel_status(
        self,
        channel_id: str,
        *,
        newest_ts: str | None,
        oldest_ts: str | None,
        captured_count: int,
        latest_ts_reported: str | None = None,
        unread_count: int | None = None,
        seen_at: str,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO channel_status(
              channel_id, latest_ts_reported, newest_captured_ts, oldest_captured_ts,
              captured_count, unread_count, last_window_seen, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(channel_id) DO UPDATE SET
              latest_ts_reported=COALESCE(excluded.latest_ts_reported, channel_status.latest_ts_reported),
              newest_captured_ts=excluded.newest_captured_ts,
              oldest_captured_ts=excluded.oldest_captured_ts,
              captured_count=excluded.captured_count,
              unread_count=COALESCE(excluded.unread_count, channel_status.unread_count),
              last_window_seen=excluded.last_window_seen,
              updated_at=excluded.updated_at
            """,
            (
                channel_id,
                latest_ts_reported,
                newest_ts,
                oldest_ts,
                captured_count,
                unread_count,
                seen_at,
                seen_at,
            ),
        )
        self._conn.commit()

    def count_messages(self, channel_id: str) -> int:
        row = self._conn.execute(
            f"SELECT COUNT(*) AS c FROM messages WHERE channel_id=? AND {_NOT_EDIT_ARTIFACT}",
            (channel_id,),
        ).fetchone()
        return int(row["c"]) if row else 0

    def list_edge_sighted_ts(self, channel_id: str, candidates: set[str]) -> set[str]:
        """Return subset of ``candidates`` with a *live* ``edge.*`` sighting.

        Excludes historical/deleted LevelDB provenance (``%historical%``) so stale
        Edge tombstones cannot block desktop suspected-deletion.
        """
        if not candidates:
            return set()
        out: set[str] = set()
        # Chunk IN lists for SQLite variable limits.
        items = list(candidates)
        for i in range(0, len(items), 400):
            chunk = items[i : i + 400]
            placeholders = ",".join("?" for _ in chunk)
            rows = self._conn.execute(
                f"""
                SELECT DISTINCT ts FROM message_sightings
                WHERE channel_id=?
                  AND source LIKE 'edge.%'
                  AND source NOT LIKE '%historical%'
                  AND ts IN ({placeholders})
                """,
                (channel_id, *chunk),
            ).fetchall()
            out.update(str(r["ts"]) for r in rows)
        return out

    def list_known_message_ts(
        self,
        channel_id: str,
        *,
        start_ts: str | None = None,
        end_ts: str | None = None,
    ) -> set[str]:
        """Return known message ts for a channel, optionally constrained to a window."""
        sql = "SELECT ts FROM messages WHERE channel_id=?"
        params: list[Any] = [channel_id]
        if start_ts is not None:
            sql += " AND ts_num >= ?"
            params.append(_ts_num(start_ts))
        if end_ts is not None:
            sql += " AND ts_num <= ?"
            params.append(_ts_num(end_ts))
        rows = self._conn.execute(sql, params).fetchall()
        return {r["ts"] for r in rows}

    def apply_suspected_deletions(
        self,
        channel_id: str,
        missing_ts: set[str],
        *,
        state_sha256: str,
        seen_at: str,
        threshold: int = 2,
    ) -> list[str]:
        """Increment streaks for missing ts; mark suspected when streak >= threshold.

        Returns list of ts newly marked suspected. Messages already ``deleted`` stay deleted.
        """
        marked: list[str] = []
        # Clear streaks for messages present again (handled by caller passing only missing)
        # Reset streaks for ts not in missing: done below via delete of others for this channel
        # that were not missing this generation.
        existing = self._conn.execute(
            "SELECT ts, streak FROM suspected_streaks WHERE channel_id=?",
            (channel_id,),
        ).fetchall()
        existing_map = {r["ts"]: r["streak"] for r in existing}

        # Drop streaks for ts that reappeared
        for ts in list(existing_map):
            if ts not in missing_ts:
                self._conn.execute(
                    "DELETE FROM suspected_streaks WHERE channel_id=? AND ts=?",
                    (channel_id, ts),
                )
                row = self._conn.execute(
                    "SELECT deleted_state FROM messages WHERE channel_id=? AND ts=?",
                    (channel_id, ts),
                ).fetchone()
                if row and row["deleted_state"] == "suspected":
                    self._conn.execute(
                        "UPDATE messages SET deleted_state='none' WHERE channel_id=? AND ts=?",
                        (channel_id, ts),
                    )

        for ts in missing_ts:
            streak = int(existing_map.get(ts, 0)) + 1
            self._conn.execute(
                """
                INSERT INTO suspected_streaks(channel_id, ts, streak, last_state_sha256, last_seen)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(channel_id, ts) DO UPDATE SET
                  streak=excluded.streak,
                  last_state_sha256=excluded.last_state_sha256,
                  last_seen=excluded.last_seen
                """,
                (channel_id, ts, streak, state_sha256, seen_at),
            )
            if streak >= threshold:
                row = self._conn.execute(
                    "SELECT deleted_state, thread_ts FROM messages WHERE channel_id=? AND ts=?",
                    (channel_id, ts),
                ).fetchone()
                if row and row["deleted_state"] == "none":
                    self._conn.execute(
                        "UPDATE messages SET deleted_state='suspected' WHERE channel_id=? AND ts=?",
                        (channel_id, ts),
                    )
                    marked.append(ts)
                    # Drop message docs / refresh aggregates so deleted text
                    # cannot linger in thread/window ``doc_text``.
                    try:
                        from slack_cache_mcp.search.docs import SearchDocsBuilder

                        builder = SearchDocsBuilder(self)
                        builder.drop_message_doc(channel_id, ts)
                        thread_root = row["thread_ts"] or ts
                        builder.refresh_aggregates(
                            channel_id,
                            thread_root,
                            message_ts=ts,
                            previous_thread_ts=row["thread_ts"],
                        )
                        # Root deletion must clear parent previews on reply docs.
                        if thread_root == ts:
                            builder.refresh_reply_docs_after_parent_change(channel_id, ts)
                    except Exception:
                        pass
        self._conn.commit()
        return marked

    def upsert_workspace(
        self,
        ws: Workspace,
        hlc: str,
        seen_at: str,
        *,
        device_id: str | None = None,
        write_change_log: bool = True,
        hlc_lww: bool = True,
        commit: bool = True,
        incoming_field_hlcs: dict[str, str] | None = None,
        force_fields: bool = False,
        fill_nulls_only: bool = False,
        historical: bool = False,
    ) -> None:
        raw = json.dumps(ws.raw, ensure_ascii=False)
        _ = hlc_lww  # always maintain per-field clocks
        existing = self._conn.execute(
            "SELECT * FROM workspaces WHERE workspace_key=?",
            (ws.workspace_key,),
        ).fetchone()
        if existing is None:
            field_hlcs: dict[str, str] = {}
            for key, val in (
                ("team_id", ws.team_id),
                ("enterprise_id", ws.enterprise_id),
                ("name", ws.name),
                ("domain", ws.domain),
                ("self_user_id", ws.self_user_id),
            ):
                if val is None:
                    continue
                if incoming_field_hlcs is not None:
                    field_hlcs[key] = incoming_field_hlcs.get(key, _UNKNOWN_FIELD_HLC)
                elif fill_nulls_only:
                    field_hlcs[key] = _UNKNOWN_FIELD_HLC
                else:
                    field_hlcs[key] = hlc
            if incoming_field_hlcs and incoming_field_hlcs.get(_REPAIR_HLC_KEY):
                field_hlcs[_REPAIR_HLC_KEY] = incoming_field_hlcs[_REPAIR_HLC_KEY]
            self._conn.execute(
                """
                INSERT INTO workspaces(
                  workspace_key, team_id, enterprise_id, name, domain, self_user_id,
                  self_is_guest, raw_json, first_seen, last_seen, updated_hlc,
                  field_hlcs_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ws.workspace_key,
                    ws.team_id,
                    ws.enterprise_id,
                    ws.name,
                    ws.domain,
                    ws.self_user_id,
                    1 if ws.self_is_guest else 0,
                    raw,
                    seen_at,
                    seen_at,
                    hlc,
                    _dump_field_hlcs(field_hlcs),
                ),
            )
        else:
            field_hlcs = _load_field_hlcs(existing["field_hlcs_json"])
            effective_fill_nulls = fill_nulls_only or (
                historical and not str(existing["updated_hlc"] or "").startswith("0-")
            )

            def _take(field: str, current: Any, incoming: Any) -> Any:
                if effective_fill_nulls:
                    if current is not None or incoming is None:
                        return current
                    field_hlcs[field] = _UNKNOWN_FIELD_HLC
                    return incoming
                if force_fields:
                    if incoming is None:
                        return current
                    incoming_clock = hlc
                    if incoming_field_hlcs is not None and incoming_field_hlcs.get(field):
                        incoming_clock = incoming_field_hlcs[field]
                    current_clock = field_hlcs.get(field)
                    if (
                        current is not None
                        and current_clock
                        and current_clock != _UNKNOWN_FIELD_HLC
                        and not _hlc_dominates(incoming_clock, current_clock)
                    ):
                        return current
                    forced = (
                        incoming_field_hlcs.get(field) if incoming_field_hlcs is not None else None
                    )
                    if not forced:
                        if current is not None:
                            cur_clock = field_hlcs.get(field)
                            if cur_clock in (None, _UNKNOWN_FIELD_HLC):
                                if str(incoming) > str(current):
                                    field_hlcs[field] = _UNKNOWN_FIELD_HLC
                                    return incoming
                            return current
                        field_hlcs[field] = _UNKNOWN_FIELD_HLC
                        return incoming
                    field_hlcs[field] = forced
                    return incoming
                if incoming_field_hlcs is not None:
                    clock_in: str | None = incoming_field_hlcs.get(field)
                    replace_unknown = False
                else:
                    clock_in = hlc
                    replace_unknown = True
                value, clock = _merge_sparse_field(
                    current,
                    field_hlcs.get(field),
                    incoming,
                    clock_in,
                    replace_unknown=replace_unknown,
                )
                if clock:
                    field_hlcs[field] = clock
                else:
                    field_hlcs.pop(field, None)
                return value

            team_id = _take("team_id", existing["team_id"], ws.team_id)
            enterprise_id = _take("enterprise_id", existing["enterprise_id"], ws.enterprise_id)
            name = _take("name", existing["name"], ws.name)
            domain = _take("domain", existing["domain"], ws.domain)
            self_user_id = _take("self_user_id", existing["self_user_id"], ws.self_user_id)
            if force_fields and not effective_fill_nulls and incoming_field_hlcs:
                repair_hlc = incoming_field_hlcs.get(_REPAIR_HLC_KEY)
                if repair_hlc:
                    field_hlcs[_REPAIR_HLC_KEY] = repair_hlc
            row_wins = (
                False
                if effective_fill_nulls
                else _hlc_dominates(hlc, existing["updated_hlc"])
            )
            self_is_guest = (
                (1 if ws.self_is_guest else 0) if row_wins else existing["self_is_guest"]
            )
            raw_json = raw if row_wins else existing["raw_json"]
            updated_hlc = hlc if row_wins else existing["updated_hlc"]
            self._conn.execute(
                """
                UPDATE workspaces SET
                  team_id=?, enterprise_id=?, name=?, domain=?, self_user_id=?,
                  self_is_guest=?, raw_json=?, last_seen=MAX(last_seen, ?),
                  updated_hlc=?, field_hlcs_json=?
                WHERE workspace_key=?
                """,
                (
                    team_id,
                    enterprise_id,
                    name,
                    domain,
                    self_user_id,
                    self_is_guest,
                    raw_json,
                    seen_at,
                    updated_hlc,
                    _dump_field_hlcs(field_hlcs),
                    ws.workspace_key,
                ),
            )
        if write_change_log and device_id:
            # Emit the merged stored row + its field clocks (not the possibly-losing
            # incoming observation), so peers cannot accept a rejected value@winning clock.
            stored = self._conn.execute(
                "SELECT * FROM workspaces WHERE workspace_key=?",
                (ws.workspace_key,),
            ).fetchone()
            if stored is not None:
                self.append_entity_change(
                    hlc=str(stored["updated_hlc"] or hlc),
                    device_id=device_id,
                    entity="workspace",
                    entity_key=ws.workspace_key,
                    payload={
                        "workspace_key": stored["workspace_key"],
                        "team_id": stored["team_id"],
                        "enterprise_id": stored["enterprise_id"],
                        "name": stored["name"],
                        "domain": stored["domain"],
                        "self_user_id": stored["self_user_id"],
                        "self_is_guest": bool(stored["self_is_guest"]),
                        "raw": json.loads(stored["raw_json"] or "{}"),
                        "first_seen": stored["first_seen"],
                        "last_seen": stored["last_seen"],
                        "field_hlcs": {
                            k: v
                            for k, v in _load_field_hlcs(stored["field_hlcs_json"]).items()
                            if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
                        },
                        "clock_epoch": self.directory_clock_epoch(),
                    },
                )
        if commit:
            self._conn.commit()

    def upsert_channel(
        self,
        ch: Channel,
        hlc: str,
        seen_at: str,
        *,
        device_id: str | None = None,
        write_change_log: bool = True,
        hlc_lww: bool = True,
        commit: bool = True,
        incoming_field_hlcs: dict[str, str] | None = None,
        force_fields: bool = False,
        fill_nulls_only: bool = False,
        associate_workspace: bool = True,
        historical: bool = False,
    ) -> None:
        # Redux stub placeholders must never create/overwrite directory rows or
        # channel_workspaces associations (defense in depth vs extract filter).
        if ch.raw.get("isNonExistent") or ch.raw.get("is_non_existent"):
            return
        raw = json.dumps(ch.raw, ensure_ascii=False)
        if hlc_lww:
            existing = self._conn.execute(
                "SELECT * FROM channels WHERE channel_id=?",
                (ch.channel_id,),
            ).fetchone()
            if existing is None:
                if incoming_field_hlcs is not None:
                    field_hlcs = {
                        "workspace_key": incoming_field_hlcs.get(
                            "workspace_key", _UNKNOWN_FIELD_HLC
                        )
                    }
                elif fill_nulls_only:
                    field_hlcs = {"workspace_key": _UNKNOWN_FIELD_HLC}
                else:
                    field_hlcs = {"workspace_key": hlc}
                for key, val in (
                    ("name", ch.name),
                    ("topic", ch.topic),
                    ("purpose", ch.purpose),
                    ("im_user_id", ch.im_user_id),
                    ("context_team_id", ch.context_team_id),
                ):
                    if val is None:
                        continue
                    if incoming_field_hlcs is not None:
                        field_hlcs[key] = incoming_field_hlcs.get(key, _UNKNOWN_FIELD_HLC)
                    elif fill_nulls_only:
                        field_hlcs[key] = _UNKNOWN_FIELD_HLC
                    else:
                        field_hlcs[key] = hlc
                if incoming_field_hlcs and incoming_field_hlcs.get(_REPAIR_HLC_KEY):
                    field_hlcs[_REPAIR_HLC_KEY] = incoming_field_hlcs[_REPAIR_HLC_KEY]
                self._conn.execute(
                    """
                    INSERT INTO channels(
                      channel_id, workspace_key, context_team_id, name, kind,
                      is_ext_shared, is_archived, is_member, topic, purpose, im_user_id,
                      raw_json, first_seen, last_seen, updated_hlc, field_hlcs_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        ch.channel_id,
                        ch.workspace_key,
                        ch.context_team_id,
                        ch.name,
                        ch.kind,
                        1 if ch.is_ext_shared else 0,
                        1 if ch.is_archived else 0,
                        1 if ch.is_member else 0,
                        ch.topic,
                        ch.purpose,
                        ch.im_user_id,
                        raw,
                        seen_at,
                        seen_at,
                        hlc,
                        _dump_field_hlcs(field_hlcs),
                    ),
                )
            else:
                field_hlcs = _load_field_hlcs(existing["field_hlcs_json"])
                effective_fill_nulls = fill_nulls_only or (
                    historical and not str(existing["updated_hlc"] or "").startswith("0-")
                )

                def _take(field: str, current: Any, incoming: Any) -> Any:
                    if effective_fill_nulls:
                        if current is not None or incoming is None:
                            return current
                        field_hlcs[field] = _UNKNOWN_FIELD_HLC
                        return incoming
                    if force_fields:
                        if incoming is None:
                            return current
                        # Compare the incoming field's own clock (not only row HLC).
                        incoming_clock = hlc
                        if incoming_field_hlcs is not None and incoming_field_hlcs.get(field):
                            incoming_clock = incoming_field_hlcs[field]
                        current_clock = field_hlcs.get(field)
                        if (
                            current is not None
                            and current_clock
                            and current_clock != _UNKNOWN_FIELD_HLC
                            and not _hlc_dominates(incoming_clock, current_clock)
                        ):
                            return current
                        forced = (
                            incoming_field_hlcs.get(field)
                            if incoming_field_hlcs is not None
                            else None
                        )
                        if not forced:
                            # Missing provenance: do not mint row-HLC authority.
                            if current is not None:
                                cur_clock = field_hlcs.get(field)
                                if cur_clock in (None, _UNKNOWN_FIELD_HLC):
                                    # Both unknown: deterministic value LWW.
                                    if str(incoming) > str(current):
                                        field_hlcs[field] = _UNKNOWN_FIELD_HLC
                                        return incoming
                                return current
                            field_hlcs[field] = _UNKNOWN_FIELD_HLC
                            return incoming
                        field_hlcs[field] = forced
                        return incoming
                    if incoming_field_hlcs is not None:
                        clock_in: str | None = incoming_field_hlcs.get(field)
                        replace_unknown = False
                    else:
                        clock_in = hlc
                        replace_unknown = True
                    value, clock = _merge_sparse_field(
                        current,
                        field_hlcs.get(field),
                        incoming,
                        clock_in,
                        replace_unknown=replace_unknown,
                    )
                    if clock:
                        field_hlcs[field] = clock
                    else:
                        field_hlcs.pop(field, None)
                    return value

                # workspace_key is required; still LWW by its own field clock so
                # opposite delivery orders converge.
                workspace_key = _take("workspace_key", existing["workspace_key"], ch.workspace_key)
                name = _take("name", existing["name"], ch.name)
                topic = _take("topic", existing["topic"], ch.topic)
                purpose = _take("purpose", existing["purpose"], ch.purpose)
                im_user_id = _take("im_user_id", existing["im_user_id"], ch.im_user_id)
                context_team_id = _take(
                    "context_team_id", existing["context_team_id"], ch.context_team_id
                )
                if force_fields and not effective_fill_nulls and incoming_field_hlcs:
                    repair_hlc = incoming_field_hlcs.get(_REPAIR_HLC_KEY)
                    if repair_hlc:
                        field_hlcs[_REPAIR_HLC_KEY] = repair_hlc
                # Normal LWW for kind/raw/flags. force_fields may only override when the
                # stored raw is still an isNonExistent stub (do not rewind newer real rows).
                row_wins = (
                    False
                    if effective_fill_nulls
                    else _hlc_dominates(hlc, existing["updated_hlc"])
                )
                if force_fields and not effective_fill_nulls and not row_wins:
                    try:
                        existing_raw = json.loads(existing["raw_json"] or "{}")
                    except json.JSONDecodeError:
                        existing_raw = {}
                    if isinstance(existing_raw, dict) and (
                        existing_raw.get("isNonExistent") or existing_raw.get("is_non_existent")
                    ):
                        row_wins = True
                kind = ch.kind if row_wins else existing["kind"]
                is_ext_shared = (
                    (1 if ch.is_ext_shared else 0) if row_wins else existing["is_ext_shared"]
                )
                is_archived = (1 if ch.is_archived else 0) if row_wins else existing["is_archived"]
                is_member = (1 if ch.is_member else 0) if row_wins else existing["is_member"]
                raw_json = raw if row_wins else existing["raw_json"]
                updated_hlc = hlc if row_wins else existing["updated_hlc"]
                self._conn.execute(
                    """
                    UPDATE channels SET
                      workspace_key=?, context_team_id=?, name=?, kind=?,
                      is_ext_shared=?, is_archived=?, is_member=?,
                      topic=?, purpose=?, im_user_id=?, raw_json=?,
                      last_seen=MAX(last_seen, ?), updated_hlc=?, field_hlcs_json=?
                    WHERE channel_id=?
                    """,
                    (
                        workspace_key,
                        context_team_id,
                        name,
                        kind,
                        is_ext_shared,
                        is_archived,
                        is_member,
                        topic,
                        purpose,
                        im_user_id,
                        raw_json,
                        seen_at,
                        updated_hlc,
                        _dump_field_hlcs(field_hlcs),
                        ch.channel_id,
                    ),
                )
            if associate_workspace:
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO channel_workspaces(channel_id, workspace_key)
                    VALUES (?, ?)
                    """,
                    (ch.channel_id, ch.workspace_key),
                )
            if ch.name:
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO channel_aliases(channel_id, name, first_seen)
                    VALUES (?, ?, ?)
                    """,
                    (ch.channel_id, ch.name, seen_at),
                )
            if write_change_log and device_id:
                stored = self._conn.execute(
                    "SELECT * FROM channels WHERE channel_id=?",
                    (ch.channel_id,),
                ).fetchone()
                if stored is not None:
                    ws_keys = [
                        row["workspace_key"]
                        for row in self._conn.execute(
                            "SELECT workspace_key FROM channel_workspaces WHERE channel_id=?",
                            (ch.channel_id,),
                        ).fetchall()
                    ]
                    aliases = [
                        {"name": row["name"], "first_seen": row["first_seen"]}
                        for row in self._conn.execute(
                            "SELECT name, first_seen FROM channel_aliases WHERE channel_id=?",
                            (ch.channel_id,),
                        ).fetchall()
                    ]
                    self.append_entity_change(
                        hlc=str(stored["updated_hlc"] or hlc),
                        device_id=device_id,
                        entity="channel",
                        entity_key=ch.channel_id,
                        payload={
                            "channel_id": stored["channel_id"],
                            "workspace_key": stored["workspace_key"],
                            "observed_workspace_key": ch.workspace_key,
                            "workspace_keys": ws_keys,
                            "aliases": [a["name"] for a in aliases],
                            "alias_records": aliases,
                            "context_team_id": stored["context_team_id"],
                            "name": stored["name"],
                            "kind": stored["kind"],
                            "is_ext_shared": bool(stored["is_ext_shared"]),
                            "is_archived": bool(stored["is_archived"]),
                            "is_member": bool(stored["is_member"]),
                            "topic": stored["topic"],
                            "purpose": stored["purpose"],
                            "im_user_id": stored["im_user_id"],
                            "raw": json.loads(stored["raw_json"] or "{}"),
                            "first_seen": stored["first_seen"],
                            "last_seen": stored["last_seen"],
                            "field_hlcs": {
                                k: v
                                for k, v in _load_field_hlcs(stored["field_hlcs_json"]).items()
                                if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
                            },
                            "clock_epoch": self.directory_clock_epoch(),
                        },
                    )
            if commit:
                self._conn.commit()
            return
        self._conn.execute(
            """
            INSERT INTO channels(
              channel_id, workspace_key, context_team_id, name, kind,
              is_ext_shared, is_archived, is_member, topic, purpose, im_user_id,
              raw_json, first_seen, last_seen, updated_hlc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(channel_id) DO UPDATE SET
              workspace_key=excluded.workspace_key,
              name=COALESCE(excluded.name, channels.name),
              kind=excluded.kind,
              is_ext_shared=excluded.is_ext_shared,
              is_archived=excluded.is_archived,
              is_member=excluded.is_member,
              topic=COALESCE(excluded.topic, channels.topic),
              purpose=COALESCE(excluded.purpose, channels.purpose),
              raw_json=excluded.raw_json,
              last_seen=excluded.last_seen,
              updated_hlc=excluded.updated_hlc
            """,
            (
                ch.channel_id,
                ch.workspace_key,
                ch.context_team_id,
                ch.name,
                ch.kind,
                1 if ch.is_ext_shared else 0,
                1 if ch.is_archived else 0,
                1 if ch.is_member else 0,
                ch.topic,
                ch.purpose,
                ch.im_user_id,
                raw,
                seen_at,
                seen_at,
                hlc,
            ),
        )
        if associate_workspace:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO channel_workspaces(channel_id, workspace_key)
                VALUES (?, ?)
                """,
                (ch.channel_id, ch.workspace_key),
            )
        if ch.name:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO channel_aliases(channel_id, name, first_seen)
                VALUES (?, ?, ?)
                """,
                (ch.channel_id, ch.name, seen_at),
            )
        if write_change_log and device_id:
            self.append_entity_change(
                hlc=hlc,
                device_id=device_id,
                entity="channel",
                entity_key=ch.channel_id,
                payload={
                    "channel_id": ch.channel_id,
                    "workspace_key": ch.workspace_key,
                    "observed_workspace_key": ch.workspace_key,
                    "context_team_id": ch.context_team_id,
                    "name": ch.name,
                    "kind": ch.kind,
                    "is_ext_shared": ch.is_ext_shared,
                    "is_archived": ch.is_archived,
                    "is_member": ch.is_member,
                    "topic": ch.topic,
                    "purpose": ch.purpose,
                    "im_user_id": ch.im_user_id,
                    "raw": ch.raw,
                    "first_seen": seen_at,
                    "last_seen": seen_at,
                },
            )
        if commit:
            self._conn.commit()

    def upsert_user(
        self,
        user: User,
        hlc: str,
        seen_at: str,
        *,
        device_id: str | None = None,
        write_change_log: bool = True,
        hlc_lww: bool = True,
        commit: bool = True,
        workspace_keys: list[str] | None = None,
        incoming_field_hlcs: dict[str, str] | None = None,
        force_fields: bool = False,
        fill_nulls_only: bool = False,
        historical: bool = False,
    ) -> None:
        raw = json.dumps(user.raw, ensure_ascii=False)
        assoc_keys = list(workspace_keys or [])
        if user.workspace_key and user.workspace_key not in assoc_keys:
            assoc_keys.append(user.workspace_key)
        if hlc_lww:
            existing = self._conn.execute(
                "SELECT * FROM users WHERE user_id=?",
                (user.user_id,),
            ).fetchone()
            if existing is None:
                field_hlcs = {}
                for key, val in (
                    ("name", user.name),
                    ("real_name", user.real_name),
                    ("display_name", user.display_name),
                    ("title", user.title),
                    ("tz", user.tz),
                    ("team_id", user.team_id),
                ):
                    if val is None:
                        continue
                    if incoming_field_hlcs is not None:
                        field_hlcs[key] = incoming_field_hlcs.get(key, _UNKNOWN_FIELD_HLC)
                    elif fill_nulls_only:
                        field_hlcs[key] = _UNKNOWN_FIELD_HLC
                    else:
                        field_hlcs[key] = hlc
                if incoming_field_hlcs and incoming_field_hlcs.get(_REPAIR_HLC_KEY):
                    field_hlcs[_REPAIR_HLC_KEY] = incoming_field_hlcs[_REPAIR_HLC_KEY]
                self._conn.execute(
                    """
                    INSERT INTO users(
                      user_id, team_id, name, real_name, display_name, title, email,
                      is_bot, is_deleted, is_restricted, is_ultra_restricted, is_external,
                      tz, raw_json, first_seen, last_seen, updated_hlc, field_hlcs_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        user.user_id,
                        user.team_id,
                        user.name,
                        user.real_name,
                        user.display_name,
                        user.title,
                        None,
                        1 if user.is_bot else 0,
                        1 if user.is_deleted else 0,
                        1 if user.is_restricted else 0,
                        1 if user.is_ultra_restricted else 0,
                        1 if user.is_external else 0,
                        user.tz,
                        raw,
                        seen_at,
                        seen_at,
                        hlc,
                        _dump_field_hlcs(field_hlcs),
                    ),
                )
            else:
                field_hlcs = _load_field_hlcs(existing["field_hlcs_json"])
                effective_fill_nulls = fill_nulls_only or (
                    historical and not str(existing["updated_hlc"] or "").startswith("0-")
                )

                def _take(field: str, current: Any, incoming: Any) -> Any:
                    if effective_fill_nulls:
                        if current is not None or incoming is None:
                            return current
                        field_hlcs[field] = _UNKNOWN_FIELD_HLC
                        return incoming
                    if force_fields:
                        if incoming is None:
                            return current
                        # Compare the incoming field's own clock (not only row HLC).
                        incoming_clock = hlc
                        if incoming_field_hlcs is not None and incoming_field_hlcs.get(field):
                            incoming_clock = incoming_field_hlcs[field]
                        current_clock = field_hlcs.get(field)
                        if (
                            current is not None
                            and current_clock
                            and current_clock != _UNKNOWN_FIELD_HLC
                            and not _hlc_dominates(incoming_clock, current_clock)
                        ):
                            return current
                        forced = (
                            incoming_field_hlcs.get(field)
                            if incoming_field_hlcs is not None
                            else None
                        )
                        if not forced:
                            # Missing provenance: do not mint row-HLC authority.
                            if current is not None:
                                cur_clock = field_hlcs.get(field)
                                if cur_clock in (None, _UNKNOWN_FIELD_HLC):
                                    # Both unknown: deterministic value LWW.
                                    if str(incoming) > str(current):
                                        field_hlcs[field] = _UNKNOWN_FIELD_HLC
                                        return incoming
                                return current
                            field_hlcs[field] = _UNKNOWN_FIELD_HLC
                            return incoming
                        field_hlcs[field] = forced
                        return incoming
                    if incoming_field_hlcs is not None:
                        clock_in: str | None = incoming_field_hlcs.get(field)
                        replace_unknown = False
                    else:
                        clock_in = hlc
                        replace_unknown = True
                    value, clock = _merge_sparse_field(
                        current,
                        field_hlcs.get(field),
                        incoming,
                        clock_in,
                        replace_unknown=replace_unknown,
                    )
                    if clock:
                        field_hlcs[field] = clock
                    else:
                        field_hlcs.pop(field, None)
                    return value

                name = _take("name", existing["name"], user.name)
                real_name = _take("real_name", existing["real_name"], user.real_name)
                display_name = _take("display_name", existing["display_name"], user.display_name)
                title = _take("title", existing["title"], user.title)
                tz = _take("tz", existing["tz"], user.tz)
                team_id = _take("team_id", existing["team_id"], user.team_id)
                if force_fields and not effective_fill_nulls and incoming_field_hlcs:
                    repair_hlc = incoming_field_hlcs.get(_REPAIR_HLC_KEY)
                    if repair_hlc:
                        field_hlcs[_REPAIR_HLC_KEY] = repair_hlc
                row_wins = (
                    False
                    if effective_fill_nulls
                    else _hlc_dominates(hlc, existing["updated_hlc"])
                )
                flags = {
                    "is_bot": (1 if user.is_bot else 0) if row_wins else existing["is_bot"],
                    "is_deleted": (
                        (1 if user.is_deleted else 0) if row_wins else existing["is_deleted"]
                    ),
                    "is_restricted": (
                        (1 if user.is_restricted else 0) if row_wins else existing["is_restricted"]
                    ),
                    "is_ultra_restricted": (
                        (1 if user.is_ultra_restricted else 0)
                        if row_wins
                        else existing["is_ultra_restricted"]
                    ),
                    "is_external": (
                        (1 if user.is_external else 0) if row_wins else existing["is_external"]
                    ),
                }
                raw_json = raw if row_wins else existing["raw_json"]
                updated_hlc = hlc if row_wins else existing["updated_hlc"]
                self._conn.execute(
                    """
                    UPDATE users SET
                      team_id=?, name=?, real_name=?, display_name=?, title=?,
                      is_bot=?, is_deleted=?, is_restricted=?, is_ultra_restricted=?,
                      is_external=?, tz=?, raw_json=?, last_seen=MAX(last_seen, ?),
                      updated_hlc=?, field_hlcs_json=?
                    WHERE user_id=?
                    """,
                    (
                        team_id,
                        name,
                        real_name,
                        display_name,
                        title,
                        flags["is_bot"],
                        flags["is_deleted"],
                        flags["is_restricted"],
                        flags["is_ultra_restricted"],
                        flags["is_external"],
                        tz,
                        raw_json,
                        seen_at,
                        updated_hlc,
                        _dump_field_hlcs(field_hlcs),
                        user.user_id,
                    ),
                )
            for wk in assoc_keys:
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO user_workspaces(user_id, workspace_key)
                    VALUES (?, ?)
                    """,
                    (user.user_id, wk),
                )
            if write_change_log and device_id:
                stored = self._conn.execute(
                    "SELECT * FROM users WHERE user_id=?",
                    (user.user_id,),
                ).fetchone()
                ws_stored = [
                    row["workspace_key"]
                    for row in self._conn.execute(
                        "SELECT workspace_key FROM user_workspaces WHERE user_id=?",
                        (user.user_id,),
                    ).fetchall()
                ]
                if stored is not None:
                    self.append_entity_change(
                        hlc=str(stored["updated_hlc"] or hlc),
                        device_id=device_id,
                        entity="user",
                        entity_key=user.user_id,
                        payload={
                            "user_id": stored["user_id"],
                            "team_id": stored["team_id"],
                            "name": stored["name"],
                            "real_name": stored["real_name"],
                            "display_name": stored["display_name"],
                            "title": stored["title"],
                            "email": None,
                            "is_bot": bool(stored["is_bot"]),
                            "is_deleted": bool(stored["is_deleted"]),
                            "is_restricted": bool(stored["is_restricted"]),
                            "is_ultra_restricted": bool(stored["is_ultra_restricted"]),
                            "is_external": bool(stored["is_external"]),
                            "tz": stored["tz"],
                            "raw": json.loads(stored["raw_json"] or "{}"),
                            "workspace_key": ws_stored[0] if ws_stored else None,
                            "workspace_keys": ws_stored,
                            "first_seen": stored["first_seen"],
                            "last_seen": stored["last_seen"],
                            "field_hlcs": {
                                k: v
                                for k, v in _load_field_hlcs(stored["field_hlcs_json"]).items()
                                if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
                            },
                            "clock_epoch": self.directory_clock_epoch(),
                        },
                    )
            if commit:
                self._conn.commit()
            return
        self._conn.execute(
            """
            INSERT INTO users(
              user_id, team_id, name, real_name, display_name, title, email,
              is_bot, is_deleted, is_restricted, is_ultra_restricted, is_external,
              tz, raw_json, first_seen, last_seen, updated_hlc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
              name=COALESCE(excluded.name, users.name),
              real_name=COALESCE(excluded.real_name, users.real_name),
              display_name=COALESCE(excluded.display_name, users.display_name),
              title=COALESCE(excluded.title, users.title),
              is_bot=excluded.is_bot,
              is_deleted=excluded.is_deleted,
              is_restricted=excluded.is_restricted,
              is_ultra_restricted=excluded.is_ultra_restricted,
              is_external=excluded.is_external,
              raw_json=excluded.raw_json,
              last_seen=excluded.last_seen,
              updated_hlc=excluded.updated_hlc
            """,
            (
                user.user_id,
                user.team_id,
                user.name,
                user.real_name,
                user.display_name,
                user.title,
                None,
                1 if user.is_bot else 0,
                1 if user.is_deleted else 0,
                1 if user.is_restricted else 0,
                1 if user.is_ultra_restricted else 0,
                1 if user.is_external else 0,
                user.tz,
                raw,
                seen_at,
                seen_at,
                hlc,
            ),
        )
        if user.workspace_key:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO user_workspaces(user_id, workspace_key)
                VALUES (?, ?)
                """,
                (user.user_id, user.workspace_key),
            )
        if write_change_log and device_id:
            self.append_entity_change(
                hlc=hlc,
                device_id=device_id,
                entity="user",
                entity_key=user.user_id,
                payload={
                    "user_id": user.user_id,
                    "team_id": user.team_id,
                    "name": user.name,
                    "real_name": user.real_name,
                    "display_name": user.display_name,
                    "title": user.title,
                    "email": None,
                    "is_bot": user.is_bot,
                    "is_deleted": user.is_deleted,
                    "is_restricted": user.is_restricted,
                    "is_ultra_restricted": user.is_ultra_restricted,
                    "is_external": user.is_external,
                    "tz": user.tz,
                    "raw": user.raw,
                    "workspace_key": user.workspace_key,
                    "first_seen": seen_at,
                    "last_seen": seen_at,
                },
            )
        if commit:
            self._conn.commit()

    def upsert_sighting_only(
        self,
        *,
        channel_id: str,
        ts: str,
        content_sha256: str,
        device_id: str,
        source: str,
        seen_at: str,
        snapshot_id: str,
        state_sha256: str,
        commit: bool = True,
        first_seen: str | None = None,
        bump_count: bool = True,
    ) -> None:
        first = first_seen or seen_at
        if snapshot_id:
            self._ensure_snapshot_for_sighting(snapshot_id, device_id)
        if bump_count:
            conflict_sql = """
              last_seen=MAX(message_sightings.last_seen, excluded.last_seen),
              first_seen=MIN(message_sightings.first_seen, excluded.first_seen),
              sightings=message_sightings.sightings + 1,
              last_snapshot_id=excluded.last_snapshot_id,
              last_state_sha256=excluded.last_state_sha256
            """
        else:
            conflict_sql = """
              last_seen=MAX(message_sightings.last_seen, excluded.last_seen),
              first_seen=MIN(message_sightings.first_seen, excluded.first_seen),
              last_snapshot_id=excluded.last_snapshot_id,
              last_state_sha256=excluded.last_state_sha256
            """
        self._conn.execute(
            f"""
            INSERT INTO message_sightings(
              channel_id, ts, content_sha256, device_id, source,
              first_seen, last_seen, sightings, first_snapshot_id, last_snapshot_id,
              last_state_sha256
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
            ON CONFLICT(channel_id, ts, content_sha256, device_id, source) DO UPDATE SET
              {conflict_sql}
            """,
            (
                channel_id,
                ts,
                content_sha256,
                device_id,
                source,
                first,
                seen_at,
                snapshot_id,
                snapshot_id,
                state_sha256,
            ),
        )
        if commit:
            self._conn.commit()

    def merge_version_sighting_times(
        self,
        *,
        channel_id: str,
        ts: str,
        content_sha256: str,
        first_seen: str,
        last_seen: str,
        commit: bool = True,
        historical: bool = False,
    ) -> None:
        first_seen = _pad_bare_iso_z(first_seen)
        last_seen = _pad_bare_iso_z(last_seen)
        unknown = {"", "1970-01-01T00:00:00Z", _EPOCH_SEEN_AT}
        # Ignore unknown incoming bounds; also treat stored epoch as unknown.
        use_first = first_seen not in unknown
        use_last = last_seen not in unknown
        if not use_first and not use_last:
            return
        if use_first:
            self._conn.execute(
                """
                UPDATE message_versions SET
                  first_seen=CASE
                    WHEN first_seen IS NULL OR first_seen=''
                      OR first_seen IN ('1970-01-01T00:00:00Z', '1970-01-01T00:00:00.000000Z')
                      OR first_seen > ?
                    THEN ? ELSE first_seen END
                WHERE channel_id=? AND ts=? AND content_sha256=?
                """,
                (first_seen, first_seen, channel_id, ts, content_sha256),
            )
        if use_last:
            if historical:
                # Historical harvest must not inflate selection last_seen over
                # a live correction (R18 #3). Only fill empty/epoch.
                self._conn.execute(
                    """
                    UPDATE message_versions SET
                      last_seen=CASE
                        WHEN last_seen IS NULL OR last_seen=''
                          OR last_seen IN (
                            '1970-01-01T00:00:00Z', '1970-01-01T00:00:00.000000Z'
                          )
                        THEN ? ELSE last_seen END
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (last_seen, channel_id, ts, content_sha256),
                )
            else:
                self._conn.execute(
                    """
                    UPDATE message_versions SET
                      last_seen=CASE
                        WHEN last_seen IS NULL OR last_seen=''
                          OR last_seen IN (
                            '1970-01-01T00:00:00Z', '1970-01-01T00:00:00.000000Z'
                          )
                          OR last_seen < ?
                        THEN ? ELSE last_seen END
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (last_seen, last_seen, channel_id, ts, content_sha256),
                )
        if commit:
            self._conn.commit()

    def _persist_version_reply_users_in_raw(
        self,
        channel_id: str,
        ts: str,
        content_sha256: str,
        reply_users: list[str],
    ) -> None:
        """Keep raw_json.reply_users aligned with the accepted reply pair (R12 #6)."""
        row = self._conn.execute(
            """
            SELECT raw_json FROM message_versions
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (channel_id, ts, content_sha256),
        ).fetchone()
        if row is None:
            return
        try:
            raw_obj = json.loads(row["raw_json"] or "{}")
        except (TypeError, json.JSONDecodeError):
            raw_obj = {}
        if not isinstance(raw_obj, dict):
            raw_obj = {}
        raw_obj["reply_users"] = list(reply_users)
        self._conn.execute(
            """
            UPDATE message_versions SET raw_json=?
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (
                json.dumps(raw_obj, ensure_ascii=False),
                channel_id,
                ts,
                content_sha256,
            ),
        )

    def live_selection_last_seen(
        self, channel_id: str, ts: str, content_sha256: str
    ) -> str | None:
        """Trustworthy selection watermark for choose_current / corrective.

        Prefer non-historical sightings and the version row's last_seen (peer
        merges write MV without a sighting — R12 #7). Never let a refreshed
        historical harvest MAX dominate when a live/MV stamp exists (R11 #2);
        historical-only versions use the stable MV watermark (R12 #5).
        """
        live_row = self._conn.execute(
            """
            SELECT MAX(last_seen) AS ls FROM message_sightings
            WHERE channel_id=? AND ts=? AND content_sha256=?
              AND source NOT LIKE '%historical%'
            """,
            (channel_id, ts, content_sha256),
        ).fetchone()
        live = str(live_row["ls"]) if live_row is not None and live_row["ls"] else ""
        hist_row = self._conn.execute(
            """
            SELECT MAX(last_seen) AS ls FROM message_sightings
            WHERE channel_id=? AND ts=? AND content_sha256=?
              AND source LIKE '%historical%'
            """,
            (channel_id, ts, content_sha256),
        ).fetchone()
        hist_max = (
            str(hist_row["ls"]) if hist_row is not None and hist_row["ls"] else ""
        )
        mv_row = self._conn.execute(
            """
            SELECT last_seen FROM message_versions
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (channel_id, ts, content_sha256),
        ).fetchone()
        mv_ls = str(mv_row["last_seen"] or "") if mv_row is not None else ""
        candidates: list[str] = []
        if live:
            candidates.append(live)
        if mv_ls:
            # Drop MV when it is not attested by a live sighting and sits above
            # the live watermark while historical sightings exist. Matching only
            # the current hist max fails after re-harvest overwrites that stamp
            # (R15 #2 / R20 #4).
            live_hit = self._conn.execute(
                """
                SELECT 1 FROM message_sightings
                WHERE channel_id=? AND ts=? AND content_sha256=?
                  AND source NOT LIKE '%historical%' AND last_seen=?
                LIMIT 1
                """,
                (channel_id, ts, content_sha256, mv_ls),
            ).fetchone()
            inflated = bool(
                hist_max
                and live_hit is None
                and (not live or mv_ls > live)
            )
            if not inflated:
                candidates.append(mv_ls)
        if candidates:
            return max(candidates)
        # Historical-only with empty/inflated MV: first harvest first_seen.
        hist_first = self._conn.execute(
            """
            SELECT MIN(first_seen) AS fs FROM message_sightings
            WHERE channel_id=? AND ts=? AND content_sha256=?
              AND source LIKE '%historical%'
            """,
            (channel_id, ts, content_sha256),
        ).fetchone()
        if hist_first is not None and hist_first["fs"]:
            return str(hist_first["fs"])
        return None

    def reconcile_version_times_from_sightings(
        self,
        *,
        channel_id: str,
        ts: str,
        content_sha256: str,
        commit: bool = True,
    ) -> None:
        """After a version arrives, pull bounds from any earlier sighting rows."""
        first_row = self._conn.execute(
            """
            SELECT MIN(first_seen) AS first_seen
            FROM message_sightings
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (channel_id, ts, content_sha256),
        ).fetchone()
        # Prefer live last_seen so historical harvests cannot inflate selection.
        live_only = self._conn.execute(
            """
            SELECT MAX(last_seen) AS ls FROM message_sightings
            WHERE channel_id=? AND ts=? AND content_sha256=?
              AND source NOT LIKE '%historical%'
            """,
            (channel_id, ts, content_sha256),
        ).fetchone()
        live_ls = str(live_only["ls"]) if live_only is not None and live_only["ls"] else ""
        last_seen = live_ls or self.live_selection_last_seen(
            channel_id, ts, content_sha256
        )
        if not last_seen:
            return
        first_seen = str(
            (first_row["first_seen"] if first_row else None) or last_seen
        )
        self.merge_version_sighting_times(
            channel_id=channel_id,
            ts=ts,
            content_sha256=content_sha256,
            first_seen=first_seen,
            last_seen=last_seen,
            commit=False,
        )
        # Clamp only when MV.last_seen is exactly a historical harvest stamp
        # above the live watermark — never undo a live peer/payload advance
        # that has no matching historical sighting (R11 #2).
        if live_ls:
            hist_max_row = self._conn.execute(
                """
                SELECT MAX(last_seen) AS ls FROM message_sightings
                WHERE channel_id=? AND ts=? AND content_sha256=?
                  AND source LIKE '%historical%'
                """,
                (channel_id, ts, content_sha256),
            ).fetchone()
            hist_max = (
                str(hist_max_row["ls"])
                if hist_max_row is not None and hist_max_row["ls"]
                else ""
            )
            mv_row = self._conn.execute(
                """
                SELECT last_seen FROM message_versions
                WHERE channel_id=? AND ts=? AND content_sha256=?
                """,
                (channel_id, ts, content_sha256),
            ).fetchone()
            mv_ls = str(mv_row["last_seen"] or "") if mv_row is not None else ""
            if hist_max and mv_ls == hist_max and mv_ls > live_ls:
                self._conn.execute(
                    """
                    UPDATE message_versions SET last_seen=?
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (live_ls, channel_id, ts, content_sha256),
                )
        if commit:
            self._conn.commit()

    def max_sighting_last_seen(
        self, channel_id: str, ts: str, *, content_sha256: str | None = None
    ) -> str | None:
        """Latest non-epoch sighting ``last_seen`` for a message identity."""
        if content_sha256:
            row = self._conn.execute(
                """
                SELECT MAX(last_seen) AS last_seen FROM message_sightings
                WHERE channel_id=? AND ts=? AND content_sha256=?
                  AND last_seen IS NOT NULL AND last_seen!=''
                  AND last_seen!=?
                """,
                (channel_id, ts, content_sha256, _EPOCH_SEEN_AT),
            ).fetchone()
        else:
            row = self._conn.execute(
                """
                SELECT MAX(last_seen) AS last_seen FROM message_sightings
                WHERE channel_id=? AND ts=?
                  AND last_seen IS NOT NULL AND last_seen!=''
                  AND last_seen!=?
                """,
                (channel_id, ts, _EPOCH_SEEN_AT),
            ).fetchone()
        if row is None or not row["last_seen"]:
            return None
        return str(row["last_seen"])

    def _should_skip_raw_reply_observation(
        self,
        *,
        channel_id: str,
        thread_ts: str,
        reply_count: int | None,
        latest_reply: str | None,
        source: str,
    ) -> bool:
        """Return True when a raw (rc, tip) must not be stored or exported."""
        if reply_count is None:
            return False
        if source in _EXPLICIT_COUNT_SOURCES or str(source).startswith("derived."):
            return False
        thr = self._conn.execute(
            """
            SELECT replies_captured, coverage_state FROM threads
            WHERE channel_id=? AND thread_ts=?
            """,
            (channel_id, thread_ts),
        ).fetchone()
        coverage_state = str(thr["coverage_state"] or "") if thr else ""
        # Do not treat "higher count with newer tip" or "rc==captured" as
        # captured-floor leakage: genuine historical pairs such as (2,100)
        # after a later (3,200) must be kept. Floor / derived sources already
        # bypass this helper via the early return above (R6/R7).
        if not latest_reply:
            return False
        # Lag uses live (non-deleted) replies only.
        le_lr = self._conn.execute(
            """
            SELECT COUNT(*) AS c FROM messages
            WHERE channel_id=? AND thread_ts=?
              AND is_reply=1 AND COALESCE(is_edit_artifact,0)=0
              AND deleted_state='none'
              AND ts_num <= CAST(? AS REAL)
            """,
            (channel_id, thread_ts, latest_reply),
        ).fetchone()
        captured_le_lr = int(le_lr["c"] or 0) if le_lr else 0
        active_row = self._conn.execute(
            """
            SELECT COUNT(*) AS c FROM messages
            WHERE channel_id=? AND thread_ts=?
              AND is_reply=1 AND COALESCE(is_edit_artifact,0)=0
              AND deleted_state='none'
            """,
            (channel_id, thread_ts),
        ).fetchone()
        active_captured = int(active_row["c"] or 0) if active_row else 0
        # Under-coverage includes deleted archived replies so pre-deletion
        # history is not rejected when live count alone is lower (R4).
        all_le_lr = self._conn.execute(
            """
            SELECT COUNT(*) AS c FROM messages
            WHERE channel_id=? AND thread_ts=?
              AND is_reply=1 AND COALESCE(is_edit_artifact,0)=0
              AND ts_num <= CAST(? AS REAL)
            """,
            (channel_id, thread_ts, latest_reply),
        ).fetchone()
        inventory_le_lr = int(all_le_lr["c"] or 0) if all_le_lr else 0
        rc_i = int(reply_count)
        is_historical = "historical" in str(source or "")
        # Current complete coverage does not prove every older tip was archived —
        # zero inventory under ``latest_reply`` is ambiguous (deleted-before-archive
        # or delayed peer import) and must not reject the observation (R7 #4 / R22 #2).
        if captured_le_lr > 0 and rc_i < captured_le_lr:
            return True
        if (
            not is_historical
            and inventory_le_lr > 0
            and rc_i > inventory_le_lr
            and active_captured >= rc_i
            and coverage_state == "complete"
        ):
            return True
        return False

    def _upsert_thread_reply_observation(
        self,
        *,
        channel_id: str,
        thread_ts: str,
        seen_at: str,
        reply_count: int | None,
        latest_reply: str | None,
        reply_users: list[str] | None,
        source: str,
        hlc: str,
        subscribed: int | None = None,
    ) -> None:
        """Upsert threads meta + observation history; re-resolve reported from observations."""
        # Skip undated (epoch-sentinel) observations from sync without times —
        # they would collide on PK and corrupt reply_count_observed_at.
        norm_users_json = json.dumps(reply_users) if reply_users else None
        norm_rc = reply_count
        if norm_rc == 0 and _reply_count_is_unknown(
            0,
            thread_ts=thread_ts,
            latest_reply=latest_reply,
            reply_users_json=norm_users_json,
        ):
            norm_rc = None
        skip_obs = False
        if (
            norm_rc is not None or latest_reply is not None or norm_users_json is not None
        ) and not _is_epoch_seen_at(seen_at):
            # Validate before tip merge so a rejected lag tip cannot advance
            # threads.last_reply_ts (issue #25 Copilot R4).
            skip_obs = self._should_skip_raw_reply_observation(
                channel_id=channel_id,
                thread_ts=thread_ts,
                reply_count=norm_rc,
                latest_reply=latest_reply,
                source=source,
            )
        tip_for_threads = None if skip_obs else latest_reply
        # Ensure row exists; last_reply_ts keeps MAX of accepted tips only.
        self._conn.execute(
            """
            INSERT INTO threads(
              channel_id, thread_ts, reply_count_reported, replies_captured,
              subscribed, last_reply_ts, updated_hlc, coverage_state,
              reply_count_observed_at, reply_count_last_seen,
              reply_count_reported_source, count_source, reply_users_json
            ) VALUES (?, ?, NULL, 0, ?, ?, ?, 'no_replies', NULL, NULL, NULL, NULL, NULL)
            ON CONFLICT(channel_id, thread_ts) DO UPDATE SET
              subscribed=COALESCE(excluded.subscribed, threads.subscribed),
              last_reply_ts=CASE
                WHEN excluded.last_reply_ts IS NULL OR excluded.last_reply_ts = ''
                THEN threads.last_reply_ts
                WHEN threads.last_reply_ts IS NULL OR threads.last_reply_ts = ''
                THEN excluded.last_reply_ts
                WHEN CAST(excluded.last_reply_ts AS REAL)
                     > CAST(threads.last_reply_ts AS REAL)
                THEN excluded.last_reply_ts
                ELSE threads.last_reply_ts
              END,
              updated_hlc=excluded.updated_hlc
            """,
            (channel_id, thread_ts, subscribed, tip_for_threads, hlc),
        )
        if (
            norm_rc is not None or latest_reply is not None or norm_users_json is not None
        ) and not _is_epoch_seen_at(seen_at):
            if not skip_obs:
                # derived.* and explicit floor sources may MAX-merge; raw Slack
                # sources must never frankenstein distinct signatures.
                max_merge = str(source).startswith("derived.") or source in _EXPLICIT_COUNT_SOURCES
                self._coalesce_or_insert_thread_observation(
                    channel_id=channel_id,
                    thread_ts=thread_ts,
                    reply_count=norm_rc,
                    latest_reply=latest_reply,
                    reply_users_json=norm_users_json,
                    observed_at=seen_at,
                    source=source,
                    max_merge_on_conflict=max_merge,
                )
            self._reresolve_thread_reply_meta(channel_id, thread_ts)
        elif norm_rc is not None:
            # Undated provisional seed: raise/set reported, never lower; then floor.
            prev = self._conn.execute(
                """
                SELECT reply_count_reported FROM threads
                WHERE channel_id=? AND thread_ts=?
                """,
                (channel_id, thread_ts),
            ).fetchone()
            prev_reported = (
                int(prev["reply_count_reported"])
                if prev and prev["reply_count_reported"] is not None
                else None
            )
            incoming = int(norm_rc)
            if prev_reported is None or incoming > prev_reported:
                self._conn.execute(
                    """
                    UPDATE threads SET reply_count_reported=?
                    WHERE channel_id=? AND thread_ts=?
                    """,
                    (incoming, channel_id, thread_ts),
                )
            self._reresolve_thread_reply_meta(channel_id, thread_ts)

    def _reresolve_thread_reply_meta(
        self,
        channel_id: str,
        thread_ts: str,
        *,
        cleanup: bool = False,
        cleared_tips: set[str] | None = None,
    ) -> None:
        """Re-resolve reply_count_reported / last_reply / users from observations.

        ``cleanup=True`` rebuilds tip from surviving observations and captured
        replies after lag/chimera deletes. Provisional peer tips are still kept
        unless they match a just-deleted observation tip (issue #25 Copilot R8).
        """
        prev = self._conn.execute(
            """
            SELECT reply_count_reported, reply_count_observed_at, reply_count_last_seen,
                   last_reply_ts, reply_users_json, reply_count_reported_source, count_source,
                   replies_captured
            FROM threads WHERE channel_id=? AND thread_ts=?
            """,
            (channel_id, thread_ts),
        ).fetchone()
        if not prev:
            return
        obs_rows = self._conn.execute(
            """
            SELECT reply_count, latest_reply, reply_users_json, observed_at,
                   COALESCE(NULLIF(last_seen, ''), observed_at) AS last_seen,
                   source
            FROM thread_observations
            WHERE channel_id=? AND thread_ts=?
            """,
            (channel_id, thread_ts),
        ).fetchall()
        captured = int(
            self._conn.execute(
                """
                SELECT COUNT(*) AS c FROM messages
                WHERE channel_id=? AND thread_ts=? AND ts!=?
                  AND COALESCE(is_edit_artifact, 0)=0
                """,
                (channel_id, thread_ts, thread_ts),
            ).fetchone()["c"]
        )
        if captured <= 0:
            captured = int(prev["replies_captured"] or 0)

        known: list[sqlite3.Row] = []
        # Rebuild tip from surviving observations + captured replies. On cleanup
        # after lag deletes, never inherit a cached tip that belonged to a
        # deleted row (R5). On normal resolution, keep provisional tips when no
        # observation/captured tip exists (R6).
        max_latest: str | None = None
        last_seen: str | None = None
        for o in obs_rows:
            lr = o["latest_reply"]
            if lr and (
                max_latest is None
                or max_latest == ""
                or _ts_num(str(lr)) > _ts_num(str(max_latest))
            ):
                max_latest = lr
            if o["reply_count"] is None:
                continue
            if str(o["source"]) == "captured_floor":
                continue
            oa = o["last_seen"] or o["observed_at"]
            if (
                oa
                and not _is_epoch_seen_at(str(oa))
                and (last_seen is None or str(oa) > last_seen)
            ):
                last_seen = str(oa)
            rc = int(o["reply_count"])
            if _reply_count_is_unknown(
                rc,
                thread_ts=thread_ts,
                latest_reply=lr,
                reply_users_json=o["reply_users_json"],
            ):
                continue
            known.append(o)
        cap_tip_row = self._conn.execute(
            """
            SELECT MAX(ts) AS tip FROM messages
            WHERE channel_id=? AND thread_ts=? AND ts!=?
              AND COALESCE(is_edit_artifact, 0)=0
              AND deleted_state='none'
            """,
            (channel_id, thread_ts, thread_ts),
        ).fetchone()
        cap_tip = str(cap_tip_row["tip"]) if cap_tip_row and cap_tip_row["tip"] else None
        # Prefer the greater of accepted observation tips and captured replies.
        # After lag deletion, captured replies restore the tip when no surviving
        # observation tip remains (issue #25 Copilot R5).
        if (
            max_latest is None
            or max_latest == ""
            or (cap_tip and _ts_num(cap_tip) > _ts_num(str(max_latest)))
        ):
            max_latest = cap_tip
        # Keep the greater of previous provisional tip and recomputed tip so an
        # undated peer tip is not clobbered by an older dated tip (R6/R7). On
        # cleanup, still keep it unless it matches a just-deleted observation
        # tip (R8 #4).
        prev_tip = prev["last_reply_ts"]
        if prev_tip and (
            max_latest is None
            or max_latest == ""
            or _ts_num(str(prev_tip)) > _ts_num(str(max_latest))
        ):
            if (
                cleanup
                and cleared_tips is not None
                and str(prev_tip) in cleared_tips
            ):
                pass
            else:
                max_latest = str(prev_tip)

        winner: sqlite3.Row | None = None
        if known:
            winner = max(
                known,
                key=lambda o: (
                    _ts_num(str(o["latest_reply"] or "")),
                    int(o["reply_count"] or 0),
                ),
            )

        prev_reported = (
            int(prev["reply_count_reported"])
            if prev["reply_count_reported"] is not None
            else None
        )
        resolved: int | None = int(winner["reply_count"]) if winner is not None else None
        # Never lower below previous reported (normal path; no deletion signal).
        if resolved is None or (
            prev_reported is not None and resolved < prev_reported
        ):
            candidate = prev_reported
        else:
            candidate = resolved

        count_source: str | None = None
        reported_source: str | None = None
        if winner is not None and candidate is not None and candidate == int(winner["reply_count"]):
            w_src = str(winner["source"])
            count_source = w_src if w_src in _EXPLICIT_COUNT_SOURCES else "observation"
            reported_source = json.dumps(
                {"source": w_src, "observed_at": winner["observed_at"]},
                separators=(",", ":"),
            )
        elif prev_reported is not None and candidate == prev_reported:
            matching_obs = [
                o
                for o in obs_rows
                if o["reply_count"] is not None and int(o["reply_count"]) == candidate
            ]
            if matching_obs:
                best_m = max(
                    matching_obs,
                    key=lambda o: (
                        0 if str(o["source"]) == "captured_floor" else 1,
                        _ts_num(str(o["latest_reply"] or "")),
                        str(o["observed_at"] or ""),
                    ),
                )
                m_src = str(best_m["source"])
                count_source = (
                    m_src if m_src in _EXPLICIT_COUNT_SOURCES else "observation"
                )
                reported_source = json.dumps(
                    {"source": m_src, "observed_at": best_m["observed_at"]},
                    separators=(",", ":"),
                )
            elif cleanup:
                # Deleted observation provenance is not verified evidence —
                # do not recreate it as recovered_backup (R13 #4). Drop the
                # orphaned prev_reported retention and recompute from the
                # surviving winner / captured floor (R18 #4).
                count_source = None
                reported_source = None
                candidate = resolved
            elif candidate > 0 and prev["reply_count_observed_at"] and (
                not _is_epoch_seen_at(str(prev["reply_count_observed_at"]))
            ):
                src_name = (
                    str(prev["count_source"])
                    if prev["count_source"] in _EXPLICIT_COUNT_SOURCES
                    else "recovered_backup"
                )
                obs_at = str(prev["reply_count_observed_at"])
                count_source = src_name
                reported_source = self._upsert_synthetic_thread_observation(
                    channel_id,
                    thread_ts,
                    reply_count=candidate,
                    latest_reply=max_latest,
                    reply_users_json=prev["reply_users_json"],
                    observed_at=obs_at,
                    source=src_name,
                )
            else:
                count_source = prev["count_source"]
                reported_source = prev["reply_count_reported_source"]

        if candidate is None:
            candidate = 0
        floor_applied = captured > candidate
        if floor_applied:
            candidate = captured
            count_source = "captured_floor"
            floor_latest, floor_obs_at = self._captured_floor_meta(
                channel_id,
                thread_ts,
                fallback_last_reply=max_latest,
                fallback_obs_at=last_seen or prev["reply_count_last_seen"] or prev["reply_count_observed_at"],
            )
            if floor_latest and (
                not max_latest or _ts_num(floor_latest) > _ts_num(str(max_latest))
            ):
                max_latest = floor_latest
            if floor_obs_at and not _is_epoch_seen_at(floor_obs_at):
                reported_source = self._upsert_synthetic_thread_observation(
                    channel_id,
                    thread_ts,
                    reply_count=candidate,
                    latest_reply=max_latest,
                    reply_users_json=prev["reply_users_json"],
                    observed_at=floor_obs_at,
                    source="captured_floor",
                )
                last_seen = floor_obs_at
            else:
                reported_source = None

        # Resolve reply_users independently of count validity so reply_count=0
        # observations with explicit users still populate threads.reply_users_json
        # (keeps coverage / threads_started.total from collapsing to no_replies).
        users_json: str | None = None
        if winner is not None and _parse_reply_users_json(winner["reply_users_json"]):
            users_json = winner["reply_users_json"]
        else:
            best_users: str | None = None
            best_key = (-1.0, "")
            for o in obs_rows:
                parsed = _parse_reply_users_json(o["reply_users_json"])
                if not parsed:
                    continue
                key = (
                    _ts_num(str(o["latest_reply"] or "")),
                    str(o["last_seen"] or o["observed_at"] or ""),
                )
                if best_users is None or key > best_key:
                    best_users = o["reply_users_json"]
                    best_key = key
            users_json = best_users if best_users is not None else prev["reply_users_json"]

        observed_at = prev["reply_count_observed_at"]
        if candidate != prev_reported:
            if floor_applied:
                observed_at = observed_at or last_seen
            elif winner is not None and candidate == int(winner["reply_count"]):
                observed_at = winner["observed_at"]
            # else keep previous / leave null for pure floor or undated seed with no winner

        self._conn.execute(
            """
            UPDATE threads SET
              reply_count_reported=?,
              last_reply_ts=?,
              reply_users_json=?,
              reply_count_reported_source=?,
              count_source=?,
              reply_count_observed_at=?,
              reply_count_last_seen=?,
              replies_captured=?
            WHERE channel_id=? AND thread_ts=?
            """,
            (
                candidate,
                max_latest,
                users_json,
                reported_source,
                count_source,
                observed_at,
                last_seen if last_seen is not None else prev["reply_count_last_seen"],
                captured,
                channel_id,
                thread_ts,
            ),
        )
        self._refresh_thread_coverage(channel_id, thread_ts)

    def has_message(self, channel_id: str, ts: str) -> bool:
        """Return True if a message row already exists for (channel_id, ts)."""
        row = self._conn.execute(
            "SELECT 1 FROM messages WHERE channel_id=? AND ts=?",
            (channel_id, ts),
        ).fetchone()
        return row is not None

    def ingest_observation(
        self,
        obs: MessageObservation,
        *,
        device_id: str,
        snapshot_id: str,
        state_sha256: str,
        seen_at: str,
        hlc: str,
        write_change_log: bool = True,
        write_sighting: bool = True,
        commit: bool = True,
        reproject: bool = True,
        record_thread_observations: bool = True,
        ingested_at: str | None = None,
        thread_seen_at: str | None = None,
    ) -> bool:
        """Upsert version (+ optional sighting). Returns True if a new message_versions row was inserted.

        ``seen_at`` is the selection / capture watermark (version bounds).
        ``thread_seen_at`` dates thread_observations when distinct from selection
        (peer ``reply_observed_at``); defaults to ``seen_at``.
        ``ingested_at`` is wall-clock write time (change tracking); defaults to now.
        """
        from slack_cache_mcp.ingest.hashing import (
            content_sha256_without_files as _base_sha256,
        )
        from slack_cache_mcp.ingest.hashing import (
            message_file_ids as _msg_file_ids,
        )

        write_time = ingested_at or _utc_now()
        # Keep write-path stamps in the padded ISO family so sync/legacy payloads
        # cannot reintroduce bare ``…:SSZ`` after the one-shot normalize migration.
        seen_at = _pad_bare_iso_z(seen_at)
        obs_seen_at = (
            _pad_bare_iso_z(thread_seen_at)
            if thread_seen_at
            else seen_at
        )
        # Historical harvest stamps must not inflate selection last_seen (R11 #2).
        # Known-generation presence restamps likewise must not advance the live
        # selection watermark or salt rival tips every cycle (R18 #1).
        hist_obs = "historical" in str(obs.source or "")
        presence_only = not record_thread_observations
        # Ensure the snapshot row exists before any sighting references it (P2-4).
        if write_sighting and snapshot_id:
            self._ensure_snapshot_for_sighting(snapshot_id, device_id)

        existed = self._conn.execute(
            """
            SELECT 1 FROM message_versions
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (obs.channel_id, obs.ts, obs.content_sha256),
        ).fetchone()
        raw = json.dumps(obs.raw, ensure_ascii=False)
        target_sha = obs.content_sha256
        folded_row: sqlite3.Row | None = None
        inserted_new = existed is None
        freeze_last_seen = hist_obs or (presence_only and not inserted_new)
        # Snapshot pre-update quality so presence-only can still export upgrades
        # after MAX/MIN writes (R20 #5).
        prior_quality: sqlite3.Row | None = None
        if existed is not None:
            prior_quality = self._conn.execute(
                """
                SELECT source_rank, is_partial, is_deletion, raw_json
                FROM message_versions
                WHERE channel_id=? AND ts=? AND content_sha256=?
                """,
                (obs.channel_id, obs.ts, target_sha),
            ).fetchone()
        # Normalize zero+evidence as unknown before lag validation — matches
        # _upsert_thread_reply_observation so (0, later_tip) is not rejected as
        # lag while the observation path would accept it (R13 #5).
        validate_reply_count = obs.reply_count
        if validate_reply_count == 0 and _reply_count_is_unknown(
            0,
            thread_ts=str(obs.thread_ts or obs.ts),
            latest_reply=obs.latest_reply,
            reply_users_json=(
                json.dumps(obs.reply_users) if obs.reply_users else None
            ),
        ):
            validate_reply_count = None
        # Validate reply meta before version/outbox writes so rejected pairs are
        # never coalesced onto versions or exported (Copilot R3).
        skip_reply_meta = self._should_skip_raw_reply_observation(
            channel_id=obs.channel_id,
            thread_ts=str(obs.thread_ts or obs.ts),
            reply_count=validate_reply_count,
            latest_reply=obs.latest_reply,
            source=obs.source,
        )
        version_reply_count = None if skip_reply_meta else obs.reply_count
        version_latest_reply = None if skip_reply_meta else obs.latest_reply
        # Apply reply count+tip as one unit when either pair member is supplied.
        # Users-only observations must not erase a previously stored pair (R5).
        # Presence-only known-generation must not overwrite newer reply meta (R19 #2).
        apply_reply_pair = (
            not presence_only
            and not skip_reply_meta
            and (obs.reply_count is not None or obs.latest_reply is not None)
        )

        if existed is None:
            # Check for unfiled <-> filed enrichment on identical non-file canonical content.
            obs_base = _base_sha256(obs.raw)
            obs_fids = _msg_file_ids(obs.raw)
            existing_rows = self._conn.execute(
                """
                SELECT content_sha256, source_rank, is_partial, is_deletion,
                       raw_json, first_seen, last_seen
                FROM message_versions
                WHERE channel_id=? AND ts=?
                """,
                (obs.channel_id, obs.ts),
            ).fetchall()
            unfiled_match: sqlite3.Row | None = None
            filed_matches: list[sqlite3.Row] = []
            for er in existing_rows:
                try:
                    er_raw = json.loads(er["raw_json"])
                except (TypeError, json.JSONDecodeError):
                    continue
                if not isinstance(er_raw, dict):
                    continue
                if _base_sha256(er_raw) != obs_base:
                    continue
                er_fids = _msg_file_ids(er_raw)
                if not er_fids and unfiled_match is None:
                    unfiled_match = er
                elif er_fids:
                    filed_matches.append(er)

            if obs_fids and unfiled_match is not None:
                # Folding onto an existing row: presence-only must freeze even
                # though existed was None at entry (R19 #3).
                if presence_only:
                    freeze_last_seen = True
                old_sha = str(unfiled_match["content_sha256"])
                # Presence / suppressed reply meta must not let enriched raw
                # resurrect stale reply_users over the accepted list (R21 #3).
                fold_raw = raw
                if presence_only or not apply_reply_pair:
                    try:
                        prior_raw = json.loads(unfiled_match["raw_json"] or "{}")
                    except (TypeError, json.JSONDecodeError):
                        prior_raw = {}
                    if (
                        isinstance(prior_raw, dict)
                        and isinstance(obs.raw, dict)
                        and isinstance(prior_raw.get("reply_users"), list)
                    ):
                        merged_raw = dict(obs.raw)
                        merged_raw["reply_users"] = list(prior_raw["reply_users"])
                        fold_raw = json.dumps(merged_raw, ensure_ascii=False)
                self.record_content_sha_alias(
                    obs.channel_id, obs.ts, old_sha, target_sha
                )
                self._conn.execute(
                    """
                    UPDATE content_sha_aliases SET new_sha=?
                    WHERE channel_id=? AND ts=? AND new_sha=?
                    """,
                    (target_sha, obs.channel_id, obs.ts, old_sha),
                )
                self._retarget_message_sightings(
                    obs.channel_id, obs.ts, old_sha=old_sha, new_sha=target_sha
                )
                self._conn.execute(
                    """
                    UPDATE message_versions SET
                      content_sha256=?,
                      edited_ts=COALESCE(?, edited_ts),
                      is_deletion=MAX(is_deletion, ?),
                      is_partial=MIN(is_partial, ?),
                      source_rank=MAX(source_rank, ?),
                      user_id=COALESCE(?, user_id),
                      thread_ts=COALESCE(?, thread_ts),
                      subtype=COALESCE(?, subtype),
                      text=?,
                      search_text=?,
                      raw_json=?,
                      reply_count=CASE WHEN ? THEN ? ELSE reply_count END,
                      latest_reply=CASE WHEN ? THEN ? ELSE latest_reply END,
                      first_seen=MIN(first_seen, ?),
                      last_seen=CASE
                        WHEN ? THEN last_seen
                        ELSE MAX(last_seen, ?)
                      END
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (
                        target_sha,
                        obs.edited_ts,
                        1 if obs.is_deletion else 0,
                        1 if obs.is_partial else 0,
                        obs.source_rank,
                        obs.user_id,
                        obs.thread_ts,
                        obs.subtype,
                        obs.text,
                        obs.search_text,
                        fold_raw,
                        1 if apply_reply_pair else 0,
                        version_reply_count,
                        1 if apply_reply_pair else 0,
                        version_latest_reply,
                        seen_at,
                        1 if freeze_last_seen else 0,
                        seen_at,
                        obs.channel_id,
                        obs.ts,
                        old_sha,
                    ),
                )
                self._conn.execute(
                    """
                    UPDATE messages SET current_sha256=?
                    WHERE channel_id=? AND ts=? AND current_sha256=?
                    """,
                    (target_sha, obs.channel_id, obs.ts, old_sha),
                )
                inserted_new = False
                prior_quality = unfiled_match
            elif not obs_fids and filed_matches:
                # Folding onto an existing filed version (R19 #3).
                if presence_only:
                    freeze_last_seen = True
                best_filed = max(
                    filed_matches,
                    key=lambda r: (
                        int(r["source_rank"] or 0),
                        0 if int(r["is_partial"] or 0) else 1,
                        str(r["last_seen"] or ""),
                    ),
                )
                target_sha = str(best_filed["content_sha256"])
                prior_quality = best_filed
                self.record_content_sha_alias(
                    obs.channel_id, obs.ts, obs.content_sha256, target_sha
                )
                self._conn.execute(
                    """
                    UPDATE content_sha_aliases SET new_sha=?
                    WHERE channel_id=? AND ts=? AND new_sha=?
                    """,
                    (target_sha, obs.channel_id, obs.ts, obs.content_sha256),
                )
                self._retarget_message_sightings(
                    obs.channel_id,
                    obs.ts,
                    old_sha=obs.content_sha256,
                    new_sha=target_sha,
                )
                self._conn.execute(
                    """
                    UPDATE message_versions SET
                      last_seen=CASE
                        WHEN ? THEN last_seen
                        ELSE MAX(last_seen, ?)
                      END,
                      first_seen=MIN(first_seen, ?),
                      source_rank=MAX(source_rank, ?),
                      is_partial=MIN(is_partial, ?),
                      is_deletion=MAX(is_deletion, ?),
                      reply_count=CASE WHEN ? THEN ? ELSE reply_count END,
                      latest_reply=CASE WHEN ? THEN ? ELSE latest_reply END
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (
                        1 if freeze_last_seen else 0,
                        seen_at,
                        seen_at,
                        obs.source_rank,
                        1 if obs.is_partial else 0,
                        1 if obs.is_deletion else 0,
                        1 if apply_reply_pair else 0,
                        version_reply_count,
                        1 if apply_reply_pair else 0,
                        version_latest_reply,
                        obs.channel_id,
                        obs.ts,
                        target_sha,
                    ),
                )
                folded_row = self._conn.execute(
                    """
                    SELECT edited_ts, is_deletion, is_partial, source_rank,
                           user_id, thread_ts, subtype, text, search_text,
                           raw_json, reply_count, latest_reply, first_seen, last_seen
                    FROM message_versions
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (obs.channel_id, obs.ts, target_sha),
                ).fetchone()
                inserted_new = False
            else:
                self._conn.execute(
                    """
                    INSERT INTO message_versions(
                      channel_id, ts, content_sha256, edited_ts, is_deletion, is_partial,
                      source_rank, user_id, thread_ts, subtype, text, search_text, raw_json,
                      reply_count, latest_reply, first_seen, last_seen, ingested_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(channel_id, ts, content_sha256) DO UPDATE SET
                      last_seen=CASE
                        WHEN ? THEN message_versions.last_seen
                        ELSE MAX(message_versions.last_seen, excluded.last_seen)
                      END,
                      source_rank=MAX(message_versions.source_rank, excluded.source_rank),
                      is_partial=MIN(message_versions.is_partial, excluded.is_partial),
                      is_deletion=MAX(message_versions.is_deletion, excluded.is_deletion),
                      reply_count=CASE
                        WHEN ? THEN excluded.reply_count
                        ELSE message_versions.reply_count
                      END,
                      latest_reply=CASE
                        WHEN ? THEN excluded.latest_reply
                        ELSE message_versions.latest_reply
                      END,
                      ingested_at=CASE
                        WHEN message_versions.ingested_at IS NULL
                          OR message_versions.ingested_at=''
                        THEN excluded.ingested_at
                        ELSE message_versions.ingested_at
                      END
                    """,
                    (
                        obs.channel_id,
                        obs.ts,
                        target_sha,
                        obs.edited_ts,
                        1 if obs.is_deletion else 0,
                        1 if obs.is_partial else 0,
                        obs.source_rank,
                        obs.user_id,
                        obs.thread_ts,
                        obs.subtype,
                        obs.text,
                        obs.search_text,
                        raw,
                        version_reply_count,
                        version_latest_reply,
                        seen_at,
                        seen_at,
                        write_time,
                        1 if freeze_last_seen else 0,
                        1 if apply_reply_pair else 0,
                        1 if apply_reply_pair else 0,
                    ),
                )
        else:
            self._conn.execute(
                """
                UPDATE message_versions SET
                  last_seen=CASE
                    WHEN ? THEN last_seen
                    ELSE MAX(last_seen, ?)
                  END,
                  source_rank=MAX(source_rank, ?),
                  is_partial=MIN(is_partial, ?),
                  is_deletion=MAX(is_deletion, ?),
                  reply_count=CASE WHEN ? THEN ? ELSE reply_count END,
                  latest_reply=CASE WHEN ? THEN ? ELSE latest_reply END
                WHERE channel_id=? AND ts=? AND content_sha256=?
                """,
                (
                    1 if freeze_last_seen else 0,
                    seen_at,
                    obs.source_rank,
                    1 if obs.is_partial else 0,
                    1 if obs.is_deletion else 0,
                    1 if apply_reply_pair else 0,
                    version_reply_count,
                    1 if apply_reply_pair else 0,
                    version_latest_reply,
                    obs.channel_id,
                    obs.ts,
                    target_sha,
                ),
            )
        # Persist accepted reply users into raw_json so later body-only exports
        # do not resurrect a stale users list from the initial payload (R12 #6).
        # Presence-only must not clear/overwrite stored users (R19 #2).
        if (
            not presence_only
            and not skip_reply_meta
            and (apply_reply_pair or bool(obs.reply_users))
        ):
            self._persist_version_reply_users_in_raw(
                obs.channel_id,
                obs.ts,
                target_sha,
                list(obs.reply_users or []),
            )
        if write_sighting:
            # Presence-only: advance snapshot/ingested provenance but not
            # last_seen, so live_selection / choose_current stay frozen (R20 #3).
            # New device/source rows seed bounds from the trusted selection
            # watermark — never the fresh presence stamp (R21 #2).
            # Full captures advance last_seen as before.
            if presence_only and not inserted_new:
                seed_ls = (
                    self.live_selection_last_seen(
                        obs.channel_id, obs.ts, target_sha
                    )
                    or seen_at
                )
                self._conn.execute(
                    """
                    INSERT INTO message_sightings(
                      channel_id, ts, content_sha256, device_id, source,
                      first_seen, last_seen, sightings, first_snapshot_id,
                      last_snapshot_id, last_state_sha256, ingested_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
                    ON CONFLICT(channel_id, ts, content_sha256, device_id, source)
                    DO UPDATE SET
                      sightings=message_sightings.sightings + 1,
                      last_snapshot_id=excluded.last_snapshot_id,
                      last_state_sha256=excluded.last_state_sha256,
                      ingested_at=excluded.ingested_at
                    """,
                    (
                        obs.channel_id,
                        obs.ts,
                        target_sha,
                        device_id,
                        obs.source,
                        seed_ls,
                        seed_ls,
                        snapshot_id,
                        snapshot_id,
                        state_sha256,
                        write_time,
                    ),
                )
            else:
                self._conn.execute(
                    """
                    INSERT INTO message_sightings(
                      channel_id, ts, content_sha256, device_id, source,
                      first_seen, last_seen, sightings, first_snapshot_id,
                      last_snapshot_id, last_state_sha256, ingested_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
                    ON CONFLICT(channel_id, ts, content_sha256, device_id, source)
                    DO UPDATE SET
                      last_seen=excluded.last_seen,
                      sightings=message_sightings.sightings + 1,
                      last_snapshot_id=excluded.last_snapshot_id,
                      last_state_sha256=excluded.last_state_sha256,
                      ingested_at=excluded.ingested_at
                    """,
                    (
                        obs.channel_id,
                        obs.ts,
                        target_sha,
                        device_id,
                        obs.source,
                        seen_at,
                        seen_at,
                        snapshot_id,
                        snapshot_id,
                        state_sha256,
                        write_time,
                    ),
                )
        presence_skip_export = False
        if write_change_log and presence_only and not inserted_new:
            # Suppress unchanged presence restamps only — still export stable
            # metadata upgrades (rank / partial→complete / deletion) (R20 #5).
            # Compare against pre-update quality (MAX already applied above).
            quality_upgrade = False
            if prior_quality is not None:
                if int(obs.source_rank or 0) > int(prior_quality["source_rank"] or 0):
                    quality_upgrade = True
                if bool(obs.is_deletion) and not bool(prior_quality["is_deletion"]):
                    quality_upgrade = True
                if bool(prior_quality["is_partial"]) and not bool(obs.is_partial):
                    quality_upgrade = True
                try:
                    stored_raw = json.loads(prior_quality["raw_json"] or "{}")
                except (TypeError, json.JSONDecodeError):
                    stored_raw = {}
                if isinstance(stored_raw, dict) and isinstance(obs.raw, dict):
                    # Same shapes as fold (`files`/`file`/`file_id`/`file_ids`) (R21 #4).
                    if set(_msg_file_ids(obs.raw)) - set(_msg_file_ids(stored_raw)):
                        quality_upgrade = True
            presence_skip_export = not quality_upgrade
        if write_change_log and presence_skip_export:
            pass
        elif write_change_log:
            # P1-2: emit message_version on new insert *and* on reply-meta /
            # attachment upgrades. Canonical payload identity strips volatile
            # watermarks so idle cycles with unchanged content insert 0 rows.
            if folded_row is not None:
                try:
                    folded_raw = json.loads(folded_row["raw_json"] or "{}")
                except (TypeError, json.JSONDecodeError):
                    folded_raw = {}
                if not isinstance(folded_raw, dict):
                    folded_raw = {}
                # Emit reply pair as a unit only when count/tip are supplied.
                # Users-only updates keep the stored pair and refresh users (R5).
                obs_has_reply_pair = not skip_reply_meta and (
                    version_reply_count is not None
                    or version_latest_reply is not None
                )
                obs_has_users = not skip_reply_meta and bool(obs.reply_users)
                if obs_has_reply_pair:
                    emit_rc = version_reply_count
                    emit_lr = version_latest_reply
                elif obs_has_users:
                    # Users-only: do not re-export the stored pair as fresh
                    # count evidence the sender never observed (R17 #2).
                    emit_rc = None
                    emit_lr = None
                else:
                    emit_rc = folded_row["reply_count"]
                    emit_lr = folded_row["latest_reply"]
                # Pair without users must not resurrect stale raw_json users (R9).
                if obs_has_users:
                    emit_users = list(obs.reply_users or [])
                elif obs_has_reply_pair:
                    emit_users = []
                else:
                    emit_users = (
                        list(folded_raw["reply_users"])
                        if isinstance(folded_raw.get("reply_users"), list)
                        else []
                    )
                emit_raw = dict(folded_raw)
                if obs_has_users or obs_has_reply_pair:
                    emit_raw["reply_users"] = emit_users
                # Folded path must also export subscription flags (R7 #8).
                if isinstance(obs.raw, dict):
                    if "subscribed" in obs.raw:
                        emit_raw["subscribed"] = obs.raw["subscribed"]
                    if "_subscribed" in obs.raw:
                        emit_raw["_subscribed"] = obs.raw["_subscribed"]
                # Export the selection watermark, not a historical harvest
                # restamp that would flip peer choose_current (R13 #6).
                emit_ls = (
                    self.live_selection_last_seen(
                        obs.channel_id, obs.ts, target_sha
                    )
                    or str(folded_row["last_seen"] or seen_at)
                )
                # Body-only / skipped generations: empty suppresses peer
                # reply recording (R15 #4 / R17 #3). Prefer obs_seen_at.
                reply_obs_at = (
                    obs_seen_at
                    if (
                        record_thread_observations
                        and (obs_has_reply_pair or obs_has_users)
                    )
                    else ""
                )
                version_payload = {
                    "channel_id": obs.channel_id,
                    "ts": obs.ts,
                    "workspace_key": obs.workspace_key,
                    "content_sha256": target_sha,
                    "edited_ts": folded_row["edited_ts"],
                    "is_deletion": bool(folded_row["is_deletion"]),
                    "is_partial": bool(folded_row["is_partial"]),
                    "source_rank": max(
                        int(folded_row["source_rank"] or 0), int(obs.source_rank or 0)
                    ),
                    "user_id": folded_row["user_id"],
                    "thread_ts": folded_row["thread_ts"],
                    "subtype": folded_row["subtype"],
                    "text": folded_row["text"],
                    "search_text": folded_row["search_text"],
                    "raw": emit_raw,
                    "source": obs.source,
                    "reply_count": emit_rc,
                    "latest_reply": emit_lr,
                    "reply_users": emit_users,
                    "first_seen": folded_row["first_seen"],
                    "last_seen": emit_ls,
                    # Distinct from selection last_seen so reply pairs do not
                    # collide on the receiver (R14 #4).
                    "reply_observed_at": reply_obs_at,
                }
            else:
                # Prefer the stored row after COALESCE updates so reply-meta
                # upgrades (inserted_new=False) still emit a canonical fact.
                stored = self._conn.execute(
                    """
                    SELECT edited_ts, is_deletion, is_partial, source_rank,
                           user_id, thread_ts, subtype, text, search_text,
                           raw_json, reply_count, latest_reply, first_seen, last_seen
                    FROM message_versions
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (obs.channel_id, obs.ts, target_sha),
                ).fetchone()
                if stored is not None:
                    try:
                        stored_raw = json.loads(stored["raw_json"] or "{}")
                    except (TypeError, json.JSONDecodeError):
                        stored_raw = {}
                    if not isinstance(stored_raw, dict):
                        stored_raw = obs.raw if isinstance(obs.raw, dict) else {}
                    # Keep stored quality fields; emit pair only when supplied.
                    # Users-only updates preserve the stored count/tip (R5).
                    obs_has_reply_pair = not skip_reply_meta and (
                        version_reply_count is not None
                        or version_latest_reply is not None
                    )
                    obs_has_users = not skip_reply_meta and bool(obs.reply_users)
                    if obs_has_reply_pair:
                        emit_rc = version_reply_count
                        emit_lr = version_latest_reply
                    elif obs_has_users:
                        # Users-only: do not re-export the stored pair as fresh
                        # count evidence the sender never observed (R17 #2).
                        emit_rc = None
                        emit_lr = None
                    else:
                        emit_rc = stored["reply_count"]
                        emit_lr = stored["latest_reply"]
                    # Pair without users must not resurrect stale raw_json users (R9).
                    if obs_has_users:
                        emit_users = list(obs.reply_users or [])
                    elif obs_has_reply_pair:
                        emit_users = []
                    else:
                        emit_users = (
                            list(stored_raw["reply_users"])
                            if isinstance(stored_raw.get("reply_users"), list)
                            else []
                        )
                    emit_raw = dict(stored_raw)
                    if obs_has_users or obs_has_reply_pair:
                        emit_raw["reply_users"] = emit_users
                    # Stored raw_json is not refreshed on version updates; copy
                    # incoming subscription flags so peers learn the change (R6).
                    if isinstance(obs.raw, dict):
                        if "subscribed" in obs.raw:
                            emit_raw["subscribed"] = obs.raw["subscribed"]
                        if "_subscribed" in obs.raw:
                            emit_raw["_subscribed"] = obs.raw["_subscribed"]
                    # Prefer stable selection watermark over harvest seen_at so
                    # historical reply-meta restamps do not export a fresh
                    # selection clock that peers would merge as last_seen (R13 #6).
                    emit_ls = (
                        self.live_selection_last_seen(
                            obs.channel_id, obs.ts, target_sha
                        )
                        or str(stored["last_seen"] or seen_at)
                    )
                    # Body-only / skipped generations: empty suppresses peer
                    # reply recording (R15 #4 / R17 #3). Prefer obs_seen_at.
                    reply_obs_at = (
                        obs_seen_at
                        if (
                            record_thread_observations
                            and (obs_has_reply_pair or obs_has_users)
                        )
                        else ""
                    )
                    version_payload = {
                        "channel_id": obs.channel_id,
                        "ts": obs.ts,
                        "workspace_key": obs.workspace_key,
                        "content_sha256": target_sha,
                        "edited_ts": stored["edited_ts"],
                        "is_deletion": bool(stored["is_deletion"]),
                        "is_partial": bool(stored["is_partial"]),
                        "source_rank": max(
                            int(stored["source_rank"] or 0), int(obs.source_rank or 0)
                        ),
                        "user_id": stored["user_id"],
                        "thread_ts": stored["thread_ts"],
                        "subtype": stored["subtype"],
                        "text": stored["text"],
                        "search_text": stored["search_text"],
                        "raw": emit_raw,
                        "source": obs.source,
                        "reply_count": emit_rc,
                        "latest_reply": emit_lr,
                        "reply_users": emit_users,
                        "first_seen": stored["first_seen"],
                        "last_seen": emit_ls,
                        # Distinct from selection last_seen so reply pairs do not
                        # collide on the receiver (R14 #4).
                        "reply_observed_at": reply_obs_at,
                    }
                else:
                    version_payload = {
                        "channel_id": obs.channel_id,
                        "ts": obs.ts,
                        "workspace_key": obs.workspace_key,
                        "content_sha256": target_sha,
                        "edited_ts": obs.edited_ts,
                        "is_deletion": obs.is_deletion,
                        "is_partial": obs.is_partial,
                        "source_rank": obs.source_rank,
                        "user_id": obs.user_id,
                        "thread_ts": obs.thread_ts,
                        "subtype": obs.subtype,
                        "text": obs.text,
                        "search_text": obs.search_text,
                        "raw": obs.raw,
                        "source": obs.source,
                        "reply_count": version_reply_count,
                        "latest_reply": version_latest_reply,
                        "reply_users": obs.reply_users,
                        "first_seen": seen_at,
                        "last_seen": seen_at,
                        "reply_observed_at": seen_at,
                    }
            entity_key = f"{obs.channel_id}|{obs.ts}|{target_sha}"
            self.append_entity_change(
                hlc=hlc,
                device_id=device_id,
                entity="message_version",
                entity_key=entity_key,
                payload=version_payload,
                commit=False,
            )
            # Solo last_seen advances stay unsalted (R8). Whenever rivals exist
            # — new insert, completeness/rank upgrade, or peer arrival via
            # apply — export siblings whose live watermark exceeds the tip
            # (R9 insert; R11 #3 widen beyond inserted_new).
            rival = self._conn.execute(
                """
                SELECT 1 FROM message_versions
                WHERE channel_id=? AND ts=? AND content_sha256!=?
                LIMIT 1
                """,
                (obs.channel_id, obs.ts, target_sha),
            ).fetchone()
            if rival is not None:
                self._export_corrective_selection_watermarks(
                    channel_id=obs.channel_id,
                    ts=obs.ts,
                    exclude_sha=target_sha,
                    device_id=device_id,
                    hlc=hlc,
                    workspace_key=obs.workspace_key,
                )
        # Sighting export is independent of presence version suppression so a
        # new device/source key still leaves the archive (R21 #5). Use persisted
        # (possibly frozen) bounds, not the fresh presence stamp.
        if write_change_log and write_sighting:
            sight_row = self._conn.execute(
                """
                SELECT first_seen, last_seen FROM message_sightings
                WHERE channel_id=? AND ts=? AND content_sha256=?
                  AND device_id=? AND source=?
                """,
                (obs.channel_id, obs.ts, target_sha, device_id, obs.source),
            ).fetchone()
            sight_first = (
                str(sight_row["first_seen"] or seen_at)
                if sight_row is not None
                else seen_at
            )
            sight_last = (
                str(sight_row["last_seen"] or seen_at)
                if sight_row is not None
                else seen_at
            )
            sighting_payload = {
                "channel_id": obs.channel_id,
                "ts": obs.ts,
                "content_sha256": target_sha,
                "device_id": device_id,
                "source": obs.source,
                "first_seen": sight_first,
                "last_seen": sight_last,
                "snapshot_id": snapshot_id,
                "state_sha256": state_sha256,
            }
            sighting_key = (
                f"{obs.channel_id}|{obs.ts}|{target_sha}|{device_id}|{obs.source}"
            )
            self.append_entity_change(
                hlc=hlc,
                device_id=device_id,
                entity="sighting",
                entity_key=sighting_key,
                payload=sighting_payload,
                commit=False,
            )
        # thread meta + observations (issue #12 P1-4/5; issue #21/#23 chimera fix)
        # A reply message is not a thread-level observation under a raw source.
        is_reply_msg = bool(obs.thread_ts) and obs.thread_ts != obs.ts
        if record_thread_observations and is_reply_msg:
            # Keep threads.last_reply_ts (MAX) via derived source only — never coalesce
            # with Slack-reported (rc, lr) pairs under the raw source name.
            self._upsert_thread_reply_observation(
                channel_id=obs.channel_id,
                thread_ts=str(obs.thread_ts),
                seen_at=obs_seen_at,
                reply_count=None,
                latest_reply=obs.ts,
                reply_users=None,
                source=_DERIVED_CAPTURED_REPLY_SOURCE,
                hlc=hlc,
                subscribed=None,
            )
        elif record_thread_observations and (
            obs.thread_ts
            or obs.reply_count is not None
            or obs.latest_reply is not None
            or obs.reply_users
            # Subscription-only roots may lack thread_ts / reply meta (R20 #10).
            or (
                isinstance(obs.raw, dict)
                and ("subscribed" in obs.raw or "_subscribed" in obs.raw)
            )
        ):
            self._upsert_thread_reply_observation(
                channel_id=obs.channel_id,
                thread_ts=obs.thread_ts or obs.ts,
                seen_at=obs_seen_at,
                reply_count=obs.reply_count,
                latest_reply=obs.latest_reply,
                reply_users=obs.reply_users,
                source=obs.source,
                hlc=hlc,
                subscribed=(
                    1 if bool(obs.raw.get("_subscribed") or obs.raw.get("subscribed")) else None
                ),
            )
        reproject_meta: dict[str, Any] | None = None
        if reproject:
            reproject_meta = self.reproject_message(obs.channel_id, obs.ts, commit=False)
        if commit:
            self._conn.commit()
            if reproject and reproject_meta is not None:
                self.refresh_message_search_docs(
                    obs.channel_id,
                    obs.ts,
                    previous_thread_ts=reproject_meta.get("previous_thread_ts"),
                    is_new_msg=bool(reproject_meta.get("is_new_msg")),
                )
        return inserted_new

    def reproject_message(
        self, channel_id: str, ts: str, *, commit: bool = True
    ) -> dict[str, Any] | None:
        rows = self._conn.execute(
            """
            SELECT * FROM message_versions WHERE channel_id=? AND ts=?
            """,
            (channel_id, ts),
        ).fetchall()
        if not rows:
            return None
        # Solo versions have no rival — skip live_selection queries (R20 #9).
        multi = len(rows) > 1
        versions = [
            VersionCandidate(
                channel_id=r["channel_id"],
                ts=r["ts"],
                content_sha256=r["content_sha256"],
                edited_ts=r["edited_ts"],
                is_partial=bool(r["is_partial"]),
                is_deletion=bool(r["is_deletion"]),
                source_rank=r["source_rank"],
                last_seen=(
                    (
                        self.live_selection_last_seen(
                            str(r["channel_id"]),
                            str(r["ts"]),
                            str(r["content_sha256"]),
                        )
                        or str(r["last_seen"] or "")
                    )
                    if multi
                    else str(r["last_seen"] or "")
                ),
                text=r["text"],
                search_text=r["search_text"],
                user_id=r["user_id"],
                thread_ts=r["thread_ts"],
                subtype=r["subtype"],
            )
            for r in rows
        ]
        chosen = choose_current(versions)
        if chosen is None:
            return None
        deleted = deleted_state_for(versions, chosen)
        reply_count, latest_reply, reply_users = max_merge_thread_meta(versions)
        # workspace from channel table
        ch = self._conn.execute(
            "SELECT workspace_key FROM channels WHERE channel_id=?",
            (channel_id,),
        ).fetchone()
        workspace_key = ch["workspace_key"] if ch else "unknown"
        first_seen = min(r["first_seen"] for r in rows)
        last_seen = max(r["last_seen"] for r in rows)
        ingested_vals: list[str] = []
        for r in rows:
            with contextlib.suppress(IndexError, KeyError):
                raw_ing = r["ingested_at"]
                if raw_ing:
                    ingested_vals.append(str(raw_ing))
        # Earliest write-time across versions; legacy rows without ingested_at
        # fall back to now so post-upgrade whats_new(ingested_at) still sees them.
        ingested_at = min(ingested_vals) if ingested_vals else _utc_now()
        is_reply = 1 if chosen.thread_ts and chosen.thread_ts != ts else 0
        has_links = 1 if "http://" in chosen.text or "https://" in chosen.text else 0
        has_files = 0
        file_ids: list[str] = []
        bot_id: str | None = None
        username: str | None = None
        content_kind: str | None = None
        raw_obj: dict[str, Any] = {}
        try:
            raw_row = self._conn.execute(
                "SELECT raw_json FROM message_versions WHERE channel_id=? AND ts=? AND content_sha256=?",
                (channel_id, ts, chosen.content_sha256),
            ).fetchone()
            parsed = json.loads(raw_row["raw_json"]) if raw_row else {}
            if isinstance(parsed, dict):
                raw_obj = parsed
            from slack_cache_mcp.ingest.hashing import (
                content_kind_from_message,
                message_file_ids,
            )

            file_ids = message_file_ids(raw_obj)
            if file_ids:
                has_files = 1
            if raw_obj.get("bot_id"):
                bot_id = str(raw_obj["bot_id"])
            if isinstance(raw_obj.get("username"), str) and raw_obj["username"]:
                username = str(raw_obj["username"])
            elif isinstance(raw_obj.get("bot_profile"), dict):
                bp = raw_obj["bot_profile"]
                if isinstance(bp.get("name"), str) and bp["name"]:
                    username = str(bp["name"])
            content_kind = content_kind_from_message(raw_obj)
        except (TypeError, KeyError, json.JSONDecodeError):
            has_files = 0
        # Sticky soft-exclude: once marked, stay marked even if the peer's current
        # edited_ts moved to a later edit (historical edited_ts still matches).
        prior_flag = self._conn.execute(
            """
            SELECT 1 FROM messages WHERE channel_id=? AND ts=? AND COALESCE(is_edit_artifact,0)=1
            UNION ALL
            SELECT 1 FROM message_versions
            WHERE channel_id=? AND ts=? AND COALESCE(is_edit_artifact,0)=1
            LIMIT 1
            """,
            (channel_id, ts, channel_id, ts),
        ).fetchone()
        is_edit_artifact = 1 if prior_flag else 0
        if not is_edit_artifact and (
            (not chosen.text)
            and not chosen.subtype
            and not has_files
            and not _raw_has_blocks_or_files(json.dumps(raw_obj) if raw_obj else None)
        ):
            if self._peer_edited_ts_matches(channel_id, ts, chosen.user_id):
                is_edit_artifact = 1
                self._mark_edit_artifact(channel_id, ts)
        # Upsert messages
        previous_thread_ts: str | None = None
        existing = self._conn.execute(
            "SELECT rowid, thread_ts FROM messages WHERE channel_id=? AND ts=?",
            (channel_id, ts),
        ).fetchone()
        if existing:
            previous_thread_ts = existing["thread_ts"]
            rowid = existing["rowid"]
            self._conn.execute("DELETE FROM messages_fts WHERE rowid=?", (rowid,))
            self._conn.execute("DELETE FROM messages_trigram WHERE rowid=?", (rowid,))
            self._conn.execute(
                """
                UPDATE messages SET
                  ts_num=?, workspace_key=?, user_id=?, bot_id=?, username=?,
                  thread_ts=?, is_reply=?,
                  subtype=?, text=?, search_text=?, current_sha256=?, version_count=?,
                  edited_ts=?, deleted_state=?, reply_count=?, latest_reply=?,
                  reply_users_json=?, has_files=?, has_links=?, content_kind=?,
                  file_ids_json=?, is_edit_artifact=?, first_seen=?, last_seen=?,
                  ingested_at=CASE
                    WHEN ingested_at IS NULL OR ingested_at='' THEN ?
                    WHEN ? < ingested_at THEN ?
                    ELSE ingested_at
                  END
                WHERE rowid=?
                """,
                (
                    _ts_num(ts),
                    workspace_key,
                    chosen.user_id,
                    bot_id,
                    username,
                    chosen.thread_ts,
                    is_reply,
                    chosen.subtype,
                    chosen.text,
                    chosen.search_text,
                    chosen.content_sha256,
                    len(versions),
                    chosen.edited_ts,
                    deleted,
                    reply_count,
                    latest_reply,
                    json.dumps(reply_users),
                    has_files,
                    has_links,
                    content_kind,
                    json.dumps(file_ids) if file_ids else None,
                    is_edit_artifact,
                    first_seen,
                    last_seen,
                    ingested_at,
                    ingested_at,
                    ingested_at,
                    rowid,
                ),
            )
        else:
            cur = self._conn.execute(
                """
                INSERT INTO messages(
                  channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
                  thread_ts, is_reply,
                  subtype, text, search_text, current_sha256, version_count, edited_ts,
                  deleted_state, reply_count, latest_reply, reply_users_json,
                  has_files, has_links, content_kind, file_ids_json, is_edit_artifact,
                  first_seen, last_seen, ingested_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    channel_id,
                    ts,
                    _ts_num(ts),
                    workspace_key,
                    chosen.user_id,
                    bot_id,
                    username,
                    chosen.thread_ts,
                    is_reply,
                    chosen.subtype,
                    chosen.text,
                    chosen.search_text,
                    chosen.content_sha256,
                    len(versions),
                    chosen.edited_ts,
                    deleted,
                    reply_count,
                    latest_reply,
                    json.dumps(reply_users),
                    has_files,
                    has_links,
                    content_kind,
                    json.dumps(file_ids) if file_ids else None,
                    is_edit_artifact,
                    first_seen,
                    last_seen,
                    ingested_at,
                ),
            )
            rowid = cur.lastrowid
        # Upsert files table from message payload + link message_files join rows.
        if file_ids:
            files_payload = raw_obj.get("files")
            by_id: dict[str, dict[str, Any]] = {}
            if isinstance(files_payload, list):
                for f in files_payload:
                    if isinstance(f, dict) and f.get("id"):
                        by_id[str(f["id"])] = f
            elif isinstance(files_payload, dict):
                for k, f in files_payload.items():
                    if isinstance(f, dict):
                        by_id[str(f.get("id") or k)] = f
            singular = raw_obj.get("file")
            if isinstance(singular, dict) and singular.get("id"):
                by_id.setdefault(str(singular["id"]), singular)
            for fid in file_ids:
                fobj = by_id.get(fid, {"id": fid})
                if not isinstance(fobj, dict):
                    fobj = {"id": fid}
                # Merge ID-only / partial refs into any already-stored file object
                # so re-sighting a message cannot wipe URLs and other metadata.
                fobj = self._merge_file_raw(fid, fobj)
                created_raw = fobj.get("created")
                created = float(created_raw) if isinstance(created_raw, (int, float)) else None
                self._upsert_file_row(
                    FileMeta(
                        file_id=fid,
                        workspace_key=workspace_key,
                        user_id=str(fobj["user"]) if fobj.get("user") else None,
                        name=fobj.get("name") if isinstance(fobj.get("name"), str) else None,
                        title=fobj.get("title") if isinstance(fobj.get("title"), str) else None,
                        mimetype=(
                            fobj.get("mimetype") if isinstance(fobj.get("mimetype"), str) else None
                        ),
                        filetype=(
                            fobj.get("filetype") if isinstance(fobj.get("filetype"), str) else None
                        ),
                        size=(
                            int(fobj["size"])
                            if isinstance(fobj.get("size"), (int, float))
                            else None
                        ),
                        preview_text=(
                            fobj.get("preview")
                            if isinstance(fobj.get("preview"), str)
                            else (
                                fobj.get("plain_text")
                                if isinstance(fobj.get("plain_text"), str)
                                else None
                            )
                        ),
                        raw=fobj,
                        created=created,
                    ),
                    hlc="0-0-reproject",
                    seen_at=last_seen,
                    commit=False,
                )
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO message_files(channel_id, ts, file_id)
                    VALUES (?, ?, ?)
                    """,
                    (channel_id, ts, fid),
                )
        author = chosen.user_id or bot_id or username or ""
        chan_name = channel_id
        crow = self._conn.execute(
            "SELECT name FROM channels WHERE channel_id=?", (channel_id,)
        ).fetchone()
        if crow and crow["name"]:
            chan_name = crow["name"]
        # Soft-exclude edit artifacts from FTS indexes
        if not is_edit_artifact:
            self._conn.execute(
                "INSERT INTO messages_fts(rowid, search_text, author, channel) VALUES (?, ?, ?, ?)",
                (rowid, chosen.search_text, author, chan_name),
            )
            self._conn.execute(
                "INSERT INTO messages_trigram(rowid, search_text) VALUES (?, ?)",
                (rowid, chosen.search_text),
            )
        # When projecting an edited original, soft-exclude any phantom at edited_ts
        # (covers sync order where the phantom landed before its peer).
        edited_values = {chosen.edited_ts} if chosen.edited_ts else set()
        for r in rows:
            if r["edited_ts"]:
                edited_values.add(r["edited_ts"])
        for ets in edited_values:
            self._mark_phantoms_for_edited_ts(channel_id, ets, chosen.user_id)

        # Coverage refresh belongs here so sync (reproject=False on ingest) still updates.
        roots: set[str] = set()
        if chosen.thread_ts:
            roots.add(chosen.thread_ts)
        if previous_thread_ts:
            roots.add(previous_thread_ts)
        if reply_count and reply_count > 0:
            roots.add(ts)
        # Always refresh the message's own root identity when it is a thread root.
        roots.add(chosen.thread_ts or ts)
        for root in roots:
            if root:
                self._refresh_thread_coverage(channel_id, root)

        meta = {
            "previous_thread_ts": previous_thread_ts,
            "is_new_msg": existing is None,
            "thread_ts": chosen.thread_ts,
            "deleted_state": deleted,
            "is_edit_artifact": bool(is_edit_artifact),
        }
        if commit:
            self._conn.commit()
            self.refresh_message_search_docs(
                channel_id,
                ts,
                previous_thread_ts=previous_thread_ts,
                is_new_msg=existing is None,
            )
        return meta

    def refresh_message_search_docs(
        self,
        channel_id: str,
        ts: str,
        *,
        previous_thread_ts: str | None = None,
        is_new_msg: bool | None = None,
        commit: bool = True,
    ) -> None:
        """Best-effort search_docs refresh after a durable message projection."""
        try:
            from slack_cache_mcp.search.docs import SearchDocsBuilder

            row = self._conn.execute(
                """
                SELECT thread_ts, deleted_state, text FROM messages
                WHERE channel_id=? AND ts=?
                """,
                (channel_id, ts),
            ).fetchone()
            if row is None:
                return
            builder = SearchDocsBuilder(self)
            thread_root = row["thread_ts"] or ts
            is_root = thread_root == ts
            deleted = row["deleted_state"] or "none"
            text_changed = True
            if deleted != "none":
                builder.drop_message_doc(channel_id, ts)
            else:
                _doc_id, text_changed = builder.upsert_message_doc(channel_id, ts)
            builder.refresh_aggregates(
                channel_id,
                thread_root,
                message_ts=ts,
                text_changed=text_changed or deleted != "none",
                previous_thread_ts=previous_thread_ts,
                is_new=bool(is_new_msg) if is_new_msg is not None else False,
            )
            if is_root:
                builder.refresh_reply_docs_after_parent_change(channel_id, ts)
            if commit:
                self._conn.commit()
        except Exception:
            # In transactional apply (commit=False), propagate so the outbox marker
            # rolls back and retry can rebuild search docs.
            if not commit:
                raise
            pass

    def resolve_workspace_key(self, workspace: str) -> str:
        """Resolve workspace key/name/domain case-insensitively; raise LookupError if unknown."""
        q = workspace.strip()
        if not q:
            raise LookupError("workspace is empty")
        row = self._conn.execute(
            """
            SELECT workspace_key FROM workspaces
            WHERE workspace_key=? COLLATE NOCASE
               OR name=? COLLATE NOCASE
               OR domain=? COLLATE NOCASE
            LIMIT 1
            """,
            (q, q, q),
        ).fetchone()
        if not row:
            raise LookupError(f"unknown workspace: {workspace!r}")
        return str(row["workspace_key"])

    def list_workspaces(self) -> list[dict[str, Any]]:
        rows = self._conn.execute("SELECT * FROM workspaces ORDER BY name").fetchall()
        out = []
        for r in rows:
            msg_count = self._conn.execute(
                f"SELECT COUNT(*) AS c FROM messages WHERE workspace_key=? AND {_NOT_EDIT_ARTIFACT}",
                (r["workspace_key"],),
            ).fetchone()["c"]
            ch_count = self._conn.execute(
                "SELECT COUNT(*) AS c FROM channels WHERE workspace_key=?",
                (r["workspace_key"],),
            ).fetchone()["c"]
            out.append(
                {
                    "key": r["workspace_key"],
                    "name": r["name"],
                    "domain": r["domain"],
                    "self_is_guest": bool(r["self_is_guest"]),
                    "channels_known": ch_count,
                    "messages": msg_count,
                }
            )
        return out

    def list_channels(
        self,
        *,
        workspace: str | None = None,
        query: str | None = None,
        kinds: list[str] | None = None,
        only_with_messages: bool = False,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = "SELECT c.* FROM channels c WHERE 1=1"
        params: list[Any] = []
        if workspace:
            wk = self.resolve_workspace_key(workspace)
            # Primary row or any channel_workspaces association (Slack Connect).
            sql += (
                " AND (c.workspace_key=? OR EXISTS ("
                "SELECT 1 FROM channel_workspaces cw "
                "WHERE cw.channel_id=c.channel_id AND cw.workspace_key=?))"
            )
            params.extend([wk, wk])
        if kinds:
            sql += f" AND c.kind IN ({','.join('?' for _ in kinds)})"
            params.extend(kinds)
        if query:
            sql += " AND (c.name LIKE ? OR c.channel_id=?)"
            params.extend([f"%{query}%", query])
        if only_with_messages:
            sql += (
                " AND EXISTS (SELECT 1 FROM messages m WHERE m.channel_id=c.channel_id"
                f" AND {_NOT_EDIT_ARTIFACT_M})"
            )
        sql += " ORDER BY c.name LIMIT ?"
        params.append(limit)
        rows = self._conn.execute(sql, params).fetchall()
        return [
            {
                "id": r["channel_id"],
                "name": r["name"],
                "kind": r["kind"],
                "workspace_key": r["workspace_key"],
                "is_ext_shared": bool(r["is_ext_shared"]),
            }
            for r in rows
        ]

    def _msg_dict(self, r: sqlite3.Row) -> dict[str, Any]:
        keys = set(r.keys())
        out: dict[str, Any] = {
            "channel_id": r["channel_id"],
            "ts": r["ts"],
            "workspace_key": r["workspace_key"],
            "user_id": r["user_id"],
            "thread_ts": r["thread_ts"],
            "text": r["text"],
            "subtype": r["subtype"],
            "edited_ts": r["edited_ts"],
            "deleted_state": r["deleted_state"],
            "version_count": r["version_count"],
            "ref": f"slk://{r['workspace_key']}/{r['channel_id']}/{r['ts']}",
        }
        if "bot_id" in keys and r["bot_id"]:
            out["bot_id"] = r["bot_id"]
        if "username" in keys and r["username"]:
            out["username"] = r["username"]
        if "content_kind" in keys and r["content_kind"]:
            out["content_kind"] = r["content_kind"]
        if "file_ids_json" in keys and r["file_ids_json"]:
            with contextlib.suppress(json.JSONDecodeError, TypeError):
                out["file_ids"] = json.loads(r["file_ids_json"])
        if "search_text" in keys and r["search_text"] and not r["text"]:
            # Surface blocks/attachments text when bare text was empty.
            out["text"] = r["search_text"]
        return out

    def get_message(
        self,
        *,
        channel: str,
        ts: str,
        versions: bool = False,
        include_edit_artifacts: bool = False,
    ) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM messages WHERE channel_id=? AND ts=?",
            (channel, ts),
        ).fetchone()
        if not row:
            return None
        if not include_edit_artifacts and int(row["is_edit_artifact"] or 0) == 1:
            return None
        out = self._msg_dict(row)
        if versions:
            vers = self._conn.execute(
                """
                SELECT content_sha256, edited_ts, is_deletion, source_rank, first_seen, last_seen, text
                FROM message_versions WHERE channel_id=? AND ts=?
                ORDER BY last_seen
                """,
                (channel, ts),
            ).fetchall()
            sights = self._conn.execute(
                """
                SELECT content_sha256, device_id, source, first_seen, last_seen, sightings
                FROM message_sightings WHERE channel_id=? AND ts=?
                """,
                (channel, ts),
            ).fetchall()
            out["versions"] = [dict(v) for v in vers]
            out["sightings"] = [dict(s) for s in sights]
        return out

    def read_channel(
        self,
        channel: str,
        *,
        after: str | float | None = None,
        before: str | float | None = None,
        since: str | float | None = None,
        until: str | float | None = None,
        cursor: str | None = None,
        limit: int = 50,
        order: str = "newest",
        include_replies: bool = False,
        tz: str | None = None,
    ) -> dict[str, Any]:
        """Paginated channel read with keyset cursor (issue #12 P0-2/P0-3).

        Bounds: since/after inclusive, until/before exclusive.
        Max ``limit`` is 200.
        """
        from slack_cache_mcp.timeparse import parse_time_param, resolved_bounds_dict

        lim = max(1, min(int(limit), _READ_CHANNEL_MAX_LIMIT))
        # Prefer since/until; after/before are deprecated aliases with same semantics.
        lower_raw = since if since is not None else after
        upper_raw = until if until is not None else before
        since_b = parse_time_param(lower_raw, tz=tz, end=False) if lower_raw is not None else None
        until_b = parse_time_param(upper_raw, tz=tz, end=False) if upper_raw is not None else None

        sql = f"SELECT * FROM messages WHERE channel_id=? AND {_NOT_EDIT_ARTIFACT}"
        params: list[Any] = [channel]
        if not include_replies:
            sql += " AND (thread_ts IS NULL OR thread_ts=ts)"
        if since_b is not None:
            sql += " AND ts_num >= ?"
            params.append(since_b.epoch)
        if until_b is not None:
            sql += " AND ts_num < ?"
            params.append(until_b.epoch)
        if cursor:
            cur_ts = _decode_ts_cursor(cursor)
            cur_num = _ts_num(cur_ts)
            if order == "newest":
                sql += " AND ts_num < ?"
            else:
                sql += " AND ts_num > ?"
            params.append(cur_num)
        sql += " ORDER BY ts_num " + ("DESC" if order == "newest" else "ASC")
        sql += " LIMIT ?"
        params.append(lim + 1)
        rows = list(self._conn.execute(sql, params).fetchall())
        has_more = len(rows) > lim
        page = rows[:lim]
        next_cursor = _encode_ts_cursor(page[-1]["ts"]) if has_more and page else None
        truncated = has_more or lim >= _READ_CHANNEL_MAX_LIMIT
        return {
            "messages": [self._msg_dict(r) for r in page],
            "next_cursor": next_cursor,
            "has_more": has_more,
            "truncated": truncated and has_more,
            "limit": lim,
            "resolved": resolved_bounds_dict(since=since_b, until=until_b, tz=tz),
        }

    def _fetch_thread_observations(
        self, channel_id: str, thread_ts: str, *, limit: int
    ) -> list[dict[str, Any]]:
        if limit <= 0:
            return []
        cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(thread_observations)").fetchall()
        }
        if not cols:
            return []
        if {"first_seen", "last_seen", "sightings"} <= cols:
            sql = """
                SELECT reply_count, latest_reply, reply_users_json, observed_at,
                       COALESCE(NULLIF(first_seen, ''), observed_at) AS first_seen,
                       COALESCE(NULLIF(last_seen, ''), observed_at) AS last_seen,
                       COALESCE(sightings, 1) AS sightings,
                       source
                FROM thread_observations
                WHERE channel_id=? AND thread_ts=?
                ORDER BY COALESCE(NULLIF(last_seen, ''), observed_at) DESC,
                         observed_at DESC
                LIMIT ?
            """
        else:
            # Schema-compatible fallback for unmigrated v8 (or older) read-only DBs.
            sql = """
                SELECT reply_count, latest_reply, reply_users_json, observed_at,
                       observed_at AS first_seen,
                       observed_at AS last_seen,
                       1 AS sightings,
                       source
                FROM thread_observations
                WHERE channel_id=? AND thread_ts=?
                ORDER BY observed_at DESC
                LIMIT ?
            """
        rows = [
            dict(r)
            for r in self._conn.execute(sql, (channel_id, thread_ts, limit)).fetchall()
        ]
        for row in rows:
            if row.get("reply_count") == 0 and _reply_count_is_unknown(
                0,
                thread_ts=thread_ts,
                latest_reply=row.get("latest_reply"),
                reply_users_json=row.get("reply_users_json"),
            ):
                row["reply_count"] = None
            for key in ("observed_at", "first_seen", "last_seen"):
                val = row.get(key)
                if isinstance(val, str) and val:
                    row[key] = _pad_bare_iso_z(val)
        return rows

    def get_thread(
        self,
        channel: str,
        thread_ts: str,
        *,
        limit: int = 200,
        max_observations: int = 20,
    ) -> dict[str, Any]:
        root = self.get_message(channel=channel, ts=thread_ts)
        lim = max(0, int(limit))
        # lim=0: metadata-only (empty page). lim>0: fetch lim+1 for has_more.
        fetch_n = 0 if lim == 0 else lim + 1
        reply_rows = list(
            self._conn.execute(
                f"""
                SELECT * FROM messages
                WHERE channel_id=? AND thread_ts=? AND ts!=?
                  AND {_NOT_EDIT_ARTIFACT}
                ORDER BY ts_num ASC LIMIT ?
                """,
                (channel, thread_ts, thread_ts, fetch_n),
            ).fetchall()
        )
        if lim == 0:
            replies = []
            # has_more decided after COUNT below.
            replies_has_more = False
        else:
            replies_has_more = len(reply_rows) > lim
            replies = reply_rows[:lim]
        captured_total = int(
            self._conn.execute(
                f"""
                SELECT COUNT(*) AS c FROM messages
                WHERE channel_id=? AND thread_ts=? AND ts!=?
                  AND {_NOT_EDIT_ARTIFACT}
                """,
                (channel, thread_ts, thread_ts),
            ).fetchone()["c"]
        )
        if lim == 0:
            replies_has_more = captured_total > 0
        meta = self._conn.execute(
            "SELECT * FROM threads WHERE channel_id=? AND thread_ts=?",
            (channel, thread_ts),
        ).fetchone()
        obs_lim = max(0, int(max_observations))
        observations = self._fetch_thread_observations(
            channel, thread_ts, limit=obs_lim
        )
        reported = meta["reply_count_reported"] if meta else None
        count_source = meta["count_source"] if meta else None
        coverage = (
            meta["coverage_state"]
            if meta and meta["coverage_state"]
            else _compute_coverage_state(
                reported,
                captured_total,
                last_reply_ts=meta["last_reply_ts"] if meta else None,
                reply_users=_parse_reply_users_json(
                    meta["reply_users_json"] if meta else None
                ),
            )
        )
        count_verified = _is_count_verified(
            coverage_state=coverage,
            count_source=count_source,
            reply_count_reported=reported,
            replies_captured=captured_total,
        )
        return {
            "root": root,
            "replies": [self._msg_dict(r) for r in replies],
            "missing_parent": root is None,
            "replies_captured": captured_total,
            "replies_returned": len(replies),
            "replies_has_more": replies_has_more,
            "reply_count_reported": reported,
            "reply_count_reported_source": (
                meta["reply_count_reported_source"] if meta else None
            ),
            "count_source": count_source,
            "count_verified": count_verified,
            "coverage_state": coverage,
            "reply_count_observed_at": (
                _pad_bare_iso_z(str(meta["reply_count_observed_at"]))
                if meta and meta["reply_count_observed_at"]
                else None
            ),
            "reply_count_last_seen": (
                _pad_bare_iso_z(str(meta["reply_count_last_seen"]))
                if meta and meta["reply_count_last_seen"]
                else None
            ),
            "observations": observations,
        }

    def get_context(
        self,
        channel: str,
        ts: str,
        *,
        before: int = 5,
        after: int = 5,
    ) -> dict[str, Any]:
        anchor = self.get_message(channel=channel, ts=ts)
        earlier = self._conn.execute(
            f"""
            SELECT * FROM messages WHERE channel_id=? AND ts_num < ?
              AND {_NOT_EDIT_ARTIFACT}
            ORDER BY ts_num DESC LIMIT ?
            """,
            (channel, _ts_num(ts), before),
        ).fetchall()
        later = self._conn.execute(
            f"""
            SELECT * FROM messages WHERE channel_id=? AND ts_num > ?
              AND {_NOT_EDIT_ARTIFACT}
            ORDER BY ts_num ASC LIMIT ?
            """,
            (channel, _ts_num(ts), after),
        ).fetchall()
        msgs = list(reversed([self._msg_dict(r) for r in earlier]))
        if anchor:
            msgs.append(anchor)
        msgs.extend(self._msg_dict(r) for r in later)
        return {
            "messages": msgs,
            "has_more_before": len(earlier) == before,
            "has_more_after": len(later) == after,
        }

    def resolve(
        self,
        name_or_id: str,
        *,
        kind: str = "any",
        workspace: str | None = None,
    ) -> list[dict[str, Any]]:
        raw = name_or_id.strip()
        q = raw.lstrip("#@")
        wants_dm = raw.startswith("@") or kind == "im"
        out: list[dict[str, Any]] = []
        if kind in ("any", "channel", "im"):
            sql = "SELECT * FROM channels WHERE channel_id=? OR name=? OR name LIKE ?"
            params: list[Any] = [q, q, f"%{q}%"]
            if workspace:
                sql += " AND workspace_key=?"
                params.append(workspace)
            for r in self._conn.execute(sql + " LIMIT 20", params).fetchall():
                conf = 1.0 if r["channel_id"] == q or r["name"] == q else 0.7
                out.append(
                    {
                        "id": r["channel_id"],
                        "kind": "channel",
                        "name": r["name"],
                        "workspace": r["workspace_key"],
                        "confidence": conf,
                    }
                )
            # PLAN §10.5: in:@user resolves to IM channel via im_user_id
            if wants_dm or kind in ("any", "im"):
                user_hits = self._conn.execute(
                    "SELECT user_id FROM users WHERE user_id=? OR name=? OR display_name=?",
                    (q, q, q),
                ).fetchall()
                user_ids = [r["user_id"] for r in user_hits] or ([q] if q.startswith("U") else [])
                for uid in user_ids:
                    im_sql = "SELECT * FROM channels WHERE kind='im' AND im_user_id=?"
                    im_params: list[Any] = [uid]
                    if workspace:
                        im_sql += " AND workspace_key=?"
                        im_params.append(workspace)
                    for r in self._conn.execute(im_sql + " LIMIT 5", im_params).fetchall():
                        out.append(
                            {
                                "id": r["channel_id"],
                                "kind": "channel",
                                "name": r["name"] or f"@{uid}",
                                "workspace": r["workspace_key"],
                                "confidence": 0.95,
                            }
                        )
        if kind in ("any", "user"):
            sql = "SELECT * FROM users WHERE user_id=? OR name=? OR display_name=? OR real_name LIKE ?"
            params = [q, q, q, f"%{q}%"]
            for r in self._conn.execute(sql + " LIMIT 20", params).fetchall():
                conf = 1.0 if r["user_id"] == q or r["name"] == q else 0.6
                out.append(
                    {
                        "id": r["user_id"],
                        "kind": "user",
                        "name": r["display_name"] or r["name"],
                        "workspace": workspace,
                        "confidence": conf,
                    }
                )
        if kind in ("any", "workspace"):
            for r in self._conn.execute(
                "SELECT * FROM workspaces WHERE workspace_key=? OR name=? OR domain=?",
                (q, q, q),
            ).fetchall():
                out.append(
                    {
                        "id": r["workspace_key"],
                        "kind": "workspace",
                        "name": r["name"],
                        "workspace": r["workspace_key"],
                        "confidence": 1.0,
                    }
                )
        out.sort(key=lambda x: -x["confidence"])
        return out

    def get_user(self, user: str, workspace: str | None = None) -> dict[str, Any] | None:
        row = self._conn.execute("SELECT * FROM users WHERE user_id=?", (user,)).fetchone()
        if not row:
            # try name
            row = self._conn.execute(
                "SELECT * FROM users WHERE name=? OR display_name=?",
                (user, user),
            ).fetchone()
        if not row:
            return None
        wss = [
            r["workspace_key"]
            for r in self._conn.execute(
                "SELECT workspace_key FROM user_workspaces WHERE user_id=?",
                (row["user_id"],),
            ).fetchall()
        ]
        return {
            "id": row["user_id"],
            "name": row["name"],
            "real_name": row["real_name"],
            "display_name": row["display_name"],
            "is_bot": bool(row["is_bot"]),
            "is_restricted": bool(row["is_restricted"]),
            "is_ultra_restricted": bool(row["is_ultra_restricted"]),
            "is_external": bool(row["is_external"]),
            "workspaces": wss,
        }

    def cache_status(
        self, workspace: str | None = None, channel: str | None = None
    ) -> dict[str, Any]:
        snap = self._conn.execute(
            "SELECT * FROM snapshots ORDER BY started_at DESC LIMIT 1"
        ).fetchone()
        msg_sql = f"SELECT COUNT(*) AS c FROM messages WHERE {_NOT_EDIT_ARTIFACT}"
        params: list[Any] = []
        wk: str | None = None
        if workspace:
            try:
                wk = self.resolve_workspace_key(workspace)
            except LookupError:
                wk = workspace
            msg_sql += " AND workspace_key=?"
            params.append(wk)
        count = self._conn.execute(msg_sql, params).fetchone()["c"]
        ea_sql = "SELECT COUNT(*) AS c FROM messages WHERE COALESCE(is_edit_artifact,0)=1"
        ea_params: list[Any] = []
        if wk is not None:
            ea_sql += " AND workspace_key=?"
            ea_params.append(wk)
        edit_artifacts = self._conn.execute(ea_sql, ea_params).fetchone()["c"]
        gens = self._conn.execute("SELECT COUNT(*) AS c FROM state_generations").fetchone()["c"]
        suspected = self._conn.execute(
            f"SELECT COUNT(*) AS c FROM messages WHERE deleted_state='suspected' AND {_NOT_EDIT_ARTIFACT}"
        ).fetchone()["c"]
        deleted = self._conn.execute(
            f"SELECT COUNT(*) AS c FROM messages WHERE deleted_state='deleted' AND {_NOT_EDIT_ARTIFACT}"
        ).fetchone()["c"]
        coverage_n = self._conn.execute("SELECT COUNT(*) AS c FROM coverage_ranges").fetchone()["c"]
        # Change metrics: recent snapshot stats
        recent = self._conn.execute(
            """
            SELECT trigger, COUNT(*) AS c,
                   SUM(states_decoded) AS states,
                   SUM(COALESCE(json_extract(stats_json, '$.generations_new'), 0)) AS gens_new
            FROM snapshots
            WHERE finished_at IS NOT NULL
            GROUP BY trigger
            """
        ).fetchall()
        by_trigger = {
            r["trigger"]: {
                "snapshots": r["c"],
                "states_decoded": r["states"],
            }
            for r in recent
        }
        channel_block: dict[str, Any] | None = None
        if channel:
            st = self._conn.execute(
                "SELECT * FROM channel_status WHERE channel_id=?", (channel,)
            ).fetchone()
            ranges = self._conn.execute(
                "SELECT start_ts, end_ts, contiguous_to_latest FROM coverage_ranges WHERE channel_id=?",
                (channel,),
            ).fetchall()
            channel_block = {
                "status": dict(st) if st else None,
                "coverage_ranges": [dict(r) for r in ranges],
            }
        devices = []
        for d in self.list_devices():
            sightings = self._conn.execute(
                "SELECT COUNT(*) AS c FROM message_sightings WHERE device_id=?",
                (d["device_id"],),
            ).fetchone()["c"]
            changes = self._conn.execute(
                "SELECT COUNT(*) AS c FROM change_log WHERE device_id=?",
                (d["device_id"],),
            ).fetchone()["c"]
            devices.append(
                {
                    "device_id": d["device_id"],
                    "label": d["label"],
                    "has_public_key": bool(d.get("public_key")),
                    "sightings": sightings,
                    "change_log_rows": changes,
                }
            )
        from slack_cache_mcp.sync.state_hash import compute_state_hash

        try:
            state_hash = compute_state_hash(self)
        except Exception:
            state_hash = None
        sources = [
            {
                "source_id": r["source_id"],
                "kind": r["kind"],
                "path_hint": r["path_hint"],
                "first_seen": r["first_seen"],
                "last_seen": r["last_seen"],
            }
            for r in self._conn.execute(
                """
                SELECT source_id, kind, path_hint, first_seen, last_seen
                FROM sources
                ORDER BY kind, path_hint
                """
            ).fetchall()
        ]
        hist_errors = self._historical_error_classes()
        hist_errors_last_run = self._historical_error_classes_last_run()
        yield_report = self.source_yield_report()
        hist_sources = [
            y
            for y in yield_report
            if "historical" in str(y.get("source_name") or "")
        ]
        # Distinct historical records (not the sum of per-run totals).
        hist_distinct = self._conn.execute(
            """
            SELECT COUNT(DISTINCT channel_id || '|' || ts) AS c
            FROM message_sightings
            WHERE source LIKE '%historical%'
            """
        ).fetchone()
        hist_distinct_n = int(hist_distinct["c"] or 0) if hist_distinct else 0
        errors_lifetime = sum(int(y.get("errors_lifetime") or 0) for y in hist_sources)
        classified_lifetime = sum(int(c.get("count") or 0) for c in hist_errors)
        if errors_lifetime > classified_lifetime:
            hist_errors = list(hist_errors) + [
                {
                    "class": "unclassified",
                    "count": errors_lifetime - classified_lifetime,
                }
            ]
        historical_metrics = {
            "messages": hist_distinct_n,
            "messages_sum_of_runs": sum(int(y.get("messages") or 0) for y in hist_sources),
            "messages_new": sum(int(y.get("messages_new") or 0) for y in hist_sources),
            "messages_matched": sum(int(y.get("messages_matched") or 0) for y in hist_sources),
            "messages_last_run": sum(int(y.get("messages_last_run") or 0) for y in hist_sources),
            "messages_new_last_run": sum(
                int(y.get("messages_new_last_run") or 0) for y in hist_sources
            ),
            "messages_matched_last_run": sum(
                int(y.get("messages_matched_last_run") or 0) for y in hist_sources
            ),
            "errors_last_run": sum(int(y.get("errors_last_run") or 0) for y in hist_sources),
            "errors_lifetime": errors_lifetime,
            "hard_errors_last_run": sum(
                int(y.get("hard_errors_last_run") or 0) for y in hist_sources
            ),
            "hard_errors_lifetime": sum(
                int(y.get("hard_errors_lifetime") or 0) for y in hist_sources
            ),
            "error_classes_last_run": hist_errors_last_run,
            "error_classes_lifetime": hist_errors,
        }
        # Per-workspace last_new_generation_at + staleness warning.
        gen_rows = self._conn.execute(
            """
            SELECT workspace_key, MAX(first_seen) AS last_new_generation_at
            FROM state_generations
            GROUP BY workspace_key
            """
        ).fetchall()
        last_new_by_ws = {
            str(r["workspace_key"]): str(r["last_new_generation_at"])
            for r in gen_rows
            if r["last_new_generation_at"]
        }
        latest_gen_at = max(last_new_by_ws.values()) if last_new_by_ws else None
        staleness_warning: str | None = None
        if latest_gen_at:
            try:
                latest_dt = datetime.fromisoformat(latest_gen_at.replace("Z", "+00:00"))
                age_h = (datetime.now(UTC) - latest_dt).total_seconds() / 3600.0
                if age_h >= 24:
                    staleness_warning = (
                        f"No new state generation since {latest_gen_at} "
                        f"({age_h:.1f}h ago)"
                    )
            except ValueError:
                pass
        scoped_gen = last_new_by_ws.get(wk) if wk is not None else latest_gen_at
        return {
            "messages": count,
            "edit_artifacts": edit_artifacts,
            "workspaces": len(self.list_workspaces()),
            "state_generations": gens,
            "deleted": deleted,
            "suspected": suspected,
            "coverage_ranges": coverage_n,
            "snapshots_by_trigger": by_trigger,
            "last_snapshot": dict(snap) if snap else None,
            # Keep channel as the caller-provided channel id (stable type: str|None)
            "channel": channel,
            # Provide structured per-channel info separately (stable type: dict|None)
            "channel_status": channel_block,
            "devices": devices,
            "sources": sources,
            "state_hash": state_hash,
            "schema_version": SCHEMA_VERSION,
            "source_yield": yield_report,
            "historical_error_classes": hist_errors,
            "historical_error_classes_last_run": hist_errors_last_run,
            "historical_metrics": historical_metrics,
            "last_new_generation_at": scoped_gen,
            "last_new_generation_by_workspace": last_new_by_ws,
            "staleness_warning": staleness_warning,
        }

    def _latest_cycle_snapshot_ids(self) -> set[str]:
        """Return all snapshot_ids belonging to the most recent snapshot cycle."""
        # Exclude auto_sighting and recovered_orphan placeholders so they never
        # outrank a real capture cycle in last-run metrics (issue #25 R6).
        latest = self._conn.execute(
            """
            SELECT snapshot_id, stats_json
            FROM snapshots
            WHERE COALESCE(trigger, '') NOT IN ('auto_sighting', 'recovered_orphan')
            ORDER BY COALESCE(started_at, '') DESC, rowid DESC
            LIMIT 1
            """
        ).fetchone()
        if latest is None:
            return set()
        latest_id = str(latest["snapshot_id"])
        latest_cycle: str | None = None
        with contextlib.suppress(TypeError, json.JSONDecodeError):
            parsed = json.loads(str(latest["stats_json"] or "{}"))
            if isinstance(parsed, dict) and parsed.get("cycle_id"):
                latest_cycle = str(parsed["cycle_id"])
        if not latest_cycle:
            return {latest_id}
        rows = self._conn.execute(
            """
            SELECT snapshot_id
            FROM snapshots
            WHERE COALESCE(trigger, '') NOT IN ('auto_sighting', 'recovered_orphan')
              AND json_valid(stats_json)
              AND json_extract(stats_json, '$.cycle_id') = ?
            """,
            (latest_cycle,),
        ).fetchall()
        return {str(r["snapshot_id"]) for r in rows} or {latest_id}

    def _rank_error_classes(
        self, totals: dict[str, int], *, limit: int = 10
    ) -> list[dict[str, Any]]:
        """Return top classes plus an ``other`` bucket so residuals stay classified."""
        ranked = sorted(totals.items(), key=lambda kv: -kv[1])
        top = ranked[:limit]
        rest = sum(v for _, v in ranked[limit:])
        out = [{"class": k, "count": v} for k, v in top]
        if rest:
            out.append({"class": "other", "count": rest})
        return out

    def _historical_error_classes(self, *, limit: int = 10) -> list[dict[str, Any]]:
        """Top decode-error classes from source_yield extras (lifetime)."""
        totals: dict[str, int] = {}
        for row in self._conn.execute(
            """
            SELECT extras_json FROM source_yield
            WHERE source_name LIKE '%historical%'
               OR source_name LIKE 'idb.%'
               OR source_name LIKE 'edge.idb.%'
            """
        ).fetchall():
            with contextlib.suppress(TypeError, json.JSONDecodeError):
                extras = json.loads(row["extras_json"] or "{}")
                classes = extras.get("error_classes") if isinstance(extras, dict) else None
                if isinstance(classes, dict):
                    for k, v in classes.items():
                        with contextlib.suppress(TypeError, ValueError):
                            totals[str(k)] = totals.get(str(k), 0) + int(v)
        return self._rank_error_classes(totals, limit=limit)

    def _historical_error_classes_last_run(
        self, *, limit: int = 10
    ) -> list[dict[str, Any]]:
        """Top decode-error classes across all snapshots in the latest cycle."""
        cycle_snaps = sorted(self._latest_cycle_snapshot_ids())
        if not cycle_snaps:
            return []
        placeholders = ",".join("?" for _ in cycle_snaps)
        totals: dict[str, int] = {}
        for row in self._conn.execute(
            f"""
            SELECT extras_json FROM source_yield
            WHERE snapshot_id IN ({placeholders})
              AND (
                source_name LIKE '%historical%'
                OR source_name LIKE 'idb.%'
                OR source_name LIKE 'edge.idb.%'
              )
            """,
            cycle_snaps,
        ).fetchall():
            with contextlib.suppress(TypeError, json.JSONDecodeError):
                extras = json.loads(row["extras_json"] or "{}")
                classes = extras.get("error_classes") if isinstance(extras, dict) else None
                if isinstance(classes, dict):
                    for k, v in classes.items():
                        with contextlib.suppress(TypeError, ValueError):
                            totals[str(k)] = totals.get(str(k), 0) + int(v)
        return self._rank_error_classes(totals, limit=limit)

    def search_fts(
        self,
        match_sql: str,
        *,
        limit: int,
        filters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        filt = dict(filters or {})
        if "deleted_mode" not in filt:
            filt["deleted_mode"] = "include" if filt.get("include_deleted") else "exclude"
        clause, fparams = _filter_clause(filt)
        sql = f"""
        SELECT m.*, bm25(messages_fts) AS rank
        FROM messages_fts
        JOIN messages m ON m.rowid = messages_fts.rowid
        WHERE messages_fts MATCH ?
        {clause}
        ORDER BY rank LIMIT ?
        """
        params: list[Any] = [match_sql, *fparams, limit]
        try:
            rows = self._conn.execute(sql, params).fetchall()
        except sqlite3.OperationalError:
            return []
        return [{**self._msg_dict(r), "score": -float(r["rank"])} for r in rows]

    def search_trigram(
        self,
        needle: str,
        *,
        limit: int,
        filters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        filt = dict(filters or {})
        if "deleted_mode" not in filt:
            filt["deleted_mode"] = "include" if filt.get("include_deleted") else "exclude"
        clause, fparams = _filter_clause(filt)
        q = '"' + needle.replace('"', "") + '"'
        sql = f"""
        SELECT m.*
        FROM messages_trigram
        JOIN messages m ON m.rowid = messages_trigram.rowid
        WHERE messages_trigram MATCH ?
        {clause}
        LIMIT ?
        """
        params: list[Any] = [q, *fparams, limit]
        try:
            rows = self._conn.execute(sql, params).fetchall()
        except sqlite3.OperationalError:
            return []
        return [self._msg_dict(r) for r in rows]

    def search_filtered(
        self,
        *,
        limit: int,
        filters: dict[str, Any] | None = None,
        order: str = "DESC",
    ) -> list[dict[str, Any]]:
        """Filter-only search when the query has operators but no free text."""
        filt = dict(filters or {})
        if "deleted_mode" not in filt:
            filt["deleted_mode"] = "include" if filt.get("include_deleted") else "exclude"
        clause, fparams = _filter_clause(filt)
        direction = "ASC" if str(order).upper() == "ASC" else "DESC"
        sql = f"""
        SELECT m.*
        FROM messages m
        WHERE 1=1
        {clause}
        ORDER BY m.ts_num {direction}
        LIMIT ?
        """
        rows = self._conn.execute(sql, [*fparams, limit]).fetchall()
        return [self._msg_dict(r) for r in rows]

    def _nonstub_channel_payloads(self, channel_id: str) -> list[dict[str, Any]]:
        """Return non-stub channel change_log payloads ordered by row HLC (desc).

        ``seq`` is local arrival order and is not used — sync can insert an older
        peer fact after a newer one.

        Association-repair rows (``workspace_keys_reset``) are excluded: they
        snapshot the current primary and must not rank as directory evidence
        when that primary was still stub-poisoned.
        """
        from slack_cache_mcp.ingest.hlc import parse_hlc

        scored: list[tuple[tuple[int, int, str], dict[str, Any]]] = []
        for log in self._conn.execute(
            """
            SELECT hlc, payload_json FROM change_log
            WHERE entity='channel' AND entity_key=?
            """,
            (channel_id,),
        ):
            try:
                payload = json.loads(log["payload_json"] or "{}")
            except json.JSONDecodeError:
                continue
            if not isinstance(payload, dict):
                continue
            # Ignore association-repair snapshots — they may re-emit a wrong
            # primary after stub field-LWW; original observations stay below.
            if payload.get("workspace_keys_reset"):
                continue
            raw_candidate = payload.get("raw")
            praw: dict[str, Any] = raw_candidate if isinstance(raw_candidate, dict) else {}
            if praw.get("isNonExistent") or praw.get("is_non_existent"):
                continue
            if not payload.get("name") and str(payload.get("kind") or "unknown") == "unknown":
                continue
            hlc_s = str(log["hlc"] or "")
            try:
                score = parse_hlc(hlc_s)
            except ValueError:
                score = (0, 0, hlc_s)
            scored.append((score, payload))
        scored.sort(key=lambda item: item[0], reverse=True)
        return [payload for _score, payload in scored]

    @staticmethod
    def _payload_observed_workspace(payload: dict[str, Any]) -> str | None:
        """Workspace that extracted the channel; fall back for older log rows.

        Prefer ``observed_workspace_key`` over merged ``workspace_key``: after stub
        field-LWW, a real upsert can log observed=EHOME with workspace_key still
        poisoned (EOTHER). Treating the merged key as observation evidence would
        keep the poison in ``allowed`` and skip primary restore.
        """
        observed = payload.get("observed_workspace_key")
        if isinstance(observed, str) and observed:
            return observed
        primary = payload.get("workspace_key")
        if isinstance(primary, str) and primary:
            return primary
        return None

    def _stub_observed_workspaces(self, channel_id: str) -> set[str]:
        """Workspaces that only appeared via isNonExistent stub channel facts."""
        out: set[str] = set()
        for log in self._conn.execute(
            """
            SELECT payload_json FROM change_log
            WHERE entity='channel' AND entity_key=?
            """,
            (channel_id,),
        ):
            try:
                payload = json.loads(log["payload_json"] or "{}")
            except json.JSONDecodeError:
                continue
            if not isinstance(payload, dict):
                continue
            raw_candidate = payload.get("raw")
            praw: dict[str, Any] = raw_candidate if isinstance(raw_candidate, dict) else {}
            if not (praw.get("isNonExistent") or praw.get("is_non_existent")):
                continue
            key = self._payload_observed_workspace(payload)
            if key:
                out.add(key)
        return out

    def _workspace_keys_from_payloads(
        self, payloads: list[dict[str, Any]], *, stub_workspaces: set[str] | None = None
    ) -> list[str]:
        """Collect workspaces from non-stub sightings.

        Prefer ``observed_workspace_key`` (the workspace that extracted the channel).
        Fall back to primary ``workspace_key`` for older log rows. Also keep
        ``workspace_keys`` entries that are not known stub-only workspaces so
        legitimate shared-channel memberships from backfill survive rebuild.
        """
        banned = stub_workspaces or set()
        keys: list[str] = []
        seen: set[str] = set()

        def _add(wk: object) -> None:
            if isinstance(wk, str) and wk and wk not in seen and wk not in banned:
                seen.add(wk)
                keys.append(wk)

        for payload in payloads:
            _add(self._payload_observed_workspace(payload))
            for item in payload.get("workspace_keys") or []:
                _add(item)
        return keys

    def _replace_channel_workspaces(self, channel_id: str, workspace_keys: list[str]) -> None:
        self._conn.execute("DELETE FROM channel_workspaces WHERE channel_id=?", (channel_id,))
        for wk in workspace_keys:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO channel_workspaces(channel_id, workspace_key)
                VALUES (?, ?)
                """,
                (channel_id, wk),
            )

    def _force_restore_channel_from_payload(
        self,
        *,
        channel_id: str,
        good: dict[str, Any],
        hlc: str,
        device_id: str,
        allowed: list[str],
    ) -> list[str]:
        """Overwrite directory fields from ``good`` and reset associations."""
        seen_at = str(good.get("last_seen") or good.get("first_seen") or _utc_now())
        raw_candidate = good.get("raw")
        raw_obj: dict[str, Any] = raw_candidate if isinstance(raw_candidate, dict) else {}
        # Prefer observation provenance: merged workspace_key may still be stub-
        # poisoned after a real upsert that lost field-LWW on that column.
        restore_wk = self._payload_observed_workspace(good) or str(good.get("workspace_key") or "")
        ch = Channel(
            channel_id=channel_id,
            workspace_key=restore_wk,
            context_team_id=good.get("context_team_id"),
            name=good.get("name"),
            kind=str(good.get("kind") or "unknown"),
            is_ext_shared=bool(good.get("is_ext_shared")),
            is_archived=bool(good.get("is_archived")),
            is_member=bool(good.get("is_member")),
            topic=good.get("topic"),
            purpose=good.get("purpose"),
            im_user_id=good.get("im_user_id"),
            raw=raw_obj,
        )
        field_hlcs = {
            "workspace_key": hlc,
            "name": hlc,
            "topic": hlc,
            "purpose": hlc,
            "im_user_id": hlc,
            "context_team_id": hlc,
            _REPAIR_HLC_KEY: hlc,
        }
        self.upsert_channel(
            ch,
            hlc,
            seen_at,
            device_id=device_id,
            write_change_log=False,
            hlc_lww=True,
            commit=False,
            incoming_field_hlcs=field_hlcs,
            force_fields=True,
        )
        keys = list(allowed)
        if ch.workspace_key and ch.workspace_key not in keys:
            keys.append(ch.workspace_key)
        self._replace_channel_workspaces(channel_id, keys)
        self._emit_channel_association_repair(
            channel_id=channel_id,
            device_id=device_id,
            hlc=hlc,
            workspace_keys=keys,
        )
        return keys

    def _emit_channel_association_repair(
        self,
        *,
        channel_id: str,
        device_id: str,
        hlc: str,
        workspace_keys: list[str],
    ) -> None:
        stored = self._conn.execute(
            "SELECT * FROM channels WHERE channel_id=?", (channel_id,)
        ).fetchone()
        if stored is None:
            return
        # Persist association-repair marker so older peer repairs / legacy unions
        # cannot undo this reset (distinct from directory clock_repair).
        field_hlcs = _load_field_hlcs(stored["field_hlcs_json"])
        prev_assoc = field_hlcs.get(_ASSOC_REPAIR_HLC_KEY)
        if not prev_assoc or _hlc_dominates(hlc, prev_assoc):
            field_hlcs[_ASSOC_REPAIR_HLC_KEY] = hlc
            field_hlcs[_REPAIR_HLC_KEY] = hlc
            self._conn.execute(
                "UPDATE channels SET field_hlcs_json=? WHERE channel_id=?",
                (_dump_field_hlcs(field_hlcs), channel_id),
            )
            stored = self._conn.execute(
                "SELECT * FROM channels WHERE channel_id=?", (channel_id,)
            ).fetchone()
            if stored is None:
                return
        aliases = [
            {"name": row["name"], "first_seen": row["first_seen"]}
            for row in self._conn.execute(
                "SELECT name, first_seen FROM channel_aliases WHERE channel_id=?",
                (channel_id,),
            ).fetchall()
        ]
        try:
            raw_obj = json.loads(stored["raw_json"] or "{}")
        except json.JSONDecodeError:
            raw_obj = {}
        if not isinstance(raw_obj, dict):
            raw_obj = {}
        self.append_entity_change(
            hlc=hlc,
            device_id=device_id,
            entity="channel",
            entity_key=channel_id,
            payload={
                "channel_id": channel_id,
                "workspace_key": stored["workspace_key"],
                "workspace_keys": workspace_keys,
                "workspace_keys_reset": True,
                "aliases": [a["name"] for a in aliases],
                "alias_records": aliases,
                "context_team_id": stored["context_team_id"],
                "name": stored["name"],
                "kind": stored["kind"],
                "is_ext_shared": bool(stored["is_ext_shared"]),
                "is_archived": bool(stored["is_archived"]),
                "is_member": bool(stored["is_member"]),
                "topic": stored["topic"],
                "purpose": stored["purpose"],
                "im_user_id": stored["im_user_id"],
                "raw": raw_obj,
                "first_seen": stored["first_seen"],
                "last_seen": stored["last_seen"],
                "field_hlcs": {
                    k: v
                    for k, v in _load_field_hlcs(stored["field_hlcs_json"]).items()
                    if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
                },
                "clock_epoch": self.directory_clock_epoch(),
                "clock_repair": True,
            },
        )

    def repair_nonexistent_channel_stubs(
        self,
        *,
        device_id: str | None = None,
        commit: bool = True,
    ) -> dict[str, int]:
        """Restore stub-poisoned channels and drop stub-only workspace associations.

        Prefers the latest non-stub ``channel`` change_log payload for directory
        fields (association-repair snapshots excluded). Stub-only rows with no
        messages are deleted. Non-stub rows whose primary ``workspace_key`` is
        outside allowed evidence (stub field-LWW residue) are restored the same
        way. ``channel_workspaces`` is reset from non-stub evidence and peers
        receive ``workspace_keys_reset`` + ``clock_repair``.
        """
        from slack_cache_mcp.ingest.hlc import HLC

        restored = 0
        deleted = 0
        skipped = 0
        associations_fixed = 0
        if device_id is None:
            raise ValueError(
                "repair_nonexistent_channel_stubs requires the local device_id "
                "(pass ensure_local_device(...).device_id) so clock_repair outbox exports"
            )
        clock = HLC(device_id)
        # Dominate recent log HLCs and every channel row clock (sync can reorder seq).
        for row in self._conn.execute("SELECT hlc FROM change_log ORDER BY seq DESC LIMIT 256"):
            if row["hlc"]:
                clock.observe(str(row["hlc"]))
        for row in self._conn.execute("SELECT updated_hlc FROM channels"):
            if row["updated_hlc"]:
                clock.observe(str(row["updated_hlc"]))

        for crow in self._conn.execute("SELECT * FROM channels").fetchall():
            cid = crow["channel_id"]
            try:
                raw_obj = json.loads(crow["raw_json"] or "{}")
            except json.JSONDecodeError:
                raw_obj = {}
            if not isinstance(raw_obj, dict):
                raw_obj = {}
            is_stub = bool(raw_obj.get("isNonExistent") or raw_obj.get("is_non_existent"))
            payloads = self._nonstub_channel_payloads(cid)
            good = payloads[0] if payloads else None
            stub_ws = self._stub_observed_workspaces(cid)
            # Only ban workspaces that never appear as a real non-stub observation.
            # Use observation provenance only — merged workspace_key can still be
            # stub-poisoned after a real upsert (see _payload_observed_workspace).
            nonstub_observed: set[str] = set()
            for payload in payloads:
                key = self._payload_observed_workspace(payload)
                if key:
                    nonstub_observed.add(key)
            stub_only = stub_ws - nonstub_observed
            allowed = self._workspace_keys_from_payloads(payloads, stub_workspaces=stub_only)
            if not allowed and crow["workspace_key"] and not is_stub:
                allowed = [str(crow["workspace_key"])]

            if is_stub:
                if good is None:
                    msg_n = self._conn.execute(
                        "SELECT COUNT(*) AS c FROM messages WHERE channel_id=?",
                        (cid,),
                    ).fetchone()["c"]
                    if msg_n == 0:
                        self._conn.execute(
                            "DELETE FROM channel_workspaces WHERE channel_id=?", (cid,)
                        )
                        self._conn.execute("DELETE FROM channel_aliases WHERE channel_id=?", (cid,))
                        self._conn.execute("DELETE FROM channel_status WHERE channel_id=?", (cid,))
                        self._conn.execute("DELETE FROM channels WHERE channel_id=?", (cid,))
                        deleted += 1
                    else:
                        skipped += 1
                    continue

                if crow["updated_hlc"]:
                    clock.observe(str(crow["updated_hlc"]))
                hlc = clock.now()
                allowed = self._force_restore_channel_from_payload(
                    channel_id=cid,
                    good=good,
                    hlc=hlc,
                    device_id=device_id,
                    allowed=allowed,
                )
                restored += 1
                continue

            # Non-stub row: restore primary if stub field-LWW left workspace_key
            # outside allowed evidence, then drop stub-only associations.
            if not payloads:
                continue
            primary = str(crow["workspace_key"] or "")
            primary_bad = bool(primary) and (primary not in allowed or primary in stub_only)
            if primary_bad and good is not None:
                if crow["updated_hlc"]:
                    clock.observe(str(crow["updated_hlc"]))
                hlc = clock.now()
                allowed = self._force_restore_channel_from_payload(
                    channel_id=cid,
                    good=good,
                    hlc=hlc,
                    device_id=device_id,
                    allowed=allowed,
                )
                restored += 1
                continue

            current = {
                row["workspace_key"]
                for row in self._conn.execute(
                    "SELECT workspace_key FROM channel_workspaces WHERE channel_id=?",
                    (cid,),
                )
            }
            if crow["updated_hlc"]:
                clock.observe(str(crow["updated_hlc"]))
            hlc = clock.now()
            if current != set(allowed):
                self._replace_channel_workspaces(cid, allowed)
                associations_fixed += 1
            elif not stub_ws:
                continue
            # Associations already clean, but stub history exists: still stamp
            # _assoc_repair_hlc so later legacy workspace_keys unions cannot re-add stubs.
            self._emit_channel_association_repair(
                channel_id=cid,
                device_id=device_id,
                hlc=hlc,
                workspace_keys=allowed,
            )

        if commit:
            self._conn.commit()
        return {
            "restored": restored,
            "deleted": deleted,
            "skipped": skipped,
            "associations_fixed": associations_fixed,
        }

    def rebuild_fts(self) -> dict[str, int]:
        """Rebuild messages_fts and messages_trigram from the current messages view."""
        self._conn.execute("DELETE FROM messages_fts")
        self._conn.execute("DELETE FROM messages_trigram")
        rows = self._conn.execute(
            "SELECT rowid, search_text, user_id, channel_id FROM messages"
        ).fetchall()
        n = 0
        for r in rows:
            chan = r["channel_id"]
            crow = self._conn.execute(
                "SELECT name FROM channels WHERE channel_id=?", (chan,)
            ).fetchone()
            chan_name = crow["name"] if crow and crow["name"] else chan
            self._conn.execute(
                "INSERT INTO messages_fts(rowid, search_text, author, channel) VALUES (?, ?, ?, ?)",
                (r["rowid"], r["search_text"], r["user_id"] or "", chan_name),
            )
            self._conn.execute(
                "INSERT INTO messages_trigram(rowid, search_text) VALUES (?, ?)",
                (r["rowid"], r["search_text"]),
            )
            n += 1
        self._conn.commit()
        return {"rows": n}

    def embedding_coverage(self) -> dict[str, Any]:
        from slack_cache_mcp.store.sqlite.vec import try_load_sqlite_vec

        vec_ok = try_load_sqlite_vec(self._conn)
        has_docs = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='search_docs'"
        ).fetchone()
        has_vec = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='docs_vec'"
        ).fetchone()
        has_blob = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='doc_embeddings'"
        ).fetchone()
        pending = embedded = 0
        if has_docs:
            pending = int(
                self._conn.execute(
                    "SELECT COUNT(*) AS c FROM search_docs WHERE embedded_model IS NULL"
                ).fetchone()["c"]
            )
            embedded = int(
                self._conn.execute(
                    "SELECT COUNT(*) AS c FROM search_docs WHERE embedded_model IS NOT NULL"
                ).fetchone()["c"]
            )
        return {
            "vec_available": bool(has_docs and (has_blob or (vec_ok and has_vec))),
            "sqlite_vec": bool(vec_ok and has_vec),
            "pending": pending,
            "embedded": embedded,
        }

    def _merge_file_raw(self, file_id: str, incoming: dict[str, Any]) -> dict[str, Any]:
        """Merge a (possibly ID-only) file payload into any stored raw_json."""
        row = self._conn.execute(
            "SELECT raw_json FROM files WHERE file_id=?", (file_id,)
        ).fetchone()
        if not row or not row["raw_json"]:
            out = dict(incoming)
            out.setdefault("id", file_id)
            return out
        try:
            prev = json.loads(row["raw_json"])
        except (TypeError, json.JSONDecodeError):
            prev = {}
        if not isinstance(prev, dict):
            prev = {}
        merged = dict(prev)
        for k, v in incoming.items():
            if v is not None:
                merged[k] = v
        merged.setdefault("id", file_id)
        return merged

    def _upsert_file_row(
        self, f: FileMeta, hlc: str, seen_at: str, *, commit: bool = False
    ) -> None:
        # Preserve richer stored raw when the incoming object is a bare id stub.
        merged_raw = self._merge_file_raw(f.file_id, f.raw if isinstance(f.raw, dict) else {})
        raw = json.dumps(merged_raw, ensure_ascii=False)
        self._conn.execute(
            """
            INSERT INTO files(
              file_id, workspace_key, user_id, name, title, mimetype, filetype, size,
              created, preview_text, local_path, local_sha256, ocr_text, raw_json,
              first_seen, last_seen, updated_hlc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(file_id) DO UPDATE SET
              user_id=COALESCE(excluded.user_id, files.user_id),
              name=COALESCE(excluded.name, files.name),
              title=COALESCE(excluded.title, files.title),
              mimetype=COALESCE(excluded.mimetype, files.mimetype),
              filetype=COALESCE(excluded.filetype, files.filetype),
              size=COALESCE(excluded.size, files.size),
              preview_text=COALESCE(excluded.preview_text, files.preview_text),
              created=COALESCE(excluded.created, files.created),
              local_path=COALESCE(excluded.local_path, files.local_path),
              local_sha256=COALESCE(excluded.local_sha256, files.local_sha256),
              ocr_text=COALESCE(excluded.ocr_text, files.ocr_text),
              raw_json=excluded.raw_json,
              last_seen=excluded.last_seen,
              updated_hlc=excluded.updated_hlc
            """,
            (
                f.file_id,
                f.workspace_key,
                f.user_id,
                f.name,
                f.title,
                f.mimetype,
                f.filetype,
                f.size,
                f.created,
                f.preview_text,
                f.local_path,
                f.local_sha256,
                f.ocr_text,
                raw,
                seen_at,
                seen_at,
                hlc,
            ),
        )
        if commit:
            self._conn.commit()

    def upsert_file(self, f: FileMeta, hlc: str, seen_at: str) -> None:
        self._upsert_file_row(f, hlc, seen_at, commit=True)

    def upsert_reaction(self, rx: ReactionSet, hlc: str) -> None:
        self._conn.execute(
            """
            INSERT INTO reactions(channel_id, ts, emoji, count, users_json, observed_hlc)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(channel_id, ts, emoji) DO UPDATE SET
              count=excluded.count,
              users_json=excluded.users_json,
              observed_hlc=excluded.observed_hlc
            """,
            (rx.channel_id, rx.ts, rx.emoji, rx.count, json.dumps(rx.users), hlc),
        )
        self._conn.commit()

    def upsert_saved_item(self, item: SavedItem, seen_at: str) -> None:
        self._conn.execute(
            """
            INSERT INTO saved_items(
              workspace_key, item_type, item_id, channel_id, ts, state,
              date_created, date_due, raw_json, first_seen, last_seen
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(workspace_key, item_type, item_id) DO UPDATE SET
              channel_id=COALESCE(excluded.channel_id, saved_items.channel_id),
              ts=COALESCE(excluded.ts, saved_items.ts),
              state=COALESCE(excluded.state, saved_items.state),
              raw_json=excluded.raw_json,
              last_seen=excluded.last_seen
            """,
            (
                item.workspace_key,
                item.item_type,
                item.item_id,
                item.channel_id,
                item.ts,
                item.state,
                item.date_created,
                item.date_due,
                json.dumps(item.raw, ensure_ascii=False),
                seen_at,
                seen_at,
            ),
        )
        self._conn.commit()

    def upsert_canvas(self, doc: CanvasDoc, seen_at: str) -> None:
        self._conn.execute(
            """
            INSERT INTO canvases(
              canvas_id, workspace_key, channel_id, title, text, raw_json,
              content_sha256, first_seen, last_seen
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(canvas_id) DO UPDATE SET
              title=COALESCE(excluded.title, canvases.title),
              text=excluded.text,
              raw_json=excluded.raw_json,
              content_sha256=excluded.content_sha256,
              last_seen=excluded.last_seen
            """,
            (
                doc.canvas_id,
                doc.workspace_key,
                doc.channel_id,
                doc.title,
                doc.text,
                json.dumps(doc.raw, ensure_ascii=False),
                doc.content_sha256,
                seen_at,
                seen_at,
            ),
        )
        self._conn.execute(
            """
            INSERT OR IGNORE INTO canvas_versions(canvas_id, content_sha256, text, first_seen)
            VALUES (?, ?, ?, ?)
            """,
            (doc.canvas_id, doc.content_sha256, doc.text, seen_at),
        )
        self._conn.commit()

    def upsert_draft(self, draft: Draft, seen_at: str) -> None:
        self._conn.execute(
            """
            INSERT INTO drafts(
              workspace_key, draft_id, channel_id, thread_ts, text, last_updated,
              raw_json, first_seen, last_seen
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(workspace_key, draft_id) DO UPDATE SET
              text=excluded.text,
              raw_json=excluded.raw_json,
              last_seen=excluded.last_seen
            """,
            (
                draft.workspace_key,
                draft.draft_id,
                draft.channel_id,
                draft.thread_ts,
                draft.text,
                draft.last_updated,
                json.dumps(draft.raw, ensure_ascii=False),
                seen_at,
                seen_at,
            ),
        )
        self._conn.commit()

    def record_source_yield(
        self,
        snapshot_id: str,
        source_name: str,
        *,
        messages: int = 0,
        files: int = 0,
        canvases: int = 0,
        reactions: int = 0,
        saved_items: int = 0,
        drafts: int = 0,
        cache_entries: int = 0,
        errors: int = 0,
        extras: dict[str, Any] | None = None,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO source_yield(
              snapshot_id, source_name, messages, files, canvases, reactions,
              saved_items, drafts, cache_entries, errors, extras_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(snapshot_id, source_name) DO UPDATE SET
              messages=excluded.messages,
              files=excluded.files,
              canvases=excluded.canvases,
              reactions=excluded.reactions,
              saved_items=excluded.saved_items,
              drafts=excluded.drafts,
              cache_entries=excluded.cache_entries,
              errors=excluded.errors,
              extras_json=excluded.extras_json
            """,
            (
                snapshot_id,
                source_name,
                messages,
                files,
                canvases,
                reactions,
                saved_items,
                drafts,
                cache_entries,
                errors,
                json.dumps(extras or {}),
            ),
        )
        self._conn.commit()

    @staticmethod
    def _canonical_yield_source(source_name: str) -> str:
        if source_name == "idb.historical":
            return "idb.leveldb.historical"
        if source_name == "edge.idb.historical":
            return "edge.idb.leveldb.historical"
        return source_name

    def source_yield_report(self, *, limit: int = 50) -> list[dict[str, Any]]:
        canon_expr = """
            CASE
              WHEN sy.source_name IN ('idb.historical', 'idb.leveldb.historical')
                THEN 'idb.leveldb.historical'
              WHEN sy.source_name = 'edge.idb.historical'
                THEN 'edge.idb.leveldb.historical'
              ELSE sy.source_name
            END
        """
        agg_rows = self._conn.execute(
            f"""
            SELECT
              {canon_expr} AS canon,
              SUM(sy.messages) AS messages,
              SUM(
                CASE WHEN json_valid(sy.extras_json)
                  THEN COALESCE(CAST(json_extract(sy.extras_json, '$.messages_new') AS INTEGER), 0)
                  ELSE 0
                END
              ) AS messages_new,
              SUM(
                CASE WHEN json_valid(sy.extras_json)
                  THEN COALESCE(CAST(json_extract(sy.extras_json, '$.messages_matched') AS INTEGER), 0)
                  ELSE 0
                END
              ) AS messages_matched,
              SUM(sy.files) AS files,
              SUM(sy.canvases) AS canvases,
              SUM(sy.reactions) AS reactions,
              SUM(sy.saved_items) AS saved_items,
              SUM(sy.drafts) AS drafts,
              SUM(sy.cache_entries) AS cache_entries,
              SUM(sy.errors) AS errors,
              SUM(
                CASE WHEN json_valid(sy.extras_json)
                  THEN COALESCE(CAST(json_extract(sy.extras_json, '$.hard_errors') AS INTEGER), 0)
                  ELSE 0
                END
              ) AS hard_errors_lifetime
            FROM source_yield sy
            GROUP BY canon
            ORDER BY messages DESC, errors DESC, canon ASC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        if not agg_rows:
            return []

        canons = [str(r["canon"]) for r in agg_rows]
        canon_placeholders = ",".join("?" for _ in canons)
        latest_snap_rows = self._conn.execute(
            f"""
            SELECT canon, snapshot_id
            FROM (
              SELECT
                {canon_expr} AS canon,
                sy.snapshot_id AS snapshot_id,
                ROW_NUMBER() OVER (
                  PARTITION BY {canon_expr}
                  ORDER BY COALESCE(s.started_at, '') DESC, s.rowid DESC, sy.rowid DESC
                ) AS rn
              FROM source_yield sy
              LEFT JOIN snapshots s ON s.snapshot_id = sy.snapshot_id
              WHERE {canon_expr} IN ({canon_placeholders})
            )
            WHERE rn = 1
            """,
            canons,
        ).fetchall()
        last_snap_by_canon = {str(r["canon"]): str(r["snapshot_id"]) for r in latest_snap_rows}

        by_source: dict[str, dict[str, Any]] = {}
        for r in agg_rows:
            canon = str(r["canon"])
            err_n = int(r["errors"] or 0)
            by_source[canon] = {
                "source_name": canon,
                "messages": int(r["messages"] or 0),
                "messages_new": int(r["messages_new"] or 0),
                "messages_matched": int(r["messages_matched"] or 0),
                "files": int(r["files"] or 0),
                "canvases": int(r["canvases"] or 0),
                "reactions": int(r["reactions"] or 0),
                "saved_items": int(r["saved_items"] or 0),
                "drafts": int(r["drafts"] or 0),
                "cache_entries": int(r["cache_entries"] or 0),
                "errors": err_n,
                "errors_lifetime": err_n,
                "hard_errors_lifetime": int(r["hard_errors_lifetime"] or 0),
                "last_snapshot_id": last_snap_by_canon.get(canon, ""),
                "messages_last_run": 0,
                "messages_new_last_run": 0,
                "messages_matched_last_run": 0,
                "errors_last_run": 0,
                "hard_errors_last_run": 0,
                "skipped_unchanged_last_run": False,
            }

        latest_cycle_snaps = sorted(self._latest_cycle_snapshot_ids())
        if latest_cycle_snaps:
            snap_placeholders = ",".join("?" for _ in latest_cycle_snaps)
            cycle_rows = self._conn.execute(
                f"""
                SELECT source_name, messages, errors, extras_json
                FROM source_yield
                WHERE snapshot_id IN ({snap_placeholders})
                """,
                latest_cycle_snaps,
            ).fetchall()
            cycle_seen: dict[str, int] = {}
            cycle_skipped: dict[str, int] = {}
            for r in cycle_rows:
                canon = self._canonical_yield_source(str(r["source_name"]))
                bucket = by_source.get(canon)
                if bucket is None:
                    continue
                extras: dict[str, Any] = {}
                with contextlib.suppress(TypeError, json.JSONDecodeError):
                    parsed = json.loads(r["extras_json"] or "{}")
                    if isinstance(parsed, dict):
                        extras = parsed
                bucket["messages_last_run"] += int(r["messages"] or 0)
                bucket["messages_new_last_run"] += int(extras.get("messages_new") or 0)
                bucket["messages_matched_last_run"] += int(extras.get("messages_matched") or 0)
                bucket["errors_last_run"] += int(r["errors"] or 0)
                bucket["hard_errors_last_run"] += int(extras.get("hard_errors") or 0)
                cycle_seen[canon] = cycle_seen.get(canon, 0) + 1
                if extras.get("skipped_unchanged"):
                    cycle_skipped[canon] = cycle_skipped.get(canon, 0) + 1
            for canon, seen_n in cycle_seen.items():
                by_source[canon]["skipped_unchanged_last_run"] = (
                    seen_n > 0 and cycle_skipped.get(canon, 0) == seen_n
                )

        return list(by_source.values())

    def list_files(
        self,
        *,
        workspace: str | None = None,
        query: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM files WHERE 1=1"
        params: list[Any] = []
        if workspace:
            wk = self.resolve_workspace_key(workspace)
            sql += " AND workspace_key=?"
            params.append(wk)
        if query:
            sql += " AND (file_id = ? OR name LIKE ? OR title LIKE ? OR preview_text LIKE ?)"
            q = f"%{query}%"
            params.extend([query, q, q, q])
        sql += " ORDER BY last_seen DESC LIMIT ?"
        params.append(limit)
        rows = [dict(r) for r in self._conn.execute(sql, params).fetchall()]
        if not rows:
            return rows
        fids = [str(r["file_id"]) for r in rows]
        placeholders = ",".join("?" for _ in fids)
        link_rows = self._conn.execute(
            f"""
            SELECT mf.file_id, mf.channel_id, mf.ts,
                   COALESCE(m.workspace_key, c.workspace_key, f.workspace_key) AS workspace_key
            FROM message_files mf
            JOIN files f ON f.file_id = mf.file_id
            LEFT JOIN messages m ON m.channel_id = mf.channel_id AND m.ts = mf.ts
            LEFT JOIN channels c ON c.channel_id = mf.channel_id
            WHERE mf.file_id IN ({placeholders})
              AND COALESCE(m.is_edit_artifact, 0) = 0
            ORDER BY mf.ts DESC
            """,
            fids,
        ).fetchall()
        refs_by_file: dict[str, list[str]] = {}
        for lr in link_rows:
            wk_val = str(lr["workspace_key"] or "unknown")
            ref = f"slk://{wk_val}/{lr['channel_id']}/{lr['ts']}"
            bucket = refs_by_file.setdefault(str(lr["file_id"]), [])
            if ref not in bucket:
                bucket.append(ref)
        for r in rows:
            r["message_refs"] = refs_by_file.get(str(r["file_id"]), [])
        return rows

    def list_saved(
        self,
        *,
        workspace: str | None = None,
        state: str = "any",
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM saved_items WHERE 1=1"
        params: list[Any] = []
        if workspace:
            sql += " AND workspace_key=?"
            params.append(workspace)
        if state != "any":
            sql += " AND state=?"
            params.append(state)
        sql += " ORDER BY last_seen DESC LIMIT ?"
        params.append(limit)
        return [dict(r) for r in self._conn.execute(sql, params).fetchall()]

    def list_canvases(
        self,
        *,
        workspace: str | None = None,
        query: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        sql = "SELECT canvas_id, workspace_key, channel_id, title, content_sha256, first_seen, last_seen, length(text) AS text_len FROM canvases WHERE 1=1"
        params: list[Any] = []
        if workspace:
            sql += " AND workspace_key=?"
            params.append(workspace)
        if query:
            sql += " AND (title LIKE ? OR text LIKE ?)"
            q = f"%{query}%"
            params.extend([q, q])
        sql += " ORDER BY last_seen DESC LIMIT ?"
        params.append(limit)
        return [dict(r) for r in self._conn.execute(sql, params).fetchall()]

    def get_canvas(self, canvas_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM canvases WHERE canvas_id=?", (canvas_id,)
        ).fetchone()
        return dict(row) if row else None

    def list_messages_for_export(
        self,
        *,
        workspace: str | None = None,
        include_deleted: bool = False,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM messages WHERE COALESCE(is_edit_artifact,0)=0"
        params: list[Any] = []
        if workspace:
            sql += " AND workspace_key=?"
            params.append(workspace)
        if not include_deleted:
            sql += " AND deleted_state='none'"
        sql += " ORDER BY channel_id, ts_num"
        return [dict(r) for r in self._conn.execute(sql, params).fetchall()]

    def upsert_search_doc(
        self,
        *,
        kind: str,
        workspace_key: str,
        channel_id: str | None,
        anchor_ts: str | None,
        start_ts: str | None,
        end_ts: str | None,
        text: str,
        message_rowid: int | None = None,
    ) -> int:
        text_sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
        existing = self._conn.execute(
            """
            SELECT doc_id, text_sha256 FROM search_docs
            WHERE kind=? AND workspace_key=?
              AND channel_id IS ?
              AND anchor_ts IS ?
              AND start_ts IS ?
              AND end_ts IS ?
            """,
            (kind, workspace_key, channel_id, anchor_ts, start_ts, end_ts),
        ).fetchone()
        if existing:
            if existing["text_sha256"] == text_sha:
                return int(existing["doc_id"])
            self._conn.execute(
                """
                UPDATE search_docs SET
                  text=?, text_sha256=?, embedded_model=NULL, embedded_at=NULL,
                  message_rowid=COALESCE(?, message_rowid)
                WHERE doc_id=?
                """,
                (text, text_sha, message_rowid, int(existing["doc_id"])),
            )
            with contextlib.suppress(sqlite3.OperationalError):
                self._conn.execute(
                    "DELETE FROM docs_vec WHERE doc_id=?", (int(existing["doc_id"]),)
                )
            return int(existing["doc_id"])
        cur = self._conn.execute(
            """
            INSERT INTO search_docs(
              kind, workspace_key, channel_id, anchor_ts, start_ts, end_ts,
              text, text_sha256, message_rowid
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                kind,
                workspace_key,
                channel_id,
                anchor_ts,
                start_ts,
                end_ts,
                text,
                text_sha,
                message_rowid,
            ),
        )
        return int(cur.lastrowid or 0)

    def _hit_passes_filters(
        self,
        hit: dict[str, Any],
        filt: dict[str, Any],
        *,
        kinds: list[str] | None,
        doc_kind: str | None,
    ) -> bool:
        if kinds and doc_kind and doc_kind not in kinds:
            return False
        if filt.get("channel_ids") and hit.get("channel_id") not in filt["channel_ids"]:
            return False
        if filt.get("workspace_key") and hit.get("workspace_key") != filt["workspace_key"]:
            return False
        deleted_mode = filt.get("deleted_mode", "exclude")
        ds = hit.get("deleted_state") or "none"
        if deleted_mode == "exclude" and ds != "none":
            return False
        if deleted_mode == "only" and ds == "none":
            return False
        if filt.get("user_ids") and hit.get("user_id") not in filt["user_ids"]:
            return False
        if filt.get("after") is not None:
            try:
                if float(hit.get("ts") or 0) < float(filt["after"]):
                    return False
            except (TypeError, ValueError):
                return False
        if filt.get("before") is not None:
            try:
                if float(hit.get("ts") or 0) >= float(filt["before"]):
                    return False
            except (TypeError, ValueError):
                return False
        # Re-check message-level predicates via a lightweight SQL probe when possible.
        if hit.get("channel_id") and hit.get("ts"):
            clause, params = _filter_clause(filt)
            row = self._conn.execute(
                f"SELECT 1 FROM messages m WHERE m.channel_id=? AND m.ts=? {clause}",
                [hit["channel_id"], hit["ts"], *params],
            ).fetchone()
            if not row:
                return False
        return True

    def search_vector(
        self,
        query_vec: Any,
        *,
        limit: int,
        filters: dict[str, Any] | None = None,
        kinds: list[str] | None = None,
        model_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """KNN over docs_vec or numpy ``doc_embeddings`` fallback."""
        from slack_cache_mcp.store.sqlite.vec import knn_docs, knn_docs_numpy, try_load_sqlite_vec

        has_docs = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='search_docs'"
        ).fetchone()
        if not has_docs:
            return []

        filt = dict(filters or {})
        if kinds and len(kinds) == 1:
            filt["kind"] = kinds[0]
        if model_id:
            filt["model_id"] = model_id

        has_vec = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='docs_vec'"
        ).fetchone()
        use_vec = bool(has_vec and try_load_sqlite_vec(self._conn))
        blob_n = 0
        with contextlib.suppress(sqlite3.OperationalError):
            blob_n = int(
                self._conn.execute("SELECT COUNT(*) AS c FROM doc_embeddings").fetchone()["c"]
            )

        def _consume(
            pairs: list[tuple[int, float]], *, out: list[dict[str, Any]], seen: set[int]
        ) -> None:
            for doc_id, distance in pairs:
                if doc_id in seen:
                    continue
                seen.add(doc_id)
                # Prefer authoritative blob distance when present.
                if blob_n > 0:
                    brow = self._conn.execute(
                        "SELECT embedding FROM doc_embeddings WHERE doc_id=?",
                        (doc_id,),
                    ).fetchone()
                    if brow is not None:
                        import numpy as np

                        from slack_cache_mcp.search.embedder import cosine_similarity

                        emb = np.frombuffer(brow["embedding"], dtype=np.float32)
                        distance = 1.0 - float(
                            cosine_similarity(np.asarray(query_vec, dtype=np.float32), emb)
                        )
                doc = self._conn.execute(
                    "SELECT * FROM search_docs WHERE doc_id=?", (doc_id,)
                ).fetchone()
                if not doc:
                    continue
                if model_id and doc["embedded_model"] != model_id:
                    continue
                hit = self._doc_to_search_hit(dict(doc), distance=distance)
                if hit is None:
                    continue
                if not self._hit_passes_filters(hit, filt, kinds=kinds, doc_kind=doc["kind"]):
                    continue
                out.append(hit)
                if len(out) >= limit:
                    return

        def _eligible_count(candidates: dict[int, float], *, need: int) -> int:
            n = 0
            for doc_id, distance in sorted(candidates.items(), key=lambda x: x[1]):
                doc = self._conn.execute(
                    "SELECT * FROM search_docs WHERE doc_id=?", (doc_id,)
                ).fetchone()
                if not doc:
                    continue
                if model_id and doc["embedded_model"] != model_id:
                    continue
                hit = self._doc_to_search_hit(dict(doc), distance=distance)
                if hit is None:
                    continue
                if not self._hit_passes_filters(hit, filt, kinds=kinds, doc_kind=doc["kind"]):
                    continue
                n += 1
                if n >= need:
                    return n
            return n

        best: dict[int, float] = {}
        vec_k_max = 4096
        if use_vec:
            k_pool = min(max(limit * 20, 200), vec_k_max)
            while True:
                pairs = knn_docs(self._conn, query_vec, k=k_pool, filters=filt)
                for doc_id, distance in pairs:
                    prev = best.get(doc_id)
                    if prev is None or distance < prev:
                        best[doc_id] = distance
                # Expand until enough *eligible* hits (post author/date filters).
                if (
                    _eligible_count(best, need=limit) >= limit
                    or k_pool >= vec_k_max
                    or len(pairs) < k_pool
                ):
                    break
                k_pool = min(k_pool * 2, vec_k_max)
            # Rescore vec candidates with authoritative blob distance (O(k)).
            if blob_n > 0 and best:
                import numpy as np

                from slack_cache_mcp.search.embedder import cosine_similarity

                q = np.asarray(query_vec, dtype=np.float32)
                for doc_id in list(best):
                    brow = self._conn.execute(
                        "SELECT embedding FROM doc_embeddings WHERE doc_id=?",
                        (doc_id,),
                    ).fetchone()
                    if brow is not None:
                        emb = np.frombuffer(brow["embedding"], dtype=np.float32)
                        best[doc_id] = 1.0 - float(cosine_similarity(q, emb))

        # Blob scan when vec is unavailable, blob-only/divergent docs exist, or
        # vec+filters still cannot fill the limit. Expand until eligible hits
        # satisfy ``limit`` (author/date/has:* filters apply after distance rank).
        from slack_cache_mcp.store.sqlite.vec import docs_vec_needs_reconcile

        need_blob_scan = False
        divergent = False
        if blob_n > 0:
            if not use_vec:
                need_blob_scan = True
            else:
                blob_only = 0
                with contextlib.suppress(sqlite3.OperationalError):
                    blob_only = int(
                        self._conn.execute(
                            """
                            SELECT COUNT(*) AS c FROM doc_embeddings e
                            WHERE NOT EXISTS (
                              SELECT 1 FROM docs_vec v WHERE v.doc_id = e.doc_id
                            )
                            """
                        ).fetchone()["c"]
                    )
                divergent = docs_vec_needs_reconcile(self._conn)
                if blob_only > 0 or divergent or _eligible_count(best, need=limit) < limit:
                    need_blob_scan = True
        if need_blob_scan:
            # Any predicate not pushed into knn SQL can hide nearer blobs.
            sql_keys = {
                "workspace_key",
                "channel_ids",
                "kind",
                "model_id",
                "deleted_mode",
                "include_deleted",
            }
            post_filter = any(
                k not in sql_keys and v not in (None, False, [], "") for k, v in filt.items()
            )
            # Unrestricted when no vec, post-filters, or known divergence;
            # otherwise expand a bounded pool until eligible hits fill.
            if not use_vec or post_filter or divergent:
                pairs = knn_docs_numpy(
                    self._conn,
                    query_vec,
                    k=None,
                    filters=filt,
                    kinds=kinds,
                    model_id=model_id,
                )
                for doc_id, distance in pairs:
                    prev = best.get(doc_id)
                    if prev is None or distance < prev:
                        best[doc_id] = distance
            else:
                blob_k = max(limit * 20, 200)
                while True:
                    pairs = knn_docs_numpy(
                        self._conn,
                        query_vec,
                        k=blob_k,
                        filters=filt,
                        kinds=kinds,
                        model_id=model_id,
                    )
                    for doc_id, distance in pairs:
                        prev = best.get(doc_id)
                        if prev is None or distance < prev:
                            best[doc_id] = distance
                    if (
                        _eligible_count(best, need=limit) >= limit
                        or blob_k >= blob_n
                        or len(pairs) < blob_k
                    ):
                        break
                    blob_k = min(blob_k * 2, blob_n)
        out: list[dict[str, Any]] = []
        seen: set[int] = set()
        ranked = sorted(best.items(), key=lambda x: x[1])
        _consume(ranked, out=out, seen=seen)
        return out

    def _doc_to_search_hit(self, doc: dict[str, Any], *, distance: float) -> dict[str, Any] | None:
        score = 1.0 / (1.0 + max(0.0, float(distance)))
        if doc["kind"] == "message" and doc.get("channel_id") and doc.get("anchor_ts"):
            msg = self.get_message(channel=doc["channel_id"], ts=doc["anchor_ts"])
            if not msg:
                return None
            return {**msg, "score": score, "doc_kind": "message", "doc_id": doc["doc_id"]}
        # Non-message docs: surface as synthetic hits anchored when possible.
        if (
            doc.get("channel_id")
            and doc.get("anchor_ts")
            and doc["kind"]
            in {
                "thread",
                "window",
            }
        ):
            msg = self.get_message(channel=doc["channel_id"], ts=doc["anchor_ts"])
            if msg:
                return {
                    **msg,
                    "score": score,
                    "doc_kind": doc["kind"],
                    "doc_id": doc["doc_id"],
                    "doc_text": doc["text"][:500],
                }
        return {
            "channel_id": doc.get("channel_id") or "",
            "ts": doc.get("anchor_ts") or "",
            "workspace_key": doc["workspace_key"],
            "user_id": None,
            "thread_ts": None,
            "text": doc["text"][:500],
            "subtype": None,
            "edited_ts": None,
            "deleted_state": "none",
            "version_count": 1,
            "ref": f"slk://{doc['workspace_key']}/{doc.get('channel_id') or '-'}/{doc.get('anchor_ts') or '-'}",
            "score": score,
            "doc_kind": doc["kind"],
            "doc_id": doc["doc_id"],
        }

    def list_threads(
        self,
        *,
        workspace: str | None = None,
        channel: str | None = None,
        subscribed_only: bool = False,
        active_after: str | None = None,
        limit: int = 50,
        tz: str | None = None,
        include_observations: bool = False,
        max_observations: int = 20,
    ) -> list[dict[str, Any]]:
        from slack_cache_mcp.timeparse import parse_time_param

        sql = """
            SELECT t.*,
                   COALESCE(m.workspace_key, c.workspace_key) AS workspace_key,
                   m.text AS root_text,
                   m.user_id,
                   (
                     SELECT COUNT(*) FROM messages r
                     WHERE r.channel_id=t.channel_id
                       AND r.thread_ts=t.thread_ts
                       AND r.ts!=t.thread_ts
                       AND COALESCE(r.is_edit_artifact, 0)=0
                   ) AS replies_captured_live
            FROM threads t
            LEFT JOIN messages m ON m.channel_id=t.channel_id AND m.ts=t.thread_ts
              AND COALESCE(m.is_edit_artifact, 0)=0
            LEFT JOIN channels c ON c.channel_id=t.channel_id
            WHERE 1=1
        """
        params: list[Any] = []
        if workspace:
            wk = self.resolve_workspace_key(workspace)
            sql += " AND COALESCE(m.workspace_key, c.workspace_key)=?"
            params.append(wk)
        if channel:
            sql += " AND t.channel_id=?"
            params.append(channel)
        if subscribed_only:
            sql += " AND t.subscribed=1"
        if active_after:
            sql += " AND CAST(COALESCE(t.last_reply_ts, t.thread_ts) AS REAL) >= ?"
            params.append(parse_time_param(active_after, tz=tz, end=False).epoch)
        sql += " ORDER BY CAST(COALESCE(t.last_reply_ts, t.thread_ts) AS REAL) DESC LIMIT ?"
        params.append(limit)
        out: list[dict[str, Any]] = []
        obs_lim = max(0, int(max_observations))
        for r in self._conn.execute(sql, params).fetchall():
            d = dict(r)
            captured = int(d.pop("replies_captured_live") or 0)
            d["replies_captured"] = captured
            reported = d.get("reply_count_reported")
            if not d.get("coverage_state"):
                d["coverage_state"] = _compute_coverage_state(
                    reported,
                    captured,
                    last_reply_ts=d.get("last_reply_ts"),
                    reply_users=_parse_reply_users_json(d.get("reply_users_json")),
                )
            d["count_verified"] = _is_count_verified(
                coverage_state=str(d["coverage_state"]),
                count_source=d.get("count_source"),
                reply_count_reported=reported,
                replies_captured=captured,
            )
            if include_observations:
                d["observations"] = self._fetch_thread_observations(
                    str(d["channel_id"]), str(d["thread_ts"]), limit=obs_lim
                )
            out.append(d)
        return out

    def whats_new(
        self,
        *,
        since: str | None = None,
        workspace: str | None = None,
        limit: int = 50,
        watermark_store: Path | None = None,
    ) -> dict[str, Any]:
        """Messages ingested since watermark; advances a scoped cursor.

        Filters on ``ingested_at`` (write time) or ``change_log.seq`` / rowid —
        never on ``first_seen`` (source capture time), so vault/IDB backfills are
        visible to incremental clients (issue #23 P1-3).
        """
        meta_key = "whats_new_watermark" + (f":{workspace}" if workspace else "")
        if not since:
            since = self._read_whats_new_cursor(meta_key, watermark_store)
        lim = min(limit, 200)
        use_seq = since.startswith("seq:")
        use_rowid = (not use_seq) and (since.startswith("rowid:") or since.isdigit())
        insert_bound: int | None = None
        if use_seq:
            after_seq = 0
            with contextlib.suppress(ValueError):
                after_seq = int(since.split(":", 1)[1])
            sql = f"""
                SELECT m.*, cl.seq AS change_seq
                FROM change_log cl
                JOIN messages m
                  ON m.channel_id = json_extract(cl.payload_json, '$.channel_id')
                 AND m.ts = json_extract(cl.payload_json, '$.ts')
                WHERE cl.entity='message_version' AND cl.seq > ?
                  AND m.deleted_state='none' AND {_NOT_EDIT_ARTIFACT_M}
            """
            params: list[Any] = [after_seq]
            order = " ORDER BY cl.seq ASC LIMIT ?"
        elif use_rowid:
            after_rowid = 0
            if since.startswith("rowid:"):
                with contextlib.suppress(ValueError):
                    after_rowid = int(since.split(":", 1)[1])
            else:
                after_rowid = int(since)
            sql = f"""
                SELECT * FROM messages
                WHERE deleted_state='none' AND rowid > ?
                  AND {_NOT_EDIT_ARTIFACT}
            """
            params = [after_rowid]
            order = " ORDER BY rowid ASC LIMIT ?"
        else:
            # ingested_at order (with ch/ts tie-break). Accept legacy:/ingested: prefixes
            # and bare ISO timestamps. Never filter on first_seen.
            body = since
            for prefix in ("legacy:", "ingested:"):
                if body.startswith(prefix):
                    body = body[len(prefix) :]
                    break
            bound_parts = body.split("#rowbound:")
            body_main = bound_parts[0]
            if len(bound_parts) == 2:
                with contextlib.suppress(ValueError):
                    insert_bound = int(bound_parts[1])
            if insert_bound is None:
                insert_bound = self._max_message_rowid()
            chunks = body_main.split("|")
            cur_ing = chunks[0]
            ingested_expr = "COALESCE(NULLIF(ingested_at, ''), first_seen)"
            if len(chunks) >= 3:
                sql = f"""
                    SELECT * FROM messages
                    WHERE deleted_state='none'
                      AND {_NOT_EDIT_ARTIFACT}
                      AND rowid <= ?
                      AND (
                        {ingested_expr} > ?
                        OR ({ingested_expr} = ? AND channel_id > ?)
                        OR ({ingested_expr} = ? AND channel_id = ? AND ts > ?)
                      )
                """
                params = [
                    insert_bound,
                    cur_ing,
                    cur_ing,
                    chunks[1],
                    cur_ing,
                    chunks[1],
                    chunks[2],
                ]
            else:
                sql = f"""
                    SELECT * FROM messages
                    WHERE {ingested_expr} >= ? AND deleted_state='none' AND rowid <= ?
                      AND {_NOT_EDIT_ARTIFACT}
                """
                params = [cur_ing, insert_bound]
            order = (
                f" ORDER BY {ingested_expr} ASC, channel_id ASC, ts ASC LIMIT ?"
            )
        if workspace:
            try:
                wk = self.resolve_workspace_key(workspace)
            except LookupError:
                wk = workspace
            sql += " AND workspace_key=?"
            params.append(wk)
        sql += order
        params.append(lim + 1)
        raw = list(self._conn.execute(sql, params).fetchall())
        has_more = len(raw) > lim
        page = raw[:lim]
        def _row_ingested(r: sqlite3.Row) -> str:
            # Must match SQL COALESCE(NULLIF(ingested_at,''), first_seen).
            with contextlib.suppress(IndexError, KeyError):
                raw_ing = r["ingested_at"]
                if raw_ing:
                    return str(raw_ing)
            return str(r["first_seen"])

        rows = [
            self._msg_dict(r)
            | {
                "first_seen": r["first_seen"],
                "ingested_at": _row_ingested(r),
            }
            for r in page
        ]
        grouped: dict[str, list[dict[str, Any]]] = {}
        for r in rows:
            grouped.setdefault(r["channel_id"], []).append(r)
        cursor_out: str | None = None
        if page:
            last = page[-1]
            if use_seq:
                new_mark = f"seq:{int(last['change_seq'])}"
                cursor_out = new_mark
            elif use_rowid:
                new_mark = f"rowid:{int(last['rowid'])}"
                cursor_out = new_mark
            elif has_more:
                last_ing = _row_ingested(last)
                new_mark = (
                    f"ingested:{last_ing}|{last['channel_id']}|{last['ts']}"
                    f"#rowbound:{insert_bound}"
                )
            else:
                # Timestamp order drained — hand off to insertion-order (rowid) cursor.
                new_mark = f"rowid:{int(insert_bound or 0)}"
                cursor_out = new_mark
                post_sql = (
                    f"SELECT 1 FROM messages WHERE deleted_state='none' "
                    f"AND {_NOT_EDIT_ARTIFACT} AND rowid > ?"
                )
                post_params: list[Any] = [insert_bound]
                if workspace:
                    try:
                        post_wk = self.resolve_workspace_key(workspace)
                    except LookupError:
                        post_wk = workspace
                    post_sql += " AND workspace_key=?"
                    post_params.append(post_wk)
                post_sql += " LIMIT 1"
                if self._conn.execute(post_sql, post_params).fetchone():
                    has_more = True
        else:
            # Empty page on timestamp cursor: switch to rowid immediately.
            new_mark = since if use_seq or use_rowid else f"rowid:{int(insert_bound or 0)}"
            cursor_out = new_mark
            if not use_seq and not use_rowid and insert_bound is not None:
                post_sql = (
                    f"SELECT 1 FROM messages WHERE deleted_state='none' "
                    f"AND {_NOT_EDIT_ARTIFACT} AND rowid > ?"
                )
                post_params = [insert_bound]
                if workspace:
                    try:
                        post_wk = self.resolve_workspace_key(workspace)
                    except LookupError:
                        post_wk = workspace
                    post_sql += " AND workspace_key=?"
                    post_params.append(post_wk)
                post_sql += " LIMIT 1"
                if self._conn.execute(post_sql, post_params).fetchone():
                    has_more = True
        if rows or not (use_rowid or use_seq):
            self._write_whats_new_cursor(meta_key, new_mark, watermark_store)
        return {
            "since": since,
            "watermark": new_mark,
            "cursor": cursor_out or new_mark,
            "has_more": has_more,
            "messages": rows,
            "by_channel": grouped,
        }

    def _max_message_rowid(self) -> int:
        row = self._conn.execute("SELECT MAX(rowid) AS r FROM messages").fetchone()
        return int(row["r"] or 0)

    def _dirty_window_map(self) -> dict[str, int]:
        """channel_id -> dirty generation (list form treated as generation 1)."""
        key = "window_dirty_channels"
        row = self._conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        if not row:
            return {}
        with contextlib.suppress(json.JSONDecodeError, TypeError):
            parsed = json.loads(row["value"])
            if isinstance(parsed, dict):
                out: dict[str, int] = {}
                for k, v in parsed.items():
                    with contextlib.suppress(TypeError, ValueError):
                        out[str(k)] = int(v)
                return out
            if isinstance(parsed, list):
                return {str(c): 1 for c in parsed}
        return {}

    def _write_dirty_window_map(self, data: dict[str, int]) -> None:
        key = "window_dirty_channels"
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (key, json.dumps(data)),
        )

    @contextmanager
    def read_txn(self) -> Iterator[None]:
        """Snapshot-isolated read transaction for MCP tools (issue #12 P1-6).

        Uses BEGIN DEFERRED so concurrent writers (WAL) cannot tear multi-statement
        reads. Overlapping readers on the shared connection are serialized with an
        RLock held for the entire outer transaction lifetime; nested same-thread
        calls share the lock and one outer TX (refcount) so an inner exit cannot
        COMMIT while an outer reader is still active.
        """
        self._read_txn_lock.acquire()
        started = False
        try:
            depth = self._read_txn_depth
            if depth == 0:
                try:
                    self._conn.execute("BEGIN DEFERRED")
                    started = True
                except sqlite3.OperationalError as exc:
                    if "within a transaction" not in str(exc).lower():
                        raise
                    # Already in a writer TX — share it without committing on exit.
                    started = False
            self._read_txn_depth = depth + 1
            try:
                yield
            finally:
                self._read_txn_depth = max(0, self._read_txn_depth - 1)
                if started and self._read_txn_depth == 0:
                    with contextlib.suppress(sqlite3.Error):
                        self._conn.execute("COMMIT")
        finally:
            self._read_txn_lock.release()

    def ensure_wal(self) -> str:
        """Confirm WAL journal mode is active; return the mode string."""
        row = self._conn.execute("PRAGMA journal_mode").fetchone()
        mode = str(row[0] if row else "")
        if mode.lower() != "wal" and not self.read_only:
            row2 = self._conn.execute("PRAGMA journal_mode=WAL").fetchone()
            mode = str(row2[0] if row2 else mode)
        return mode

    def stats(
        self,
        workspace: str,
        *,
        channel: str | None = None,
        since: str | None = None,
        until: str | None = None,
        tz: str | None = None,
        exclude_system_subtypes: bool = False,
        detail: bool = False,
    ) -> dict[str, Any]:
        """Period statistics for a workspace (issue #12 P1-7 / #15)."""
        from slack_cache_mcp.timeparse import parse_time_param, resolved_bounds_dict

        wk = self.resolve_workspace_key(workspace)
        since_b = parse_time_param(since, tz=tz, end=False) if since is not None else None
        until_b = parse_time_param(until, tz=tz, end=False) if until is not None else None

        where = f"workspace_key=? AND {_NOT_EDIT_ARTIFACT}"
        params: list[Any] = [wk]
        if channel:
            where += " AND channel_id=?"
            params.append(channel)
        if since_b is not None:
            where += " AND ts_num >= ?"
            params.append(since_b.epoch)
        if until_b is not None:
            where += " AND ts_num < ?"
            params.append(until_b.epoch)

        system_where = where
        system_params = list(params)
        if exclude_system_subtypes:
            placeholders = ",".join("?" for _ in _SYSTEM_SUBTYPES)
            where += f" AND (subtype IS NULL OR subtype NOT IN ({placeholders}))"
            params.extend(sorted(_SYSTEM_SUBTYPES))

        def _count(extra: str = "", extra_params: list[Any] | None = None) -> int:
            sql = f"SELECT COUNT(*) AS c FROM messages WHERE {where}{extra}"
            return int(self._conn.execute(sql, params + (extra_params or [])).fetchone()["c"])

        messages = _count()
        top_level = _count(" AND (thread_ts IS NULL OR thread_ts=ts)")
        replies = _count(" AND thread_ts IS NOT NULL AND thread_ts!=ts")

        # Always compute system subtype count against the unfiltered message set.
        placeholders = ",".join("?" for _ in _SYSTEM_SUBTYPES)
        system_count = int(
            self._conn.execute(
                f"SELECT COUNT(*) AS c FROM messages WHERE {system_where}"
                f" AND subtype IN ({placeholders})",
                system_params + sorted(_SYSTEM_SUBTYPES),
            ).fetchone()["c"]
        )

        ea_where = "workspace_key=? AND COALESCE(is_edit_artifact,0)=1"
        ea_params: list[Any] = [wk]
        if channel:
            ea_where += " AND channel_id=?"
            ea_params.append(channel)
        if since_b is not None:
            ea_where += " AND ts_num >= ?"
            ea_params.append(since_b.epoch)
        if until_b is not None:
            ea_where += " AND ts_num < ?"
            ea_params.append(until_b.epoch)
        excluded_edit_artifacts = int(
            self._conn.execute(
                f"SELECT COUNT(*) AS c FROM messages WHERE {ea_where}", ea_params
            ).fetchone()["c"]
        )

        # Threads started in period (root ts in bounds)
        thr_where = "1=1"
        thr_params: list[Any] = []
        if channel:
            thr_where += " AND t.channel_id=?"
            thr_params.append(channel)
        thr_where += " AND COALESCE(m.workspace_key, c.workspace_key)=?"
        thr_params.append(wk)
        if since_b is not None:
            thr_where += " AND CAST(t.thread_ts AS REAL) >= ?"
            thr_params.append(since_b.epoch)
        if until_b is not None:
            thr_where += " AND CAST(t.thread_ts AS REAL) < ?"
            thr_params.append(until_b.epoch)
        if exclude_system_subtypes:
            # Keep roots with no message row; filter known system subtypes.
            thr_where += (
                f" AND (m.ts IS NULL OR m.subtype IS NULL"
                f" OR m.subtype NOT IN ({placeholders}))"
            )
            thr_params.extend(sorted(_SYSTEM_SUBTYPES))

        since_epoch = since_b.epoch if since_b is not None else None
        until_epoch = until_b.epoch if until_b is not None else None

        win_cond = ""
        win_params: list[Any] = []
        if since_epoch is not None:
            win_cond += " AND r.ts_num >= ?"
            win_params.append(since_epoch)
        if until_epoch is not None:
            win_cond += " AND r.ts_num < ?"
            win_params.append(until_epoch)

        started_rows = self._conn.execute(
            f"""
            SELECT t.channel_id, t.thread_ts, t.coverage_state, t.count_source,
                   t.last_reply_ts, t.reply_users_json,
                   t.reply_count_reported AS reported_raw,
                   COALESCE(t.reply_count_reported, 0) AS reported,
                   (
                     SELECT COUNT(*) FROM messages r
                     WHERE r.channel_id=t.channel_id AND r.thread_ts=t.thread_ts
                       AND r.ts!=t.thread_ts AND COALESCE(r.is_edit_artifact,0)=0
                   ) AS captured,
                   (
                     SELECT COUNT(*) FROM messages r
                     WHERE r.channel_id=t.channel_id AND r.thread_ts=t.thread_ts
                       AND r.ts!=t.thread_ts AND COALESCE(r.is_edit_artifact,0)=0
                       {win_cond}
                   ) AS captured_in_window
            FROM threads t
            LEFT JOIN messages m ON m.channel_id=t.channel_id AND m.ts=t.thread_ts
              AND COALESCE(m.is_edit_artifact, 0)=0
            LEFT JOIN channels c ON c.channel_id=t.channel_id
            WHERE {thr_where}
            """,
            win_params + thr_params,
        ).fetchall()

        def _is_last_reply_uncaptured(
            cid: str, tts: str, last_reply: str | None
        ) -> bool:
            if not last_reply:
                return False
            found = self._conn.execute(
                """
                SELECT 1 FROM messages
                WHERE channel_id=? AND thread_ts=? AND ts=?
                  AND COALESCE(is_edit_artifact,0)=0
                """,
                (cid, tts, last_reply),
            ).fetchone()
            return found is None

        def _obs_pair_at_or_before(cid: str, tts: str, edge_epoch: float | None) -> tuple[int | None, str | None]:
            """Highest raw observation (rc, lr) at or before a window edge."""
            if edge_epoch is None:
                row = self._conn.execute(
                    """
                    SELECT reply_count, latest_reply
                    FROM thread_observations
                    WHERE channel_id=? AND thread_ts=?
                      AND source NOT IN ('captured_floor','recovered_backup')
                      AND source NOT LIKE 'derived.%'
                      AND reply_count IS NOT NULL AND latest_reply IS NOT NULL
                    ORDER BY reply_count DESC, CAST(latest_reply AS REAL) DESC
                    LIMIT 1
                    """,
                    (cid, tts),
                ).fetchone()
            else:
                row = self._conn.execute(
                    """
                    SELECT reply_count, latest_reply
                    FROM thread_observations
                    WHERE channel_id=? AND thread_ts=?
                      AND source NOT IN ('captured_floor','recovered_backup')
                      AND source NOT LIKE 'derived.%'
                      AND reply_count IS NOT NULL AND latest_reply IS NOT NULL
                      AND CAST(latest_reply AS REAL) < ?
                    ORDER BY reply_count DESC, CAST(latest_reply AS REAL) DESC
                    LIMIT 1
                    """,
                    (cid, tts, edge_epoch),
                ).fetchone()
            if row is None:
                return None, None
            return int(row["reply_count"]), str(row["latest_reply"])

        def _window_missing_bounds(
            *,
            cid: str,
            tts: str,
            reported_n: int,
            captured_n: int,
            captured_in_win: int,
            last_reply: str | None,
        ) -> tuple[int, int]:
            miss = max(0, reported_n - captured_n)
            last_in_win = False
            last_out_win = False
            if last_reply:
                lr_num = _ts_num(str(last_reply))
                in_since = since_epoch is None or lr_num >= since_epoch
                in_until = until_epoch is None or lr_num < until_epoch
                last_in_win = in_since and in_until
                last_out_win = not last_in_win
            last_uncap = (
                _is_last_reply_uncaptured(cid, tts, last_reply)
                if last_reply
                else False
            )
            has_cap_out = captured_in_win < captured_n
            tts_num = _ts_num(str(tts))
            root_in_win = (since_epoch is None or tts_num >= since_epoch) and (
                until_epoch is None or tts_num < until_epoch
            )
            bounded_until_ok = (until_epoch is None) or last_in_win
            all_in_win = (
                root_in_win
                and bounded_until_ok
                and (not last_out_win)
                and (not has_cap_out)
            )
            if all_in_win:
                min_c = miss
                if last_in_win and last_uncap:
                    min_c = max(min_c, 1)
            elif last_in_win and last_uncap:
                min_c = 1
            else:
                min_c = 0
            max_c = max(0, miss - 1) if last_uncap and last_out_win else miss
            # Observed count growth is not a safe upper bound on missing replies:
            # deletions can offset additions and tips can omit earlier captures
            # (issue #25 Copilot R4). Keep the inventory-derived conservative max.
            max_c = max(max_c, min_c)
            return min_c, max_c

        threads_started = {
            "complete": 0,
            "complete_unverified": 0,
            "partial": 0,
            "never_opened": 0,
            "stale": 0,
            "no_replies": 0,
            "total": 0,
        }
        reported_sum = 0
        captured_sum = 0
        missing_min = 0
        missing_max = 0
        missing_detail: list[dict[str, Any]] = []
        for r in started_rows:
            state = r["coverage_state"] or _compute_coverage_state(
                r["reported_raw"],
                r["captured"],
                last_reply_ts=r["last_reply_ts"],
                reply_users=_parse_reply_users_json(r["reply_users_json"]),
            )
            if state not in threads_started or state == "complete_unverified":
                state = "partial"
            threads_started[state] = threads_started.get(state, 0) + 1
            if state == "no_replies":
                continue
            threads_started["total"] += 1
            reported_n = int(r["reported"] or 0)
            captured_n = int(r["captured"] or 0)
            captured_win_n = int(r["captured_in_window"] or 0)
            verified = _is_count_verified(
                coverage_state=state,
                count_source=r["count_source"],
                reply_count_reported=r["reported_raw"],
                replies_captured=captured_n,
            )
            if state == "complete" and not verified:
                threads_started["complete_unverified"] += 1
            reported_sum += reported_n
            captured_sum += captured_n
            miss = max(0, reported_n - captured_n)
            min_contrib, max_contrib = _window_missing_bounds(
                cid=str(r["channel_id"]),
                tts=str(r["thread_ts"]),
                reported_n=reported_n,
                captured_n=captured_n,
                captured_in_win=captured_win_n,
                last_reply=r["last_reply_ts"],
            )
            missing_min += min_contrib
            missing_max += max_contrib
            if detail and (miss > 0 or min_contrib > 0 or max_contrib > 0 or not verified):
                missing_detail.append(
                    {
                        "channel_id": r["channel_id"],
                        "thread_ts": r["thread_ts"],
                        "kind": "started",
                        "coverage_state": state,
                        "count_source": r["count_source"],
                        "count_verified": verified,
                        "reported": reported_n,
                        "captured": captured_n,
                        "missing": miss,
                        "missing_min_contrib": min_contrib,
                        "missing_max_contrib": max_contrib,
                        "last_reply_ts": r["last_reply_ts"],
                    }
                )

        # Older threads active: captured reply in window OR last_reply_ts in window.
        older_active = 0
        older_captured_replies = 0
        older_missing_replies = 0
        if since_b is not None:
            older_where = "COALESCE(m.workspace_key, c.workspace_key)=?"
            older_params: list[Any] = [wk]
            if channel:
                older_where += " AND t.channel_id=?"
                older_params.append(channel)
            older_where += " AND CAST(t.thread_ts AS REAL) < ?"
            older_params.append(since_b.epoch)
            if exclude_system_subtypes:
                older_where += (
                    f" AND (m.ts IS NULL OR m.subtype IS NULL"
                    f" OR m.subtype NOT IN ({placeholders}))"
                )
                older_params.extend(sorted(_SYSTEM_SUBTYPES))
            activity_parts: list[str] = []
            if until_b is not None:
                activity_parts.append(
                    """EXISTS (
                         SELECT 1 FROM messages r
                         WHERE r.channel_id=t.channel_id AND r.thread_ts=t.thread_ts
                           AND r.ts!=t.thread_ts AND COALESCE(r.is_edit_artifact,0)=0
                           AND r.ts_num >= ? AND r.ts_num < ?
                       )"""
                )
                older_params.extend([since_b.epoch, until_b.epoch])
                activity_parts.append(
                    """(
                         t.last_reply_ts IS NOT NULL AND t.last_reply_ts != ''
                         AND CAST(t.last_reply_ts AS REAL) >= ?
                         AND CAST(t.last_reply_ts AS REAL) < ?
                       )"""
                )
                older_params.extend([since_b.epoch, until_b.epoch])
            else:
                activity_parts.append(
                    """EXISTS (
                         SELECT 1 FROM messages r
                         WHERE r.channel_id=t.channel_id AND r.thread_ts=t.thread_ts
                           AND r.ts!=t.thread_ts AND COALESCE(r.is_edit_artifact,0)=0
                           AND r.ts_num >= ?
                       )"""
                )
                older_params.append(since_b.epoch)
                activity_parts.append(
                    """(
                         t.last_reply_ts IS NOT NULL AND t.last_reply_ts != ''
                         AND CAST(t.last_reply_ts AS REAL) >= ?
                       )"""
                )
                older_params.append(since_b.epoch)
            older_where += " AND (" + " OR ".join(activity_parts) + ")"
            older_rows = self._conn.execute(
                f"""
                SELECT t.channel_id, t.thread_ts, t.coverage_state, t.count_source,
                       t.last_reply_ts, t.reply_users_json,
                       t.reply_count_reported AS reported_raw,
                       COALESCE(t.reply_count_reported, 0) AS reported,
                       (
                         SELECT COUNT(*) FROM messages r
                         WHERE r.channel_id=t.channel_id AND r.thread_ts=t.thread_ts
                           AND r.ts!=t.thread_ts AND COALESCE(r.is_edit_artifact,0)=0
                       ) AS captured,
                       (
                         SELECT COUNT(*) FROM messages r
                         WHERE r.channel_id=t.channel_id AND r.thread_ts=t.thread_ts
                           AND r.ts!=t.thread_ts AND COALESCE(r.is_edit_artifact,0)=0
                           AND r.ts_num >= ?
                           {("AND r.ts_num < ?" if until_b is not None else "")}
                       ) AS captured_in_window
                FROM threads t
                LEFT JOIN messages m ON m.channel_id=t.channel_id AND m.ts=t.thread_ts
                  AND COALESCE(m.is_edit_artifact, 0)=0
                LEFT JOIN channels c ON c.channel_id=t.channel_id
                WHERE {older_where}
                """,
                (
                    [since_b.epoch]
                    + ([until_b.epoch] if until_b is not None else [])
                    + older_params
                ),
            ).fetchall()
            older_active = len(older_rows)
            for r in older_rows:
                reported_n = int(r["reported"] or 0)
                captured_n = int(r["captured"] or 0)
                captured_win_n = int(r["captured_in_window"] or 0)
                state = r["coverage_state"] or _compute_coverage_state(
                    r["reported_raw"],
                    captured_n,
                    last_reply_ts=r["last_reply_ts"],
                    reply_users=_parse_reply_users_json(r["reply_users_json"]),
                )
                verified = _is_count_verified(
                    coverage_state=state,
                    count_source=r["count_source"],
                    reply_count_reported=r["reported_raw"],
                    replies_captured=captured_n,
                )
                miss = max(0, reported_n - captured_n)
                older_captured_replies += captured_win_n
                min_contrib, max_contrib = _window_missing_bounds(
                    cid=str(r["channel_id"]),
                    tts=str(r["thread_ts"]),
                    reported_n=reported_n,
                    captured_n=captured_n,
                    captured_in_win=captured_win_n,
                    last_reply=r["last_reply_ts"],
                )
                missing_min += min_contrib
                missing_max += max_contrib
                older_missing_replies += max_contrib
                if detail and (miss > 0 or min_contrib > 0 or max_contrib > 0 or not verified):
                    missing_detail.append(
                        {
                            "channel_id": r["channel_id"],
                            "thread_ts": r["thread_ts"],
                            "kind": "older",
                            "coverage_state": state,
                            "count_source": r["count_source"],
                            "count_verified": verified,
                            "reported": reported_n,
                            "captured": captured_n,
                            "missing": miss,
                            "missing_min_contrib": min_contrib,
                            "missing_max_contrib": max_contrib,
                            "last_reply_ts": r["last_reply_ts"],
                        }
                    )

        missing_replies: dict[str, Any] = {"min": missing_min, "max": missing_max}
        if detail:
            missing_replies["detail"] = missing_detail

        snap_row = self._conn.execute(
            "SELECT MAX(finished_at) AS as_of FROM snapshots WHERE finished_at IS NOT NULL"
        ).fetchone()
        as_of = str(snap_row["as_of"]) if snap_row and snap_row["as_of"] else None

        chan_rows = self._conn.execute(
            """
            SELECT DISTINCT channel_id FROM (
              SELECT channel_id FROM channels WHERE workspace_key=?
              UNION
              SELECT channel_id FROM channel_workspaces WHERE workspace_key=?
              UNION
              SELECT channel_id FROM messages WHERE workspace_key=?
            )
            ORDER BY channel_id
            """,
            (wk, wk, wk),
        ).fetchall()
        chan_ids = [str(cr["channel_id"]) for cr in chan_rows]
        if channel:
            chan_ids = [cid for cid in chan_ids if cid == channel]

        channels_freshness: dict[str, dict[str, Any]] = {}
        for cid in chan_ids:
            cap_row = self._conn.execute(
                """
                SELECT ts FROM messages
                WHERE channel_id=? AND COALESCE(is_edit_artifact,0)=0
                ORDER BY ts_num DESC LIMIT 1
                """,
                (cid,),
            ).fetchone()
            cs_row = self._conn.execute(
                """
                SELECT latest_ts_reported, newest_captured_ts
                FROM channel_status WHERE channel_id=?
                """,
                (cid,),
            ).fetchone()
            newest_captured: str | None = (
                str(cap_row["ts"])
                if cap_row and cap_row["ts"]
                else (
                    str(cs_row["newest_captured_ts"])
                    if cs_row and cs_row["newest_captured_ts"]
                    else None
                )
            )
            candidates: list[str] = []
            if newest_captured:
                candidates.append(newest_captured)
            if cs_row and cs_row["latest_ts_reported"]:
                candidates.append(str(cs_row["latest_ts_reported"]))
            thr_max = self._conn.execute(
                """
                SELECT
                  (
                    SELECT last_reply_ts FROM threads
                    WHERE channel_id=? AND last_reply_ts IS NOT NULL AND last_reply_ts!=''
                    ORDER BY CAST(last_reply_ts AS REAL) DESC LIMIT 1
                  ) AS max_lr,
                  (
                    SELECT thread_ts FROM threads
                    WHERE channel_id=?
                    ORDER BY CAST(thread_ts AS REAL) DESC LIMIT 1
                  ) AS max_tts
                """,
                (cid, cid),
            ).fetchone()
            if thr_max:
                if thr_max["max_lr"]:
                    candidates.append(str(thr_max["max_lr"]))
                if thr_max["max_tts"]:
                    candidates.append(str(thr_max["max_tts"]))
            newest_known = (
                max(candidates, key=_ts_num) if candidates else None
            )
            if not channel and newest_captured is None and newest_known is None:
                continue
            possibly_incomplete = bool(
                newest_known
                and (
                    not newest_captured
                    or _ts_num(newest_known) > _ts_num(newest_captured)
                )
            )
            channels_freshness[cid] = {
                "newest_captured_ts": newest_captured,
                "newest_known_ts": newest_known,
                "possibly_incomplete": possibly_incomplete,
            }

        return {
            "workspace": wk,
            "channel": channel,
            "as_of": as_of,
            "channels": channels_freshness,
            "messages": messages,
            "top_level": top_level,
            "replies": replies,
            "excluded_edit_artifacts": excluded_edit_artifacts,
            "system_subtype_messages": system_count,
            "threads_started": threads_started,
            "reported_replies": reported_sum,
            "captured_replies": captured_sum,
            "missing_replies": missing_replies,
            "older_threads_active": older_active,
            "older_threads_captured_replies": older_captured_replies,
            "older_threads_missing_replies": older_missing_replies,
            "resolved": resolved_bounds_dict(since=since_b, until=until_b, tz=tz),
            "exclude_system_subtypes": exclude_system_subtypes,
        }

    def _begin_immediate(self) -> bool:
        """Start BEGIN IMMEDIATE. True if we opened it (caller may commit).

        Only treats 'within a transaction' as already-locked; lock timeouts raise.
        """
        try:
            self._conn.execute("BEGIN IMMEDIATE")
            return True
        except sqlite3.OperationalError as exc:
            if "within a transaction" in str(exc).lower():
                return False
            raise

    _EMBED_OP_LOCK_META_KEY = "embedding_op_lock"  # dual-protocol with older builds
    _LEGACY_EMBED_OP_OWNER_RE = re.compile(r"^(?:cli-rebuild|daemon)-(\d+)$")

    @staticmethod
    def _process_alive(pid: int) -> bool:
        """Best-effort liveness for legacy-only meta holders during upgrades."""
        if pid <= 0:
            return False
        if sys.platform == "win32":
            import ctypes

            process_query_limited_information = 0x1000
            handle = ctypes.windll.kernel32.OpenProcess(
                process_query_limited_information, False, int(pid)
            )
            if not handle:
                # Distinguish access-denied (live) from missing (dead).
                err = ctypes.GetLastError()
                return err == 5  # ERROR_ACCESS_DENIED
            ctypes.windll.kernel32.CloseHandle(handle)
            return True
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError:
            return False
        return True

    def _embed_lock_paths(self) -> list[Path]:
        """Sidecar paths deduplicated by file identity (not string equality).

        Includes an inode-keyed lock, path-string sidecars, and any existing
        ``*embedding_op*.lock`` already in the DB directory (so an older build
        holding a symlink alias sidecar blocks us instead of overlapping).
        """
        resolved_db = self.path.resolve()
        parent = resolved_db.parent
        candidates: list[Path] = []
        with contextlib.suppress(OSError):
            st = resolved_db.stat()
            candidates.append(parent / f".embedding_op.{st.st_dev}-{st.st_ino}.lock")
        candidates.append(Path(str(resolved_db) + ".embedding_op.lock"))
        candidates.append(Path(str(self.path) + ".embedding_op.lock"))
        # Only this archive's basename sidecars — never other DBs in the dir.
        stem = resolved_db.name
        with contextlib.suppress(OSError):
            direct = parent / f"{stem}.embedding_op.lock"
            candidates.append(direct)
        unique: list[Path] = []
        for p in candidates:
            p.parent.mkdir(parents=True, exist_ok=True)
            if not p.exists():
                with contextlib.suppress(OSError):
                    p.write_text("0", encoding="utf-8")
            dup = False
            for u in unique:
                try:
                    if os.path.samefile(p, u):
                        dup = True
                        break
                except OSError:
                    if p.resolve() == u.resolve():
                        dup = True
                        break
            if not dup:
                unique.append(p)
        return unique

    def _lock_embed_file(self, fh: TextIO) -> None:
        """Exclusive, non-blocking byte-range / flock; raises OSError if busy."""
        fh.seek(0)
        if fh.read(1) == "":
            fh.write("0")
            fh.flush()
        fh.seek(0)
        if sys.platform == "win32":
            import msvcrt

            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _unlock_embed_file(self, fh: TextIO) -> None:
        fh.seek(0)
        if sys.platform == "win32":
            import msvcrt

            with contextlib.suppress(OSError):
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            with contextlib.suppress(OSError):
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)

    def _probe_file_locks_busy(self) -> bool:
        """True if any dual-path sidecar is currently held by another process."""
        for path in self._embed_lock_paths():
            try:
                fh = path.open("a+")
            except OSError:
                continue
            try:
                self._lock_embed_file(fh)
            except OSError:
                fh.close()
                return True
            with contextlib.suppress(Exception):
                self._unlock_embed_file(fh)
            with contextlib.suppress(Exception):
                fh.close()
        return False

    def _parse_legacy_embed_meta(
        self, raw: str | None
    ) -> tuple[str, int | None, str | None] | None:
        """Return ``(owner, pid, protocol)`` for a dual-protocol meta lock row."""
        if not raw:
            return None
        with contextlib.suppress(json.JSONDecodeError, TypeError, ValueError):
            data = json.loads(raw)
            if isinstance(data, dict) and data.get("owner"):
                pid_raw = data.get("pid")
                pid = int(pid_raw) if pid_raw is not None else None
                if pid is None:
                    m = self._LEGACY_EMBED_OP_OWNER_RE.match(str(data["owner"]))
                    if m:
                        pid = int(m.group(1))
                protocol = str(data["protocol"]) if data.get("protocol") else None
                return str(data["owner"]), pid, protocol
        m = self._LEGACY_EMBED_OP_OWNER_RE.match(raw)
        if m:
            return raw, int(m.group(1)), None
        return raw, None, None

    _EMBED_OP_LOCK_LEASE_S = 120.0

    def _legacy_meta_blocks(self, owner: str, *, holding_files: bool) -> bool:
        """True if another live holder still owns the meta lock row.

        ``file+meta`` claims are authoritative only while the OS file lock is
        held. When we already hold the files, prior ``file+meta`` rows are
        superseded. Legacy-only rows still use PID liveness.
        """
        row = self._conn.execute(
            "SELECT value FROM meta WHERE key=?", (self._EMBED_OP_LOCK_META_KEY,)
        ).fetchone()
        parsed = self._parse_legacy_embed_meta(str(row["value"]) if row else None)
        if not parsed:
            return False
        other, pid, protocol = parsed
        if other == owner:
            return False
        if protocol == "file+meta":
            if holding_files:
                return False
            return self._probe_file_locks_busy()
        if pid is not None:
            return self._process_alive(pid)
        # Opaque legacy row without PID: preserve exclusion.
        return True

    def _claim_legacy_meta(
        self, owner: str, *, holding_files: bool, lease_s: float | None = None
    ) -> bool:
        """Claim/refresh the meta lock under IMMEDIATE; False if blocked."""
        lease = self._EMBED_OP_LOCK_LEASE_S if lease_s is None else float(lease_s)
        started = self._begin_immediate()
        try:
            if self._legacy_meta_blocks(owner, holding_files=holding_files):
                if started:
                    self._conn.commit()
                return False
            # Short renewable expires_at so 918c1ec-era lease readers can
            # recover after a crash; renew_embedding_op_lock refreshes it.
            payload = json.dumps(
                {
                    "owner": owner,
                    "pid": os.getpid(),
                    "expires_at": time.time() + max(lease, 1.0),
                    "protocol": "file+meta",
                }
            )
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (self._EMBED_OP_LOCK_META_KEY, payload),
            )
            if started:
                self._conn.commit()
            return True
        except Exception:
            if started:
                with contextlib.suppress(sqlite3.Error):
                    self._conn.rollback()
            raise

    def _clear_legacy_meta(self, owner: str) -> None:
        started = self._begin_immediate()
        try:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key=?",
                (self._EMBED_OP_LOCK_META_KEY,),
            ).fetchone()
            parsed = self._parse_legacy_embed_meta(str(row["value"]) if row else None)
            if parsed and parsed[0] == owner:
                self._conn.execute(
                    "DELETE FROM meta WHERE key=?",
                    (self._EMBED_OP_LOCK_META_KEY,),
                )
            if started:
                self._conn.commit()
        except Exception:
            if started:
                with contextlib.suppress(sqlite3.Error):
                    self._conn.rollback()
            raise

    def _release_embed_file_lock(self) -> None:
        owner = self._embed_lock_owner
        fhs = list(self._embed_lock_fhs)
        self._embed_lock_fhs = []
        self._embed_lock_owner = None
        for fh in fhs:
            with contextlib.suppress(Exception):
                self._unlock_embed_file(fh)
            with contextlib.suppress(Exception):
                fh.close()
        if owner is not None:
            with contextlib.suppress(Exception):
                self._clear_legacy_meta(owner)

    def embedding_op_lock_held(self) -> bool:
        """True when the OS file lock or a live legacy meta holder is present."""
        if self._embed_lock_fhs:
            return True
        with contextlib.suppress(Exception):
            if self._legacy_meta_blocks(owner="", holding_files=False):
                return True
        return self._probe_file_locks_busy()

    def embedding_op_lock_owned(self, owner: str) -> bool:
        """True if this repository instance holds the lock for ``owner``."""
        return bool(self._embed_lock_fhs) and self._embed_lock_owner == owner

    def acquire_embedding_op_lock(self, owner: str, *, lease_s: float | None = None) -> bool:
        """Acquire crash-released OS file locks, then dual-protocol meta claim.

        File locks are taken first so claim/steal races cannot leave an active
        file holder without metadata. ``lease_s`` is ignored.
        """
        del lease_s
        if self._embed_lock_fhs:
            return self._embed_lock_owner == owner
        fhs: list[TextIO] = []
        claimed_meta = False
        try:
            for path in self._embed_lock_paths():
                path.parent.mkdir(parents=True, exist_ok=True)
                fh: TextIO = path.open("a+")
                fhs.append(fh)
                self._lock_embed_file(fh)
            if not self._claim_legacy_meta(owner, holding_files=True):
                raise OSError("embedding_op_meta_blocked")
            claimed_meta = True
            self._embed_lock_fhs = fhs
            self._embed_lock_owner = owner
            return True
        except Exception:
            for fh in fhs:
                with contextlib.suppress(Exception):
                    self._unlock_embed_file(fh)
                with contextlib.suppress(Exception):
                    fh.close()
            if claimed_meta:
                with contextlib.suppress(Exception):
                    self._clear_legacy_meta(owner)
            return False

    def renew_embedding_op_lock(self, owner: str, *, lease_s: float | None = None) -> bool:
        """Fence + refresh short meta lease while the OS lock is held.

        Ownership check and lease write happen under one IMMEDIATE transaction
        so a legacy worker cannot slip in between.
        """
        if not self.embedding_op_lock_owned(owner):
            return False
        lease = self._EMBED_OP_LOCK_LEASE_S if lease_s is None else float(lease_s)
        started = self._begin_immediate()
        try:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key=?",
                (self._EMBED_OP_LOCK_META_KEY,),
            ).fetchone()
            parsed = self._parse_legacy_embed_meta(str(row["value"]) if row else None)
            # Missing or foreign row = lost ownership (do not recreate).
            if not parsed or parsed[0] != owner:
                if started:
                    self._conn.commit()
                return False
            payload = json.dumps(
                {
                    "owner": owner,
                    "pid": os.getpid(),
                    "expires_at": time.time() + max(lease, 1.0),
                    "protocol": "file+meta",
                }
            )
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (self._EMBED_OP_LOCK_META_KEY, payload),
            )
            if started:
                self._conn.commit()
            return True
        except Exception:
            if started:
                with contextlib.suppress(sqlite3.Error):
                    self._conn.rollback()
            raise

    def heartbeat_embedding_op_lock(self) -> bool:
        """Renew the short meta lease if this instance holds the op lock.

        Called from long rebuild/embed loops so 918c1ec-era lease readers
        cannot steal mid-operation.
        """
        owner = self._embed_lock_owner
        if not owner or not self._embed_lock_fhs:
            return True
        return self.renew_embedding_op_lock(owner)

    def release_embedding_op_lock(self, owner: str) -> None:
        """Release the OS file locks and dual-protocol meta row if owned."""
        if self._embed_lock_owner != owner:
            return
        self._release_embed_file_lock()

    def _ensure_dirty_seq_initialized(self) -> None:
        """Seed ``window_dirty_seq`` above legacy map gens; never overwrite."""
        key = "window_dirty_seq"
        row = self._conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        if row:
            return
        existing_max = max(self._dirty_window_map().values(), default=0)
        # INSERT OR IGNORE — a concurrent mark must not be clobbered by a
        # stale legacy seed computed before that mark committed.
        self._conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES (?, ?)",
            (key, str(existing_max)),
        )

    def _next_dirty_generation(self) -> int:
        """Monotonic generation that never restarts after acknowledgements."""
        self._ensure_dirty_seq_initialized()
        key = "window_dirty_seq"
        row = self._conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        current = int(row["value"]) if row else 0
        existing_max = max(self._dirty_window_map().values(), default=0)
        n = max(current, existing_max) + 1
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (key, str(n)),
        )
        return n

    def mark_windows_dirty(self, channel_id: str) -> None:
        """Queue a channel for deferred window-doc rebuild (bump generation)."""
        started = self._begin_immediate()
        try:
            data = self._dirty_window_map()
            data[channel_id] = self._next_dirty_generation()
            self._write_dirty_window_map(data)
            if started:
                self._conn.commit()
        except Exception:
            if started:
                with contextlib.suppress(sqlite3.Error):
                    self._conn.rollback()
            raise

    def peek_dirty_window_channels(self) -> list[tuple[str, int]]:
        """Return (channel_id, generation) without clearing."""
        started = self._begin_immediate()
        try:
            self._ensure_dirty_seq_initialized()
            out = list(self._dirty_window_map().items())
            if started:
                self._conn.commit()
            return out
        except Exception:
            if started:
                with contextlib.suppress(sqlite3.Error):
                    self._conn.rollback()
            raise

    def ack_dirty_window_channel(self, channel_id: str, generation: int) -> None:
        """Ack only if ``generation`` still matches (newer marks stay dirty)."""
        started = self._begin_immediate()
        try:
            self._ensure_dirty_seq_initialized()
            data = self._dirty_window_map()
            cur = data.get(channel_id)
            if cur is not None and int(cur) == int(generation):
                del data[channel_id]
                self._write_dirty_window_map(data)
            if started:
                self._conn.commit()
        except Exception:
            if started:
                with contextlib.suppress(sqlite3.Error):
                    self._conn.rollback()
            raise

    def _read_whats_new_cursor(self, meta_key: str, store: Path | None) -> str:
        default = "1970-01-01T00:00:00Z"
        if store is not None:
            try:
                data = json.loads(store.read_text(encoding="utf-8"))
                val = data.get(meta_key)
                if isinstance(val, str) and val:
                    return val
            except (OSError, json.JSONDecodeError):
                pass
        if not self.read_only:
            row = self._conn.execute("SELECT value FROM meta WHERE key=?", (meta_key,)).fetchone()
            if row:
                return str(row["value"])
        return default

    def _write_whats_new_cursor(self, meta_key: str, value: str, store: Path | None) -> None:
        if store is not None:
            data: dict[str, Any] = {}
            with contextlib.suppress(OSError, json.JSONDecodeError):
                data = json.loads(store.read_text(encoding="utf-8"))
            data[meta_key] = value
            store.parent.mkdir(parents=True, exist_ok=True)
            store.write_text(json.dumps(data, indent=2), encoding="utf-8")
            return
        if self.read_only:
            return
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (meta_key, value),
        )
        self._conn.commit()

    def scan_for_token_leak(self) -> list[str]:
        """Return table names where xox* bytes appear (should be empty)."""
        offenders: list[str] = []
        for table in (
            "message_versions",
            "messages",
            "workspaces",
            "channels",
            "users",
            "change_log",
            "files",
            "saved_items",
            "canvases",
            "drafts",
            "search_docs",
        ):
            try:
                rows = self._conn.execute(f"SELECT * FROM {table}").fetchall()
            except sqlite3.Error:
                continue
            for r in rows:
                blob = " ".join("" if v is None else str(v) for v in r).encode("utf-8", "replace")
                if _XOX_RE.search(blob):
                    offenders.append(table)
                    break
        return offenders
