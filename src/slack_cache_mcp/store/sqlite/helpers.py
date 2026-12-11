"""Shared SQLite archive helpers (no repository state)."""
from __future__ import annotations

import base64
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

# Required so ``from …helpers import *`` exposes underscore names to mixins.
__all__ = [
    "SCHEMA_VERSION",
    "_SCHEMA_PATH",
    "_EXPLICIT_COUNT_SOURCES",
    "_DERIVED_CAPTURED_REPLY_SOURCE",
    "_LOCAL_CAPTURE_SOURCE_KINDS",
    "_LOCAL_CAPTURE_KIND_SQL",
    "_XOX_RE",
    "_NOT_EDIT_ARTIFACT",
    "_NOT_EDIT_ARTIFACT_M",
    "_SYSTEM_SUBTYPES",
    "_READ_CHANNEL_MAX_LIMIT",
    "_EPOCH_SEEN_AT",
    "_EPOCH_SEEN_AT_ALIASES",
    "_BARE_ISO_Z_GLOB",
    "_UNKNOWN_FIELD_HLC",
    "_DIRECTORY_CLOCK_EPOCH_META",
    "_DIRECTORY_CLOCK_EPOCH_REPAIR",
    "_REPAIR_HLC_KEY",
    "_ASSOC_REPAIR_HLC_KEY",
    "_is_epoch_seen_at",
    "_pad_bare_iso_z",
    "_format_iso_z",
    "_utc_now",
    "_hlc_wall_to_iso",
    "_ensure_hlc_after",
    "_ts_num",
    "_encode_ts_cursor",
    "_decode_ts_cursor",
    "_raw_has_blocks_or_files",
    "_parse_reply_users_json",
    "_reply_count_is_unknown",
    "_compute_coverage_state",
    "_is_count_verified",
    "_hlc_dominates",
    "_loads_dict",
    "_load_field_hlcs",
    "_dump_field_hlcs",
    "_real_field_hlc",
    "_merge_sparse_field",
    "_directory_seed_field_hlcs",
    "_directory_take_field",
    "_directory_apply_repair_hlc",
    "_directory_row_wins",
    "_filter_clause",
]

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

def _raw_has_blocks_or_files(raw: str | dict[str, Any] | None) -> bool:
    obj = raw if isinstance(raw, dict) else (_loads_dict(raw) or {})
    files = obj.get("files")
    if isinstance(files, list) and any(isinstance(f, dict) and f.get("id") for f in files):
        return True
    blocks = obj.get("blocks")
    return isinstance(blocks, list) and bool(blocks)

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

_LOADS_DICT_UNSET: Any = object()


def _loads_dict(
    raw: str | None,
    *,
    default: dict[str, Any] | None | object = _LOADS_DICT_UNSET,
) -> dict[str, Any] | None:
    """Parse JSON object text.

    Returns ``default`` (``{}`` when omitted) on missing / failure / non-object.
    Pass ``default=None`` to distinguish parse failure from a valid empty ``{}``.
    """
    fallback: dict[str, Any] | None = {} if default is _LOADS_DICT_UNSET else default  # type: ignore[assignment]
    if not raw:
        return fallback
    try:
        data = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return fallback
    return data if isinstance(data, dict) else fallback

def _load_field_hlcs(raw: str | None) -> dict[str, str]:
    data = _loads_dict(raw) or {}
    return {
        key: value
        for key, value in data.items()
        if isinstance(key, str) and isinstance(value, str)
    }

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

def _directory_seed_field_hlcs(
    pairs: tuple[tuple[str, Any], ...] | list[tuple[str, Any]],
    *,
    hlc: str,
    incoming_field_hlcs: dict[str, str] | None,
    fill_nulls_only: bool,
) -> dict[str, str]:
    """Seed per-field clocks for a new directory row (workspace/channel/user)."""
    field_hlcs: dict[str, str] = {}
    for key, val in pairs:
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
    return field_hlcs

def _directory_take_field(
    field_hlcs: dict[str, str],
    field: str,
    current: Any,
    incoming: Any,
    *,
    hlc: str,
    incoming_field_hlcs: dict[str, str] | None,
    force_fields: bool,
    effective_fill_nulls: bool,
) -> Any:
    """Shared directory LWW / fill-nulls / force_fields merge for one sparse field."""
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
            incoming_field_hlcs.get(field) if incoming_field_hlcs is not None else None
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

def _directory_apply_repair_hlc(
    field_hlcs: dict[str, str],
    *,
    force_fields: bool,
    effective_fill_nulls: bool,
    incoming_field_hlcs: dict[str, str] | None,
) -> None:
    if force_fields and not effective_fill_nulls and incoming_field_hlcs:
        repair_hlc = incoming_field_hlcs.get(_REPAIR_HLC_KEY)
        if repair_hlc:
            field_hlcs[_REPAIR_HLC_KEY] = repair_hlc

def _directory_row_wins(
    *,
    hlc: str,
    existing_updated_hlc: str | None,
    effective_fill_nulls: bool,
) -> bool:
    if effective_fill_nulls:
        return False
    return _hlc_dominates(hlc, existing_updated_hlc)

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

