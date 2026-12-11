"""Snapshot -> decode -> vault -> ingest pipeline (M1 one-shot + M2 cycles)."""

from __future__ import annotations

import contextlib
import hashlib
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import ulid

from slack_cache_mcp.config import Settings
from slack_cache_mcp.desktop.chromium import httpcache
from slack_cache_mcp.desktop.chromium.idb_backend import detect_idb_backend, open_idb_backend
from slack_cache_mcp.desktop.chromium.idb_values import decode_blob_file, idb_origin_dir_name
from slack_cache_mcp.desktop.locate import (
    SlackProfile,
    discover_profiles,
    infer_override_kind,
    redact_path,
)
from slack_cache_mcp.desktop.sanitize import sanitize
from slack_cache_mcp.desktop.slack import (
    canvas,
    downloads,
    localstate,
    notifications_win,
    redux,
    rootstate,
    session_scan,
)
from slack_cache_mcp.desktop.snapshot import (
    ALLOWLIST_DESKTOP,
    ALLOWLIST_EDGE_IDB,
    SnapshotStats,
    snapshot_profile,
)
from slack_cache_mcp.domain.models import Channel, MessageObservation, Workspace
from slack_cache_mcp.ingest.coverage import extract_channel_windows, suspected_missing, ts_key
from slack_cache_mcp.ingest.hlc import HLC
from slack_cache_mcp.paths import assert_data_dir_outside_sources, secure_data_dir
from slack_cache_mcp.store.sqlite.repo import SqliteRepository
from slack_cache_mcp.vault.store import VaultStore


def _format_iso_z(dt: datetime) -> str:
    """UTC ISO-8601 with always-padded 6-digit fractional seconds.

    Bare ``…:17Z`` sorts *after* ``…:17.000001Z`` lexicographically, so every
    persisted observation timestamp must use the same fractional form.
    """
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"


def _utc_now() -> str:
    return _format_iso_z(datetime.now(UTC).replace(microsecond=0))


def _ordered_seen_at(base_seen_at: str, order_key: int) -> str:
    """Derive a distinct, order-preserving ISO-8601 seen_at from a dense rank.

    Keeps historical observation runs separable by IDB sequence order
    (issue #23 P2-2) without inventing far-future capture times. ``order_key``
    must be a dense rank (0, 1, 2, …) assigned after sorting by raw IDB seq —
    not the raw LevelDB sequence itself.

    Always emits a 6-digit fractional second so lexical order matches numeric
    order and stays compatible with ``_utc_now()`` (same format family).
    """
    from datetime import timedelta

    rank = max(0, int(order_key or 0))
    try:
        dt = datetime.fromisoformat(base_seen_at.replace("Z", "+00:00"))
    except ValueError:
        return base_seen_at
    ordered = dt.replace(microsecond=0) + timedelta(microseconds=rank)
    return _format_iso_z(ordered)


def _hist_dense_rank_plan(
    items: list[tuple[int, str]],
) -> list[tuple[int, str, int]]:
    """Sort ``(idb_seq, kind)`` pairs and assign dense ranks (0..n-1).

    Used by historical harvest and regression tests so state and standalone
    message records share one global IDB order.
    """
    ordered = sorted(items, key=lambda item: item[0])
    return [(seq, kind, rank) for rank, (seq, kind) in enumerate(ordered)]


def _source_id(device_id: str, path: Path) -> str:
    raw = f"{device_id}:{path.resolve().as_posix()}".encode()
    return hashlib.sha256(raw).hexdigest()[:32]


def _state_sha(state: Any) -> str:
    clean = sanitize(state)
    blob = json.dumps(clean, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


class CredentialScratchError(RuntimeError):
    """Raised when Local Storage credential scratch cannot be removed from the mirror."""


def _rmtree_credential_scratch(path: Path) -> None:
    """Delete a path tree, clearing read-only bits; raise if anything remains."""
    import os
    import stat

    def _onexc(func: Any, p: str, exc: BaseException) -> None:
        try:
            os.chmod(p, stat.S_IWRITE)
            func(p)
        except Exception as retry_exc:
            raise CredentialScratchError(
                f"cannot remove credential scratch path {p}: {retry_exc}"
            ) from retry_exc

    if path.is_dir():
        shutil.rmtree(path, onexc=_onexc)
    elif path.is_file() or path.is_symlink():
        try:
            path.unlink()
        except PermissionError:
            os.chmod(path, stat.S_IWRITE)
            path.unlink()
    if path.exists():
        raise CredentialScratchError(f"credential scratch still present after delete: {path}")


def _scrub_credential_scratch(mirror: Path) -> None:
    """Physically delete Local Storage copies (may contain tokens) and drop manifest entries.

    PLAN §5.2: parse allowlisted fields, then securely remove the ephemeral mirror copy.
    Deletion failures are fatal — silent leftover token files are not acceptable.
    """
    local_storage = mirror / "Local Storage"
    if local_storage.exists():
        _rmtree_credential_scratch(local_storage)
    manifest_path = mirror / "manifest.json"
    if not manifest_path.is_file():
        return
    try:
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return
    files = data.get("files") if isinstance(data, dict) else None
    if not isinstance(files, dict):
        return
    for key in list(files):
        if key == "Local Storage" or key.startswith("Local Storage/"):
            files.pop(key, None)
    data["files"] = files
    manifest_path.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")


def _filter_dms(
    channels: list[Channel],
    messages: list[MessageObservation],
    *,
    capture_dms: bool,
) -> tuple[list[Channel], list[MessageObservation]]:
    if capture_dms:
        return channels, messages
    dm_ids = {c.channel_id for c in channels if c.kind in {"im", "mpim"}}
    channels = [c for c in channels if c.channel_id not in dm_ids]
    messages = [m for m in messages if m.channel_id not in dm_ids]
    return channels, messages


def _idb_dir_fingerprint(idb_dir: Path) -> str | None:
    """Stable SHA-256 fingerprint of IndexedDB files in the mirror (excludes LOCK)."""
    if not idb_dir.is_dir():
        return None
    entries: list[str] = []
    for p in sorted(idb_dir.rglob("*")):
        if p.is_symlink() or not p.is_file() or p.name == "LOCK":
            continue
        rel = p.relative_to(idb_dir).as_posix()
        try:
            st = p.stat()
        except OSError:
            continue
        h = hashlib.sha256()
        try:
            with p.open("rb") as fh:
                while chunk := fh.read(65536):
                    h.update(chunk)
        except OSError:
            continue
        entries.append(f"{rel}:{st.st_size}:{h.hexdigest()}")
    if not entries:
        return None
    return hashlib.sha256("\n".join(entries).encode("utf-8")).hexdigest()


def _idb_record_generation_id(
    *,
    database: str,
    store: str,
    key: str,
    seq: int | None,
    payload_fp: str = "",
    source_id: str = "",
    seqless_epoch: int = 0,
) -> str:
    """Stable identity for one IndexedDB value generation (issue #29).

    LevelDB ``seq`` uniquely identifies a generation of a key. ``source_id``
    scopes the id to a Slack profile/device so independent caches that happen
    to share database/store/key/seq do not collide. When ``seq`` is missing
    (SQLite IDB / sidecars), ``payload_fp`` plus ``seqless_epoch`` salt the id
    so A→B→A across snapshots stays distinct while idle re-harvests of the
    tip payload reuse the same epoch (callers must pass ``seq=None``, not ``0``).
    """
    seq_part = str(int(seq)) if seq is not None else "none"
    base = f"{source_id}\0{database}\0{store}\0{key}\0{seq_part}"
    if seq is None:
        base = f"{base}\0{payload_fp}\0epoch:{int(seqless_epoch)}"
    return hashlib.sha256(base.encode("utf-8")).hexdigest()[:32]


def _record_identity_key(rec: Any) -> str:
    """Generation identity key: typed ``identity_key`` when set, else ``key``.

    An explicit empty ``identity_key`` means keyless/ambiguous (do not fall
    back to the logical canvas key — Copilot R14).
    """
    if getattr(rec, "identity_key", None) is not None:
        return str(rec.identity_key)
    return str(getattr(rec, "key", "") or "")


def _seqless_slot_key(
    *,
    kind: str,
    database: str,
    store: str,
    key: str,
    payload: dict[str, Any] | Any,
    payload_fp: str,
) -> str:
    """Stable tip/epoch slot for a seq-less IDB record (issue #29).

    Non-empty keys (including numeric) are first-class. Empty keys fall back to
    message ``channel|ts``, else a payload-scoped slot so distinct keyless state
    rows do not share one epoch counter (Copilot R6/R7).
    """
    db = str(database or "")
    store_s = str(store or "")
    raw = str(key or "").strip()
    if raw:
        return f"{db}\0{store_s}\0{raw}"
    if kind == "message" and isinstance(payload, dict):
        cid = payload.get("channel")
        ts = payload.get("ts")
        if cid and ts:
            return f"{db}\0{store_s}\0msg:{cid}|{ts}"
    if payload_fp:
        return f"{db}\0{store_s}\0__empty__:{payload_fp}"
    return f"{db}\0{store_s}\0__empty__"


def _tag_edge_observations(messages: list[MessageObservation]) -> None:
    """Mark Edge-browser sightings with edge.* source labels (same ranks as desktop)."""
    for obs in messages:
        obs.source = redux.edge_source_label(obs.source)
        obs.source_rank = redux.SOURCE_RANK.get(obs.source, obs.source_rank)


def _apply_coverage_and_suspected(
    repo: SqliteRepository,
    clean: dict[str, Any],
    *,
    state_sha256: str,
    seen_at: str,
    apply_suspected: bool = True,
    protect_edge_sightings: bool = True,
) -> int:
    """Update coverage ranges / channel_status and mark suspected deletions. Returns count marked.

    Edge streams never drive suspected deletion (gap-fillers, not deletion authority).
    Desktop streams skip ts that already have ``edge.*`` sightings so a thinner desktop
    window cannot hide Edge-filled reply bodies.
    """
    marked_total = 0
    latests = clean.get("channelLatests") if isinstance(clean.get("channelLatests"), dict) else {}
    unreads = clean.get("unreadCounts") if isinstance(clean.get("unreadCounts"), dict) else {}
    for win in extract_channel_windows(clean):
        repo.upsert_coverage_range(
            win.channel_id,
            win.start_ts,
            win.end_ts,
            contiguous_to_latest=win.contiguous_to_latest,
            seen_at=seen_at,
        )
        # Only load archive ts that fall inside this window (avoid O(N) full-channel scans).
        known_in_window = repo.list_known_message_ts(
            win.channel_id, start_ts=win.start_ts, end_ts=win.end_ts
        )
        ordered = sorted(win.message_ts, key=ts_key)
        latest_reported = None
        if isinstance(latests, dict):
            raw = latests.get(win.channel_id)
            if isinstance(raw, dict) and raw.get("ts"):
                latest_reported = str(raw["ts"])
            elif isinstance(raw, str):
                latest_reported = raw
        unread = None
        if isinstance(unreads, dict) and win.channel_id in unreads:
            u = unreads[win.channel_id]
            if isinstance(u, (int, float)):
                unread = int(u)
            elif isinstance(u, dict) and isinstance(u.get("count"), (int, float)):
                unread = int(u["count"])
        repo.update_channel_status(
            win.channel_id,
            newest_ts=ordered[-1] if ordered else None,
            oldest_ts=ordered[0] if ordered else None,
            captured_count=repo.count_messages(win.channel_id),
            latest_ts_reported=latest_reported,
            unread_count=unread,
            seen_at=seen_at,
        )
        if apply_suspected and win.contiguous_to_latest:
            missing = suspected_missing(previously_seen=known_in_window, window=win)
            if protect_edge_sightings and missing:
                missing -= repo.list_edge_sighted_ts(win.channel_id, missing)
            marked = repo.apply_suspected_deletions(
                win.channel_id,
                missing,
                state_sha256=state_sha256,
                seen_at=seen_at,
            )
            marked_total += len(marked)
    return marked_total


def _scrub_edge_raw_idb(mirror: Path) -> None:
    """After Edge ingest, delete raw IndexedDB copies (may contain tokens in Redux blobs).

    Sanitized content already lives in the vault/archive. Manifest entries for IndexedDB
    are dropped so the next cycle re-copies from the live Edge profile when needed.
    """
    idb = mirror / "IndexedDB"
    if idb.exists():
        _rmtree_credential_scratch(idb)
    manifest_path = mirror / "manifest.json"
    if not manifest_path.is_file():
        return
    try:
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return
    files = data.get("files") if isinstance(data, dict) else None
    if not isinstance(files, dict):
        return
    for key in list(files):
        if key == "IndexedDB" or str(key).startswith("IndexedDB/"):
            files.pop(key, None)
    data["files"] = files
    manifest_path.write_text(json.dumps(data, indent=2, sort_keys=True), encoding="utf-8")


def _record_sightings_from_state(
    *,
    repo: SqliteRepository,
    clean: dict[str, Any],
    edge_mode: bool,
    capture_dms: bool,
    device_id: str,
    snapshot_id: str,
    state_sha256: str,
    seen_at: str,
    hlc: HLC,
    record_thread_observations: bool = True,
) -> tuple[int, dict[str, int], dict[str, int]]:
    """Extract messages and upsert sightings (used for new and known state generations).

    For known generations, pass ``record_thread_observations=False`` so thread
    observation ``last_seen`` / sightings are not re-stamped (issue #23 P1-2).
    """
    _ws, channels, _users, _files, messages, _reactions, _saved = redux.extract_all(clean)
    _channels, messages = _filter_dms(channels, messages, capture_dms=capture_dms)
    if edge_mode:
        _tag_edge_observations(messages)
    ingested = 0
    by_source: dict[str, int] = {}
    extras: dict[str, int] = {"messages_new": 0, "messages_matched": 0}
    # One transaction per state so readers never see a half-applied cycle (P2-1).
    for obs in messages:
        existed = repo.has_message(obs.channel_id, obs.ts)
        if repo.ingest_observation(
            obs,
            device_id=device_id,
            snapshot_id=snapshot_id,
            state_sha256=state_sha256,
            seen_at=seen_at,
            hlc=hlc.now(),
            commit=False,
            record_thread_observations=record_thread_observations,
        ):
            ingested += 1
            by_source[obs.source] = by_source.get(obs.source, 0) + 1
        else:
            # Version already known — sighting still recorded; count provenance bumps.
            by_source[obs.source] = by_source.get(obs.source, 0)
        if existed:
            extras["messages_matched"] = extras.get("messages_matched", 0) + 1
        else:
            extras["messages_new"] = extras.get("messages_new", 0) + 1
    repo._conn.commit()  # noqa: SLF001 — end per-state transaction
    return ingested, by_source, extras


def _ingest_profile(
    *,
    profile: SlackProfile,
    settings: Settings,
    device_id: str,
    repo: SqliteRepository,
    vault: VaultStore,
    hlc: HLC,
    seen_at: str,
    trigger: str,
    cycle_id: str | None = None,
) -> dict[str, Any]:
    source_id = _source_id(device_id, profile.path)
    mirror = settings.mirror_dir / source_id
    assert_data_dir_outside_sources(settings.data_dir, [profile.path])
    assert_data_dir_outside_sources(mirror, [profile.path])

    edge_mode = profile.is_edge_browser
    allowlist = ALLOWLIST_EDGE_IDB if edge_mode else ALLOWLIST_DESKTOP
    stats = SnapshotStats()
    snapshot_id = str(ulid.new())
    states_decoded = 0
    decode_errors = 0
    messages_ingested = 0
    skipped_known = 0
    generations_new = 0
    vault_writes = 0
    suspected_marked = 0
    yield_counts: dict[str, dict[str, int]] = {}
    yield_extras: dict[str, dict[str, Any]] = {}
    idb_backend_kind = "unknown"

    def _classify_hist_error(err: str) -> str:
        """Collapse decode error strings into stable classes (issue #12/#25 P2-4)."""
        e = (err or "").strip()
        if not e:
            return "unknown"
        low = e.lower()
        # Common Chromium / Slack IDB patterns → stable buckets.
        if e == "deleted_no_value" or "deleted_no_value" in low:
            return "deleted_no_value"
        if "deleted_blob_missing" in low or "blob missing" in low:
            return "deleted_blob_missing"
        if e == "empty" or low in {"empty", "empty value", "no value"}:
            return "empty"
        if "snappy" in low or "decompress" in low:
            return "snappy_decompress"
        if "v8" in low and ("deserial" in low or "version" in low):
            return "v8_deserialize"
        if "json" in low and ("decode" in low or "expect" in low or "parse" in low):
            return "json_decode"
        if "permission" in low or "sharing violation" in low or "winerror 32" in low:
            return "file_lock"
        if "truncated" in low or "incomplete" in low:
            return "truncated_value"
        if "not a dict" in low or "expected dict" in low:
            return "not_a_dict"
        # "ExcType: message" → ExcType
        if ":" in e:
            head = e.split(":", 1)[0].strip()
            if head and " " not in head:
                return head
        return e[:80]

    def _bump(source: str, **kw: int) -> None:
        bucket = yield_counts.setdefault(
            source,
            {
                "messages": 0,
                "files": 0,
                "canvases": 0,
                "reactions": 0,
                "saved_items": 0,
                "drafts": 0,
                "cache_entries": 0,
                "errors": 0,
            },
        )
        for k, v in kw.items():
            bucket[k] = bucket.get(k, 0) + v

    def _bump_error_class(source: str, err: str) -> None:
        extras = yield_extras.setdefault(source, {"error_classes": {}, "hard_errors": 0})
        classes = extras.setdefault("error_classes", {})
        key = _classify_hist_error(err)
        classes[key] = int(classes.get(key, 0)) + 1
        # Soft classes (tombstones / empty values) stay classified but do not
        # inflate the hard-error counter the same way as ValueError floods.
        if key not in {"deleted_no_value", "deleted_blob_missing", "empty"}:
            extras["hard_errors"] = int(extras.get("hard_errors", 0)) + 1

    # Snapshot + ingest under one try/finally so Edge raw IDB is always scrubbed,
    # even when setup or decode raises before the main body completes.
    try:
        stats = snapshot_profile(
            profile.path,
            mirror,
            include_http_cache=settings.capture_http_cache and not edge_mode,
            include_notifications=settings.capture_notifications and not edge_mode,
            http_cache_max_bytes=settings.http_cache_max_bytes,
            allowlist=allowlist,
        )
        repo.upsert_source(
            source_id,
            device_id,
            profile.kind,
            redact_path(profile.path),
            None,
        )
        repo.begin_snapshot(snapshot_id, source_id, trigger, cycle_id=cycle_id)

        teams = localstate.load_local_config_teams(mirror)
        root_ws = rootstate.load_root_workspaces(mirror)
        idb_backend_kind = detect_idb_backend(mirror)

        blob_root = mirror / "IndexedDB" / f"{idb_origin_dir_name()}.blob"
        if blob_root.is_dir():
            for bf in sorted(blob_root.rglob("*")):
                # Never follow symlinks (Edge allowlist: reject escapes out of Slack IDB).
                if bf.is_symlink() or not bf.is_file():
                    continue
                info, val = decode_blob_file(bf)
                if info.error or not isinstance(val, dict):
                    decode_errors += 1
                    _bump("redux.blob", errors=1)
                    continue
                states_decoded += 1
                clean = sanitize(val)
                assert isinstance(clean, dict)
                sha = _state_sha(clean)
                if repo.has_state_generation(sha):
                    repo.touch_state_generation(sha, seen_at)
                    skipped_known += 1
                    # Presence / multi-source sightings only — do not re-stamp
                    # thread observations or extend their last_seen (P1-2).
                    force_rederive = repo.get_meta("issue23_needs_observation_rederive") == "1"
                    n_new, by_src, extra = _record_sightings_from_state(
                        repo=repo,
                        clean=clean,
                        edge_mode=edge_mode,
                        capture_dms=settings.capture_dms,
                        device_id=device_id,
                        snapshot_id=snapshot_id,
                        state_sha256=sha,
                        seen_at=seen_at,
                        hlc=hlc,
                        record_thread_observations=force_rederive,
                    )
                    messages_ingested += n_new
                    for src_name, n in by_src.items():
                        if n:
                            _bump(src_name, messages=n)
                    primary_src = next(iter(by_src), "redux.messages")
                    ext = yield_extras.setdefault(primary_src, {})
                    ext["messages_new"] = int(ext.get("messages_new", 0)) + int(
                        extra.get("messages_new", 0)
                    )
                    ext["messages_matched"] = int(ext.get("messages_matched", 0)) + int(
                        extra.get("messages_matched", 0)
                    )
                    continue

                generations_new += 1
                vres = vault.write_state(clean, state_sha256=sha)
                vault_path = vres.relative_path if vres else None
                if vres and vres.created:
                    vault_writes += 1

                ws, channels, users, files, messages, reactions, saved = redux.extract_all(clean)
                if ws.workspace_key in teams:
                    t = teams[ws.workspace_key]
                    ws.name = ws.name or t.get("name")
                    ws.domain = ws.domain or t.get("domain")
                if ws.workspace_key in root_ws:
                    t = root_ws[ws.workspace_key]
                    ws.name = ws.name or t.get("name")
                    ws.domain = ws.domain or t.get("domain")

                channels, messages = _filter_dms(
                    channels, messages, capture_dms=settings.capture_dms
                )
                if edge_mode:
                    _tag_edge_observations(messages)

                blob_ref = bf.relative_to(blob_root).as_posix()
                repo.insert_state_generation(
                    sha,
                    ws.workspace_key,
                    ws.self_user_id,
                    blob_ref,
                    snapshot_id,
                    seen_at,
                    vault_path=vault_path,
                )
                repo.upsert_workspace(ws, hlc.now(), seen_at, device_id=device_id)
                for ch in channels:
                    repo.upsert_channel(ch, hlc.now(), seen_at, device_id=device_id)
                for u in users:
                    repo.upsert_user(u, hlc.now(), seen_at, device_id=device_id)
                for f in files:
                    repo.upsert_file(f, hlc.now(), seen_at)
                    _bump("redux.files", files=1)
                for rx in reactions:
                    repo.upsert_reaction(rx, hlc.now())
                    _bump("redux.reactions", reactions=1)
                for item in saved:
                    repo.upsert_saved_item(item, seen_at)
                    _bump("redux.saved", saved_items=1)
                for obs in messages:
                    existed_msg = repo.has_message(obs.channel_id, obs.ts)
                    if repo.ingest_observation(
                        obs,
                        device_id=device_id,
                        snapshot_id=snapshot_id,
                        state_sha256=sha,
                        seen_at=seen_at,
                        hlc=hlc.now(),
                        commit=False,
                    ):
                        messages_ingested += 1
                        _bump(obs.source, messages=1)
                    else:
                        _bump(obs.source, messages=0)
                    ext = yield_extras.setdefault(obs.source, {})
                    if existed_msg:
                        ext["messages_matched"] = int(ext.get("messages_matched", 0)) + 1
                    else:
                        ext["messages_new"] = int(ext.get("messages_new", 0)) + 1
                repo._conn.commit()  # noqa: SLF001 — per-state transaction (P2-1)

                suspected_marked += _apply_coverage_and_suspected(
                    repo,
                    clean,
                    state_sha256=sha,
                    seen_at=seen_at,
                    apply_suspected=not edge_mode,
                    protect_edge_sightings=not edge_mode,
                )

        # Historical / inline IDB records (LevelDB + side-cars)
        hist_source = (
            redux.edge_source_label("idb.leveldb.historical")
            if edge_mode
            else "idb.leveldb.historical"
        )
        idb_fp = _idb_dir_fingerprint(mirror / "IndexedDB")
        fp_key = f"idb_harvest_fp:{source_id}"
        fp_tag = (
            f"v3:dms={1 if settings.capture_dms else 0}:{idb_fp}"
            if idb_fp
            else None
        )
        if fp_tag is not None and repo.get_meta(fp_key) == fp_tag:
            _bump(hist_source, errors=0)
            yield_extras.setdefault(hist_source, {})["skipped_unchanged"] = True
        else:
            try:
                backend = open_idb_backend(mirror)
                hist_err = 0
                hist_hard_err = 0
                canvas_rows: list[Any] = []
                # Buffer Redux states / lone messages into one stream, sort by
                # IDB seq, then assign dense ranks so global order is preserved
                # across record types (issue #23 P2-2 / Copilot).
                hist_ingest_recs: list[tuple[int, str, Any, dict[str, Any]]] = []
                for rec in backend.iter_records(include_deleted=True):
                    if rec.error:
                        hist_err += 1
                        # Classify before soft/hard split so "empty value" etc.
                        # match normalized buckets (R14 #5).
                        err_class = _classify_hist_error(str(rec.error))
                        soft = err_class in {
                            "deleted_no_value",
                            "deleted_blob_missing",
                            "empty",
                        }
                        if not soft:
                            hist_hard_err += 1
                        _bump_error_class(hist_source, str(rec.error))
                    val_obj = rec.value
                    if isinstance(val_obj, str) and val_obj.lstrip().startswith("{"):
                        try:
                            parsed = json.loads(val_obj)
                            if isinstance(parsed, dict):
                                val_obj = sanitize(parsed)
                        except (json.JSONDecodeError, TypeError, ValueError):
                            pass
                    if rec.database.startswith("canvas") or (
                        isinstance(rec.key, str) and rec.key.startswith("syncer.")
                    ):
                        canvas_rows.append(rec)
                    if isinstance(val_obj, dict) and (
                        "messages" in val_obj or "bootData" in val_obj
                    ):
                        clean = sanitize(val_obj)
                        assert isinstance(clean, dict)
                        hist_ingest_recs.append(
                            (max(0, int(rec.seq or 0)), "state", rec, clean)
                        )
                    elif isinstance(val_obj, dict) and redux.is_message(val_obj):
                        hist_ingest_recs.append(
                            (max(0, int(rec.seq or 0)), "message", rec, val_obj)
                        )

                hist_ingest_recs.sort(key=lambda item: item[0])
                rank_plan = _hist_dense_rank_plan(
                    [(seq, kind) for seq, kind, _rec, _payload in hist_ingest_recs]
                )
                # Seq-less tip payload → epoch map (issue #29). Advance epoch only
                # when the tip payload for a slot key changes so cross-snapshot
                # A→B→A stays distinct when keyed; idle re-harvests reuse. Slot
                # keys prefer the IDB key (incl. numeric), else message
                # channel|ts, else payload fingerprint (keyless multi-row stores
                # must not share one ``__empty__`` epoch — R6/R7).
                seqless_epochs_dirty: dict[str, tuple[str, int]] = {}

                def _persist_seqless_epoch(sk: str, tip_fp: str, epoch: int) -> None:
                    """Write tip/epoch without committing (same txn as ingest)."""
                    repo.set_meta(
                        f"idb_seqless_tip:{source_id}:{sk}", tip_fp, commit=False
                    )
                    repo.set_meta(
                        f"idb_seqless_epoch:{source_id}:{sk}",
                        str(epoch),
                        commit=False,
                    )

                for (idb_seq, kind, rec, payload), (_seq, _kind, dense_rank) in zip(
                    hist_ingest_recs, rank_plan, strict=True
                ):
                    hist_seen = _ordered_seen_at(seen_at, dense_rank)
                    # Stable across re-harvests of the same LevelDB generation so
                    # observation runs merge without new µs watermarks (issue #29).
                    # Pass seq=None (not 0) when missing so payload_fp + epoch salt.
                    payload_fp = (
                        _state_sha(payload) if isinstance(payload, dict) else ""
                    )
                    rec_seq = int(rec.seq) if rec.seq is not None else None
                    seqless_epoch = 0
                    seqless_sk: str | None = None
                    dirty_had_key = False
                    dirty_prev: tuple[str, int] | None = None
                    try:
                        if rec_seq is None:
                            seqless_sk = _seqless_slot_key(
                                kind=kind,
                                database=str(rec.database or ""),
                                store=str(rec.store or ""),
                                key=_record_identity_key(rec),
                                payload=payload,
                                payload_fp=payload_fp,
                            )
                            tip_meta = f"idb_seqless_tip:{source_id}:{seqless_sk}"
                            epoch_meta = f"idb_seqless_epoch:{source_id}:{seqless_sk}"
                            dirty_had_key = seqless_sk in seqless_epochs_dirty
                            if dirty_had_key:
                                dirty_prev = seqless_epochs_dirty[seqless_sk]
                                tip_fp, seqless_epoch = dirty_prev
                            else:
                                tip_fp = repo.get_meta(tip_meta) or ""
                                seqless_epoch = int(repo.get_meta(epoch_meta) or "0")
                            if tip_fp and tip_fp != payload_fp:
                                seqless_epoch += 1
                            seqless_epochs_dirty[seqless_sk] = (
                                payload_fp,
                                seqless_epoch,
                            )
                        hist_gen_id = _idb_record_generation_id(
                            database=str(rec.database or ""),
                            store=str(rec.store or ""),
                            key=_record_identity_key(rec),
                            seq=rec_seq,
                            payload_fp=payload_fp,
                            source_id=source_id,
                            seqless_epoch=seqless_epoch,
                        )
                        if kind == "message":
                            cid = payload.get("channel")
                            if not cid:
                                continue
                            hist_obs = redux.observation_from_message(
                                payload,
                                channel_id=str(cid),
                                workspace_key="unknown",
                                source=hist_source,
                            )
                            if hist_obs is None:
                                continue
                            # Persist epoch in the same commit as this observation
                            # (standalone ingest commits by default) — R5/R6.
                            if rec_seq is None and seqless_sk is not None:
                                _persist_seqless_epoch(
                                    seqless_sk, payload_fp, seqless_epoch
                                )
                            existed_msg = repo.has_message(
                                hist_obs.channel_id, hist_obs.ts
                            )
                            is_new_ver = repo.ingest_observation(
                                hist_obs,
                                device_id=device_id,
                                snapshot_id=snapshot_id,
                                state_sha256="idb-historical",
                                seen_at=hist_seen,
                                hlc=hlc.now(),
                                generation_id=hist_gen_id,
                            )
                            _bump(hist_source, messages=1)
                            ext = yield_extras.setdefault(hist_source, {})
                            if existed_msg:
                                ext["messages_matched"] = (
                                    int(ext.get("messages_matched", 0)) + 1
                                )
                            else:
                                ext["messages_new"] = (
                                    int(ext.get("messages_new", 0)) + 1
                                )
                            if is_new_ver:
                                messages_ingested += 1
                                ext["versions_new"] = (
                                    int(ext.get("versions_new", 0)) + 1
                                )
                            continue

                        clean = payload
                        sha = _state_sha(clean)
                        known = repo.has_state_generation(sha)
                        if known:
                            # Defer commit so seq-less epoch + observations share
                            # one txn (issue #29 Copilot R6 #2).
                            repo.touch_state_generation(sha, seen_at, commit=False)
                            skipped_known += 1
                        ws, channels, users, files, messages, reactions, saved = (
                            redux.extract_all(clean)
                        )
                        if ws.workspace_key in teams:
                            t = teams[ws.workspace_key]
                            ws.name = ws.name or t.get("name")
                            ws.domain = ws.domain or t.get("domain")
                        if ws.workspace_key in root_ws:
                            t = root_ws[ws.workspace_key]
                            ws.name = ws.name or t.get("name")
                            ws.domain = ws.domain or t.get("domain")
                        channels, messages = _filter_dms(
                            channels, messages, capture_dms=settings.capture_dms
                        )
                        if not known:
                            repo.insert_state_generation(
                                sha,
                                ws.workspace_key,
                                ws.self_user_id,
                                None,
                                snapshot_id,
                                seen_at,
                                vault_path=None,
                                commit=False,
                            )
                            generations_new += 1
                        is_live_idb = rec.state == "live"
                        rev_rank = (
                            (1_000_000_000_000 if is_live_idb else 0) + idb_seq
                        )
                        hist_dir_hlc = f"0-{rev_rank}-{device_id}"
                        repo.upsert_workspace(
                            ws,
                            hist_dir_hlc,
                            seen_at,
                            device_id=device_id,
                            fill_nulls_only=not is_live_idb,
                            historical=True,
                            commit=False,
                        )
                        for ch in channels:
                            repo.upsert_channel(
                                ch,
                                hist_dir_hlc,
                                seen_at,
                                device_id=device_id,
                                fill_nulls_only=not is_live_idb,
                                historical=True,
                                commit=False,
                            )
                        for u in users:
                            repo.upsert_user(
                                u,
                                hist_dir_hlc,
                                seen_at,
                                device_id=device_id,
                                fill_nulls_only=not is_live_idb,
                                historical=True,
                                commit=False,
                            )
                        for f in files:
                            repo.upsert_file(f, hlc.now(), seen_at, commit=False)
                        for rx in reactions:
                            repo.upsert_reaction(rx, hlc.now(), commit=False)
                        for item in saved:
                            repo.upsert_saved_item(item, seen_at, commit=False)
                        # Stage seq-less tip/epoch into the same final commit as
                        # state/directory rows + observations (R5/R6).
                        if rec_seq is None and seqless_sk is not None:
                            _persist_seqless_epoch(
                                seqless_sk, payload_fp, seqless_epoch
                            )
                        hist_base = (
                            "idb.leveldb.historical"
                            if rec.state == "deleted"
                            else (rec.source or "idb.leveldb")
                        )
                        for obs in messages:
                            obs.source = hist_base
                            if edge_mode:
                                obs.source = redux.edge_source_label(obs.source)
                            obs.source_rank = redux.SOURCE_RANK.get(
                                obs.source, obs.source_rank
                            )
                            existed_msg = repo.has_message(obs.channel_id, obs.ts)
                            # Always record thread observations when we have a
                            # generation_id: known-SHA presence skip would drop
                            # distinct IDB generations / seq-less epoch advances
                            # (issue #29 Copilot R4 #1). Idle re-harvests merge via
                            # generation_id without extending historical last_seen.
                            is_new_ver = repo.ingest_observation(
                                obs,
                                device_id=device_id,
                                snapshot_id=snapshot_id,
                                state_sha256=sha,
                                seen_at=hist_seen,
                                hlc=hlc.now(),
                                commit=False,
                                record_thread_observations=True,
                                generation_id=hist_gen_id,
                            )
                            _bump(obs.source, messages=1)
                            ext = yield_extras.setdefault(obs.source, {})
                            if existed_msg:
                                ext["messages_matched"] = (
                                    int(ext.get("messages_matched", 0)) + 1
                                )
                            else:
                                ext["messages_new"] = (
                                    int(ext.get("messages_new", 0)) + 1
                                )
                            if is_new_ver:
                                messages_ingested += 1
                                ext["versions_new"] = (
                                    int(ext.get("versions_new", 0)) + 1
                                )
                        repo._conn.commit()  # noqa: SLF001 — epoch + state + obs
                    except Exception as rec_exc:  # noqa: BLE001 — isolate one record
                        with contextlib.suppress(Exception):
                            repo._conn.rollback()  # noqa: SLF001
                        if seqless_sk is not None:
                            if dirty_had_key and dirty_prev is not None:
                                seqless_epochs_dirty[seqless_sk] = dirty_prev
                            else:
                                seqless_epochs_dirty.pop(seqless_sk, None)
                        hist_err += 1
                        hist_hard_err += 1
                        _bump_error_class(
                            hist_source, f"{type(rec_exc).__name__}: {rec_exc}"
                        )
                        continue

                # Group canvas records by database
                by_db: dict[str, list[Any]] = {}
                for rec in canvas_rows:
                    by_db.setdefault(rec.database, []).append(rec)
                for db_name, rows in by_db.items():
                    for doc in canvas.extract_from_idb_records(rows, database=db_name):
                        repo.upsert_canvas(doc, seen_at)
                        _bump("canvas", canvases=1)

                # Seq-less tip/epoch staged per record into the ingest commit
                # (R5/R6); dirty map is only an in-harvest cache.

                # Keep messages and errors on the same canonical historical bucket
                # so yield reports don't split 0-message error buckets from message rows.
                # ``errors`` remains the total (incl. soft deleted/empty); hard_errors is separate.
                _bump(hist_source, errors=hist_err)
                if hist_hard_err:
                    yield_extras.setdefault(hist_source, {})["hard_errors"] = hist_hard_err
                # Only seal the harvest fingerprint when every record succeeded;
                # otherwise an unchanged next snapshot would skip and never
                # retry the rolled-back row (issue #29 Copilot R7/R8).
                if fp_tag is not None and hist_hard_err == 0:
                    repo.set_meta(fp_key, fp_tag)
            except Exception as exc:  # noqa: BLE001 — never fail the cycle on optional harvest
                with contextlib.suppress(Exception):
                    repo._conn.rollback()  # noqa: SLF001 — drop partial hist txn
                _bump(hist_source, errors=1)
                _bump_error_class(hist_source, f"{type(exc).__name__}: {exc}")

        # Session Storage scan (desktop only — Edge allowlist never copies it)
        if not edge_mode:
            for obs in session_scan.scan_session_messages(mirror):
                if repo.ingest_observation(
                    obs,
                    device_id=device_id,
                    snapshot_id=snapshot_id,
                    state_sha256="session",
                    seen_at=seen_at,
                    hlc=hlc.now(),
                ):
                    messages_ingested += 1
                    _bump("session.storage", messages=1)

        # Opt-in drafts (desktop Local Storage only)
        if settings.capture_drafts and not edge_mode:
            for draft in localstate.load_drafts(mirror):
                repo.upsert_draft(draft, seen_at)
                _bump("local.drafts", drafts=1)

        # Opt-in downloads (desktop root-state only)
        if settings.capture_downloads and not edge_mode:
            dl_rows = downloads.load_downloads(mirror)
            for f in downloads.index_local_downloads(dl_rows, extract_text=True):
                repo.upsert_file(f, hlc.now(), seen_at)
                _bump("root.downloads", files=1)

        # Opt-in HTTP cache (desktop only)
        if settings.capture_http_cache and not edge_mode:
            entries = httpcache.extract_cache_entries(
                mirror, max_bytes_total=settings.http_cache_max_bytes
            )
            for ent in entries:
                _bump("http.cache", cache_entries=1)
                if settings.capture_ocr and ent.ocr_text is None:
                    pass  # OCR stub; no-op without platform OCR deps

        # Opt-in Windows notifications (side-car under mirror only in automated runs)
        if settings.capture_notifications and not edge_mode:
            for obs in notifications_win.extract_notifications(mirror):
                if repo.ingest_observation(
                    obs,
                    device_id=device_id,
                    snapshot_id=snapshot_id,
                    state_sha256="notif",
                    seen_at=seen_at,
                    hlc=hlc.now(),
                ):
                    messages_ingested += 1
                    _bump("notif.win", messages=1)

        known_keys = {w["key"] for w in repo.list_workspaces()}
        for key, meta in root_ws.items():
            team_id = meta.get("teamId") or meta.get("id")
            if key in known_keys or team_id in known_keys:
                continue
            repo.upsert_workspace(
                Workspace(
                    workspace_key=key,
                    team_id=team_id,
                    enterprise_id=key if key.startswith("E") else None,
                    name=meta.get("name"),
                    domain=meta.get("domain"),
                    self_user_id=None,
                    self_is_guest=False,
                    raw=meta,
                ),
                hlc.now(),
                seen_at,
                device_id=device_id,
            )
            known_keys.add(key)

        for src_name, counts in yield_counts.items():
            repo.record_source_yield(
                snapshot_id,
                src_name,
                messages=int(counts.get("messages", 0)),
                files=int(counts.get("files", 0)),
                canvases=int(counts.get("canvases", 0)),
                reactions=int(counts.get("reactions", 0)),
                saved_items=int(counts.get("saved_items", 0)),
                drafts=int(counts.get("drafts", 0)),
                cache_entries=int(counts.get("cache_entries", 0)),
                errors=int(counts.get("errors", 0)),
                extras=yield_extras.get(src_name),
            )

        repo.finish_snapshot(
            snapshot_id,
            files_copied=stats.copied,
            bytes_copied=stats.bytes,
            states_decoded=states_decoded,
            decode_errors=decode_errors,
            stats_json=json.dumps(
                {
                    "skipped_lock": stats.skipped_lock,
                    "skipped_unchanged": stats.skipped_unchanged,
                    "skipped_known_generations": skipped_known,
                    "generations_new": generations_new,
                    "vault_writes": vault_writes,
                    "suspected_marked": suspected_marked,
                    "errors": stats.errors[:20],
                    "messages_ingested": messages_ingested,
                    "primary": profile.primary,
                    "trigger": trigger,
                    "cycle_id": cycle_id,
                    "idb_backend": idb_backend_kind,
                    "source_yield": yield_counts,
                    "allowlist": allowlist,
                    "kind": profile.kind,
                }
            ),
        )
    finally:
        # Nest so Edge raw-IDB scrub still runs if credential-scratch cleanup raises.
        try:
            _scrub_credential_scratch(mirror)
        finally:
            if edge_mode:
                # Raw Edge IndexedDB blobs can hold tokens inside Redux; drop after sanitize/vault.
                _scrub_edge_raw_idb(mirror)

    return {
        "source": redact_path(profile.path),
        "kind": profile.kind,
        "source_id": source_id,
        "snapshot_id": snapshot_id,
        "files_copied": stats.copied,
        "bytes_copied": stats.bytes,
        "states_decoded": states_decoded,
        "decode_errors": decode_errors,
        "messages_ingested": messages_ingested,
        "skipped_known_generations": skipped_known,
        "generations_new": generations_new,
        "vault_writes": vault_writes,
        "suspected_marked": suspected_marked,
        "source_yield": yield_counts,
        "primary": profile.primary,
    }


def run_snapshot_cycle(settings: Settings, *, trigger: str = "manual") -> dict[str, Any]:
    """One copy+decode+ingest cycle (used by snapshot --once and the daemon)."""
    profiles = discover_profiles(overrides=settings.source_overrides or None)
    valid = [p for p in profiles if p.valid]
    if not valid and settings.source_overrides:
        # Force-valid only for non-Edge overrides. Edge paths without Slack IDB must not
        # fall back to the desktop allowlist (would copy Local Storage / other origins).
        forced: list[SlackProfile] = []
        for raw in settings.source_overrides:
            path = Path(raw)
            if not path.exists():
                continue
            kind = infer_override_kind(path)
            if kind == "win-edge":
                continue
            forced.append(SlackProfile(path=path, kind=kind, valid=True, primary=True))
        valid = forced
    if not valid:
        return {"error": "no_valid_profiles", "profiles": [], "trigger": trigger}

    assert_data_dir_outside_sources(settings.data_dir, [p.path for p in valid])
    secure_data_dir(settings.data_dir)
    from slack_cache_mcp.sync.bundle import ensure_local_device, restore_hlc

    repo = SqliteRepository(settings.archive_db)
    identity = ensure_local_device(repo, settings.data_dir)
    device_id = identity.device_id
    vault = VaultStore(
        settings.vault_dir,
        data_dir=settings.data_dir,
        keep=settings.vault_keep,
        keep_days=settings.vault_keep_days,
    )
    hlc = restore_hlc(repo, device_id)
    seen_at = _utc_now()
    cycle_id = str(ulid.new())

    per_source: list[dict[str, Any]] = []
    for profile in valid:
        per_source.append(
            _ingest_profile(
                profile=profile,
                settings=settings,
                device_id=device_id,
                repo=repo,
                vault=vault,
                hlc=hlc,
                seen_at=seen_at,
                trigger=trigger,
                cycle_id=cycle_id,
            )
        )

    # Persist HLC so later cycles dominate any previously imported remote clocks.
    repo.set_hlc_watermark(hlc.now())
    # Clear one-shot post-v10 observation rederive after a full cycle had a chance
    # to re-emit thread observations from known generations / historical records.
    if repo.get_meta("issue23_needs_observation_rederive") == "1":
        repo.set_meta("issue23_needs_observation_rederive", "0")
    leaks = repo.scan_for_token_leak()
    vault_leaks = vault.scan_for_token_leak() if settings.vault_keep else []
    primary = next((p for p in valid if p.primary), valid[0])
    totals = {
        "files_copied": sum(s["files_copied"] for s in per_source),
        "bytes_copied": sum(s["bytes_copied"] for s in per_source),
        "states_decoded": sum(s["states_decoded"] for s in per_source),
        "decode_errors": sum(s["decode_errors"] for s in per_source),
        "messages_ingested": sum(s["messages_ingested"] for s in per_source),
        "skipped_known_generations": sum(s["skipped_known_generations"] for s in per_source),
        "generations_new": sum(s["generations_new"] for s in per_source),
        "vault_writes": sum(s["vault_writes"] for s in per_source),
        "suspected_marked": sum(s["suspected_marked"] for s in per_source),
    }
    return {
        "trigger": trigger,
        "cycle_id": cycle_id,
        "source": redact_path(primary.path),
        "sources": per_source,
        "source_id": per_source[0]["source_id"] if per_source else None,
        "snapshot_id": per_source[0]["snapshot_id"] if per_source else None,
        **totals,
        "token_leaks": leaks,
        "vault_token_leaks": vault_leaks,
        "workspaces": repo.list_workspaces(),
    }


def run_snapshot_once(settings: Settings) -> dict[str, Any]:
    return run_snapshot_cycle(settings, trigger="manual")
