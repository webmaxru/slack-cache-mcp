"""Apply sanitized change_log rows from peer bundles (idempotent G-Set union)."""

from __future__ import annotations

import contextlib
import json
from dataclasses import replace
from typing import Any

from slack_cache_mcp.desktop.sanitize import sanitize
from slack_cache_mcp.domain.models import Channel, MessageObservation, User, Workspace
from slack_cache_mcp.ingest.hashing import content_sha256 as canonical_content_sha256
from slack_cache_mcp.ingest.hlc import HLC
from slack_cache_mcp.store.sqlite.repo import (
    _ASSOC_REPAIR_HLC_KEY,
    _REPAIR_HLC_KEY,
    SqliteRepository,
    _dump_field_hlcs,
    _hlc_dominates,
    _load_field_hlcs,
    _loads_dict,
    _pad_bare_iso_z,
)
from slack_cache_mcp.sync.outbox import payload_sha256

HashRemap = dict[tuple[str, str, str], str]


def _as_dict(payload: Any) -> dict[str, Any]:
    obj = json.loads(payload) if isinstance(payload, str) else payload
    if not isinstance(obj, dict):
        raise TypeError("payload must be a dict")
    clean = sanitize(obj)
    if not isinstance(clean, dict):
        raise TypeError("sanitized payload must be a dict")
    return clean


def _canonicalize_version_payload(
    payload: dict[str, Any],
    *,
    remap: HashRemap | None = None,
) -> tuple[dict[str, Any], str, str]:
    """Rehash message_version payload from raw; record old→new in ``remap``."""
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    if not isinstance(raw, dict):
        raw = {}
    old_sha = str(payload.get("content_sha256") or "")
    new_sha = canonical_content_sha256(raw)
    out = dict(payload)
    out["content_sha256"] = new_sha
    if old_sha and new_sha and old_sha != new_sha:
        channel_id = str(payload.get("channel_id") or "")
        ts = str(payload.get("ts") or "")
        if channel_id and ts and remap is not None:
            remap[(channel_id, ts, old_sha)] = new_sha
    return out, old_sha, new_sha


def _persist_hash_alias(
    repo: SqliteRepository,
    payload: dict[str, Any],
    old_sha: str,
    new_sha: str,
) -> None:
    channel_id = str(payload.get("channel_id") or "")
    ts = str(payload.get("ts") or "")
    if channel_id and ts and old_sha and new_sha and old_sha != new_sha:
        repo.record_content_sha_alias(channel_id, ts, old_sha, new_sha)


def _translate_sighting_payload(
    repo: SqliteRepository,
    payload: dict[str, Any],
    *,
    remap: HashRemap | None = None,
) -> dict[str, Any]:
    """Translate a sighting's content_sha256 through remap / local versions."""
    channel_id = str(payload.get("channel_id") or "")
    ts = str(payload.get("ts") or "")
    old_sha = str(payload.get("content_sha256") or "")
    if not channel_id or not ts or not old_sha:
        return payload
    new_sha = repo.resolve_content_sha256(channel_id, ts, old_sha, remap=remap)
    if new_sha == old_sha:
        return payload
    out = dict(payload)
    out["content_sha256"] = new_sha
    return out


def _ensure_peer_source(repo: SqliteRepository, device_id: str) -> None:
    """Register a peer device in ``sources`` when missing (issue #25 P1-2)."""
    if not device_id:
        return
    existing = repo._conn.execute(  # noqa: SLF001
        "SELECT 1 FROM sources WHERE device_id=? LIMIT 1",
        (device_id,),
    ).fetchone()
    if existing is not None:
        return
    # Avoid full upsert_source commit mid-apply; write directly.
    # Use the same ISO-8601 ``…T…Z`` stamps as the rest of the store (R16).
    from slack_cache_mcp.store.sqlite.repo import _utc_now

    now = _utc_now()
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT OR IGNORE INTO devices(device_id, label, created_at)
        VALUES (?, 'peer', ?)
        """,
        (device_id, now),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT OR IGNORE INTO sources(
          source_id, device_id, kind, path_hint, slack_version, first_seen, last_seen
        ) VALUES (?, ?, 'peer', 'peer-sync', NULL, ?, ?)
        """,
        (f"peer-{device_id}", device_id, now, now),
    )


def _local_version_matches(repo: SqliteRepository, payload: dict[str, Any]) -> bool:
    """True when local already stores this version's canonical content + reply meta."""
    from slack_cache_mcp.store.sqlite.repo import _is_epoch_seen_at

    channel_id = str(payload.get("channel_id") or "")
    ts = str(payload.get("ts") or "")
    sha = str(payload.get("content_sha256") or "")
    if not channel_id or not ts or not sha:
        return False
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply, is_partial, is_deletion, source_rank,
               raw_json, first_seen, last_seen
        FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        (channel_id, ts, sha),
    ).fetchone()
    if row is None:
        return False
    incoming_rc = payload.get("reply_count")
    incoming_lr = payload.get("latest_reply")
    local_rc = row["reply_count"]
    local_lr = row["latest_reply"]
    # When either reply-pair member is supplied, compare both. A null tip on an
    # incoming (6, None) must not match a stored (6, tip) (issue #25 Copilot R5).
    if incoming_rc is not None or incoming_lr is not None:
        local_rc_i = None if local_rc is None else int(local_rc)
        incoming_rc_i = None if incoming_rc is None else int(incoming_rc)
        if incoming_rc_i != local_rc_i:
            return False
        local_lr_s = str(local_lr) if local_lr else None
        incoming_lr_s = str(incoming_lr) if incoming_lr else None
        if incoming_lr_s != local_lr_s:
            return False
    # Deletion upgrades must still merge (same content hash is common).
    if bool(payload.get("is_deletion")) and not bool(row["is_deletion"]):
        return False
    # Partial→complete and higher source_rank must still merge.
    if "is_partial" in payload and bool(row["is_partial"]) and not bool(
        payload.get("is_partial")
    ):
        return False
    if payload.get("source_rank") is not None and int(
        payload.get("source_rank") or 0
    ) > int(row["source_rank"] or 0):
        return False
    incoming_users = payload.get("reply_users")
    # Compare users when a non-empty list arrives, or when a reply pair is
    # supplied with an explicit empty list (clear stale users — R13 #7).
    if isinstance(incoming_users, list) and (
        incoming_users or incoming_rc is not None or incoming_lr is not None
    ):
        local_raw = _loads_dict(row["raw_json"]) or {}
        local_users = (
            list(local_raw["reply_users"])
            if isinstance(local_raw.get("reply_users"), list)
            else []
        )
        if list(incoming_users) != local_users:
            return False
    # Epoch-sentinel local bounds are not covered — force normal apply so
    # first_seen/last_seen merge and reproject (issue #25 Copilot R4).
    # Pad bare ISO timestamps so …00Z and …00.000001Z compare correctly (R6).
    incoming_fs = _pad_bare_iso_z(str(payload.get("first_seen") or ""))
    incoming_ls = _pad_bare_iso_z(str(payload.get("last_seen") or ""))
    local_fs = _pad_bare_iso_z(str(row["first_seen"] or ""))
    # Compare against the trusted selection watermark, not a harvest-inflated
    # MV.last_seen that would suppress a live correction (R17 #4).
    local_ls = _pad_bare_iso_z(
        str(
            repo.live_selection_last_seen(channel_id, ts, sha)
            or row["last_seen"]
            or ""
        )
    )
    if _is_epoch_seen_at(local_fs) or _is_epoch_seen_at(local_ls):
        if (incoming_fs and not _is_epoch_seen_at(incoming_fs)) or (
            incoming_ls and not _is_epoch_seen_at(incoming_ls)
        ):
            return False
    # Newer non-epoch bounds can flip choose_current; force merge+reproject (R5).
    if (
        incoming_ls
        and not _is_epoch_seen_at(incoming_ls)
        and local_ls
        and not _is_epoch_seen_at(local_ls)
        and incoming_ls > local_ls
    ):
        return False
    if (
        incoming_fs
        and not _is_epoch_seen_at(incoming_fs)
        and local_fs
        and not _is_epoch_seen_at(local_fs)
        and incoming_fs < local_fs
    ):
        return False
    # Subscription flags live on threads, not message_versions — force apply
    # when incoming wants subscribed but the local thread does not (R6).
    # Ingestion ORs `_subscribed` and `subscribed`; match that here (R9).
    raw = payload.get("raw")
    if isinstance(raw, dict):
        has_sub_flag = "_subscribed" in raw or "subscribed" in raw
        want_sub = bool(raw.get("_subscribed") or raw.get("subscribed"))
        if has_sub_flag and want_sub:
            thread_ts = str(
                payload.get("thread_ts") or payload.get("ts") or ts or ""
            )
            if channel_id and thread_ts:
                thr = repo._conn.execute(  # noqa: SLF001
                    """
                    SELECT subscribed FROM threads
                    WHERE channel_id=? AND thread_ts=?
                    """,
                    (channel_id, thread_ts),
                ).fetchone()
                if thr is None or not int(thr["subscribed"] or 0):
                    return False
    return True


def _needs_dated_thread_observation(
    repo: SqliteRepository, payload: dict[str, Any]
) -> bool:
    """True when reply meta is dated but local lacks that observation coverage."""
    from slack_cache_mcp.store.sqlite.repo import _is_epoch_seen_at

    if payload.get("selection_watermark_only"):
        # Corrective watermark-only facts never record observations (R15 #5).
        return False
    rc = payload.get("reply_count")
    lr = payload.get("latest_reply")
    users = payload.get("reply_users")
    has_users = isinstance(users, list) and bool(users)
    # Explicit empty reply_observed_at must not fall back to selection wm and
    # force a full apply that cannot record (R18 #6).
    if "reply_observed_at" in payload:
        seen = _pad_bare_iso_z(str(payload.get("reply_observed_at") or ""))
    else:
        seen = _pad_bare_iso_z(
            str(payload.get("last_seen") or payload.get("first_seen") or "")
        )
    if not seen or _is_epoch_seen_at(seen):
        return False
    # Pair-less users-only facts still need apply so threads.reply_users_json
    # catches up (R18 #6).
    if rc is None and not lr and not has_users:
        return False
    channel_id = str(payload.get("channel_id") or "")
    thread_ts = str(payload.get("thread_ts") or payload.get("ts") or "")
    if not channel_id or not thread_ts:
        return False
    source = str(payload.get("source") or "")
    if rc is None and not lr and has_users:
        # Users-only: force apply when projected thread users differ.
        thr = repo._conn.execute(  # noqa: SLF001
            """
            SELECT reply_users_json FROM threads
            WHERE channel_id=? AND thread_ts=?
            """,
            (channel_id, thread_ts),
        ).fetchone()
        local_users: list[str] = []
        if thr is not None and thr["reply_users_json"]:
            from slack_cache_mcp.store.sqlite.repo import _parse_reply_users_json as _pru

            local_users = list(_pru(thr["reply_users_json"]))
        incoming_users = [str(u) for u in users] if isinstance(users, list) else []
        return incoming_users != local_users
    # Require same source, count/tip, *and* normalized reply_users so an
    # A→B→A users flip is not treated as already covered (R21 #6).
    from slack_cache_mcp.store.sqlite.repo import _parse_reply_users_json

    incoming_users = (
        sorted(str(u) for u in users) if isinstance(users, list) else []
    )
    rows = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_users_json FROM thread_observations
        WHERE channel_id=? AND thread_ts=?
          AND source NOT IN ('captured_floor','recovered_backup')
          AND source NOT LIKE 'derived.%'
          AND IFNULL(reply_count, -1)=IFNULL(?, -1)
          AND IFNULL(latest_reply, '')=IFNULL(?, '')
          AND (? = '' OR source = ?)
          AND first_seen <= ? AND last_seen >= ?
        """,
        (channel_id, thread_ts, rc, lr, source, source, seen, seen),
    ).fetchall()
    for cov in rows:
        local_users = sorted(_parse_reply_users_json(cov["reply_users_json"]))
        if local_users == incoming_users:
            return False
    return True


def _record_outbox_marker(
    repo: SqliteRepository,
    *,
    hlc: str,
    device_id: str,
    entity: str,
    entity_key: str,
    op: str,
    payload: dict[str, Any],
    payload_sha256: str,
    original_payload: dict[str, Any] | None = None,
    old_sha: str = "",
    new_sha: str = "",
    persist_alias: bool = False,
) -> bool:
    """Begin → peer source → optional hash alias → insert change_log → commit.

    Returns True when a new outbox row was inserted. Rolls back on duplicate.
    """
    try:
        if not repo._conn.in_transaction:  # noqa: SLF001
            repo._conn.execute("BEGIN")  # noqa: SLF001
        _ensure_peer_source(repo, device_id)
        if persist_alias and original_payload is not None:
            _persist_hash_alias(repo, original_payload, old_sha, new_sha)
        inserted = repo.insert_change_log_row(
            hlc=hlc,
            device_id=device_id,
            entity=entity,
            entity_key=entity_key,
            op=op,
            payload=payload,
            payload_sha256=payload_sha256,
            commit=False,
        )
        if inserted:
            repo._conn.commit()  # noqa: SLF001
        else:
            repo._conn.rollback()  # noqa: SLF001
        return inserted
    except Exception:
        with contextlib.suppress(Exception):
            repo._conn.rollback()  # noqa: SLF001
        raise


def apply_change_row(
    repo: SqliteRepository,
    row: dict[str, Any],
    *,
    hlc_clock: HLC | None = None,
    record_outbox: bool = True,
    hash_remap: HashRemap | None = None,
) -> tuple[bool, set[tuple[str, str]]]:
    """Apply one change_log row atomically.

    Returns ``(applied, reproject_keys)``. Idempotent on
    ``(device_id, entity, entity_key, payload_sha256)``.

    Message version hashes are recomputed from ``raw`` so pre-v7 bundles cannot
    recreate duplicate versions after the local rehash migration. Sightings are
    translated through ``hash_remap`` / local versions.
    """
    device_id = str(row["device_id"])
    entity = str(row["entity"])
    entity_key = str(row["entity_key"])
    op = str(row.get("op") or "upsert")
    hlc = str(row["hlc"])
    # Keep the peer's original payload for outbox idempotency; apply a
    # hash-canonicalized copy so pre-v7 bundles merge with post-migration state.
    # Canonicalize before the idempotency check so skipped version rows still
    # contribute old→new mappings for later sightings in the same batch.
    original_payload = _as_dict(row.get("payload_json") or row.get("payload") or {})
    payload = original_payload
    old_sha = ""
    new_sha = ""
    if entity == "message_version":
        payload, old_sha, new_sha = _canonicalize_version_payload(
            original_payload, remap=hash_remap
        )
    elif entity == "sighting":
        payload = _translate_sighting_payload(repo, original_payload, remap=hash_remap)
    # Prefer the peer-provided sha so A→B→A transition salts survive import
    # (issue #25 Copilot R3). Fall back to canonical identity for local emits.
    provided_sha = row.get("payload_sha256")
    payload_sha = (
        str(provided_sha) if provided_sha else payload_sha256(original_payload)
    )
    reproject: set[tuple[str, str]] = set()

    if hlc_clock is not None:
        hlc_clock.observe(hlc)

    if repo.has_change_log(
        device_id=device_id,
        entity=entity,
        entity_key=entity_key,
        payload_sha256=payload_sha,
    ):
        # Still persist aliases for skipped version rows so later sightings resolve.
        if entity == "message_version":
            _persist_hash_alias(repo, original_payload, old_sha, new_sha)
            with contextlib.suppress(Exception):
                repo._conn.commit()  # noqa: SLF001
        return False, reproject

    # Skip apply when local already holds identical canonical content — unless a
    # dated thread observation is still missing from an earlier undated import.
    if (
        entity == "message_version"
        and _local_version_matches(repo, payload)
        and not _needs_dated_thread_observation(repo, payload)
    ):
        if record_outbox:
            _record_outbox_marker(
                repo,
                hlc=hlc,
                device_id=device_id,
                entity=entity,
                entity_key=entity_key,
                op=op,
                payload=original_payload,
                payload_sha256=payload_sha,
                original_payload=original_payload,
                old_sha=old_sha,
                new_sha=new_sha,
                persist_alias=True,
            )
        else:
            _ensure_peer_source(repo, device_id)
            _persist_hash_alias(repo, original_payload, old_sha, new_sha)
            with contextlib.suppress(Exception):
                repo._conn.commit()  # noqa: SLF001
        return False, reproject

    # Marker + fact updates in one transaction; rollback on any failure so a
    # failed FK/apply cannot permanently skip the row.
    try:
        if not repo._conn.in_transaction:  # noqa: SLF001
            repo._conn.execute("BEGIN")  # noqa: SLF001
        _ensure_peer_source(repo, device_id)
        if entity == "message_version":
            _persist_hash_alias(repo, original_payload, old_sha, new_sha)
        if record_outbox:
            inserted = repo.insert_change_log_row(
                hlc=hlc,
                device_id=device_id,
                entity=entity,
                entity_key=entity_key,
                op=op,
                payload=original_payload,
                payload_sha256=payload_sha,
                commit=False,
            )
            if not inserted:
                repo._conn.rollback()  # noqa: SLF001
                return False, reproject

        if entity == "message_version":
            _apply_message_version(repo, payload, device_id=device_id, hlc=hlc)
            ch = str(payload.get("channel_id") or "")
            ts = str(payload.get("ts") or "")
            if ch and ts:
                reproject.add((ch, ts))
        elif entity == "workspace":
            _apply_workspace(repo, payload, hlc=hlc)
        elif entity == "channel":
            _apply_channel(repo, payload, hlc=hlc)
            ch = str(payload.get("channel_id") or "")
            if ch:
                for ts in repo.list_known_message_ts(ch):
                    reproject.add((ch, ts))
        elif entity == "user":
            _apply_user(repo, payload, hlc=hlc)
        elif entity == "sighting":
            _apply_sighting(repo, payload, authenticated_device_id=device_id, hlc=hlc)
            ch = str(payload.get("channel_id") or "")
            ts = str(payload.get("ts") or "")
            if ch and ts:
                reproject.add((ch, ts))
        # Project + search-docs inside the same transaction so retries cannot
        # skip committed markers while leaving search/docs missing.
        for ch, ts in sorted(reproject):
            meta = repo.reproject_message(ch, ts, commit=False) or {}
            repo.refresh_message_search_docs(
                ch,
                ts,
                previous_thread_ts=meta.get("previous_thread_ts"),
                is_new_msg=bool(meta.get("is_new_msg")),
                commit=False,
            )
        repo._conn.commit()  # noqa: SLF001
    except Exception:
        with contextlib.suppress(Exception):
            repo._conn.rollback()  # noqa: SLF001
        raise
    return True, reproject


_ENTITY_ORDER = {
    "workspace": 0,
    "channel": 1,
    "user": 2,
    "message_version": 3,
    "sighting": 4,
}


def apply_change_rows(
    repo: SqliteRepository,
    rows: list[dict[str, Any]],
    *,
    hlc_clock: HLC | None = None,
) -> dict[str, Any]:
    applied = 0
    skipped = 0
    failed = 0
    touched: set[tuple[str, str]] = set()
    errors: list[str] = []
    hash_remap: HashRemap = {}
    # Workspaces before channels (FK); messages before sightings.
    ordered = sorted(
        enumerate(rows),
        key=lambda item: (_ENTITY_ORDER.get(str(item[1].get("entity") or ""), 99), item[0]),
    )
    for _idx, row in ordered:
        try:
            ok, keys = apply_change_row(
                repo,
                row,
                hlc_clock=hlc_clock,
                record_outbox=True,
                hash_remap=hash_remap,
            )
            if ok:
                applied += 1
                touched.update(keys)
            else:
                skipped += 1
        except Exception as exc:  # noqa: BLE001 — isolate row failures across the batch
            failed += 1
            errors.append(f"{row.get('entity')}:{row.get('entity_key')}: {exc}")
    return {
        "applied": applied,
        "skipped": skipped,
        "failed": failed,
        "reprojected": len(touched),
        "errors": errors,
    }


def _apply_message_version(
    repo: SqliteRepository,
    payload: dict[str, Any],
    *,
    device_id: str,
    hlc: str,
) -> None:
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    clean_raw = sanitize(raw) if isinstance(raw, dict) else {}
    if not isinstance(clean_raw, dict):
        clean_raw = {}
    obs = MessageObservation(
        channel_id=str(payload["channel_id"]),
        ts=str(payload["ts"]),
        workspace_key=str(payload.get("workspace_key") or "unknown"),
        user_id=payload.get("user_id"),
        thread_ts=payload.get("thread_ts"),
        subtype=payload.get("subtype"),
        text=str(payload.get("text") or ""),
        search_text=str(payload.get("search_text") or payload.get("text") or ""),
        content_sha256=str(payload["content_sha256"]),
        edited_ts=payload.get("edited_ts"),
        is_deletion=bool(payload.get("is_deletion")),
        is_partial=bool(payload.get("is_partial")),
        source=str(payload.get("source") or "sync"),
        source_rank=int(payload.get("source_rank") or 0),
        raw=clean_raw,
        reply_count=payload.get("reply_count"),
        latest_reply=payload.get("latest_reply"),
        reply_users=list(payload.get("reply_users") or []),
    )
    first_seen = _pad_bare_iso_z(str(payload.get("first_seen") or ""))
    last_seen = _pad_bare_iso_z(str(payload.get("last_seen") or first_seen or ""))
    # Reply-observation time is separate from the selection watermark so
    # historical reply-pair updates do not collide on receivers (R14 #4).
    # Keep them separate through ingest: version bounds use selection, thread
    # history uses reply_observed_at (R15 #3).
    has_reply_obs_key = "reply_observed_at" in payload
    reply_observed_at = _pad_bare_iso_z(
        str(payload.get("reply_observed_at") or "")
    )
    # Prefer real bounds when present; avoid inventing 1970 when both missing —
    # sightings later repair version timestamps via merge_version_sighting_times.
    # ingest_observation skips thread_observations when seen_at is the epoch sentinel.
    selection_seen = _pad_bare_iso_z(
        last_seen or first_seen or "1970-01-01T00:00:00Z"
    )
    selection_only = bool(payload.get("selection_watermark_only"))
    # Body-only exports may carry a stored pair with reply_observed_at="" to
    # suppress inventing fresh reply-pair evidence (R15 #4). Legacy payloads
    # omit the key and still record at selection time.
    suppress_reply_history = False
    if selection_only:
        record_thread = False
        thread_seen: str | None = None
        suppress_reply_history = True
    elif has_reply_obs_key and not reply_observed_at:
        # Empty reply_observed_at: do not record raw reply-pair history, but
        # still allow captured-reply + subscription bookkeeping (R19 #6).
        record_thread = True
        thread_seen = selection_seen
        suppress_reply_history = True
    elif has_reply_obs_key:
        record_thread = True
        thread_seen = reply_observed_at
    else:
        record_thread = True
        thread_seen = selection_seen
    # Without a dated reply observation, do not overwrite newer local reply
    # evidence with a stale pair (R18 #5).
    if suppress_reply_history:
        obs = replace(
            obs,
            reply_count=None,
            latest_reply=None,
            reply_users=[],
        )
    repo.ingest_observation(
        obs,
        device_id=device_id,
        snapshot_id=str(payload.get("snapshot_id") or "sync"),
        state_sha256=str(payload.get("state_sha256") or "sync"),
        seen_at=selection_seen,
        hlc=hlc,
        write_change_log=False,
        write_sighting=False,
        commit=False,
        reproject=False,
        record_thread_observations=record_thread,
        thread_seen_at=thread_seen,
    )
    target_sha = repo.resolve_content_sha256(obs.channel_id, obs.ts, obs.content_sha256)
    hist_payload = "historical" in str(payload.get("source") or "")
    if first_seen or last_seen:
        repo.merge_version_sighting_times(
            channel_id=obs.channel_id,
            ts=obs.ts,
            content_sha256=target_sha,
            first_seen=first_seen or selection_seen,
            last_seen=last_seen or selection_seen,
            commit=False,
            historical=hist_payload,
        )
    # Non-historical peer/version watermarks need live sighting provenance so
    # live_selection_last_seen trusts them when historical rows also exist (R21 #1).
    peer_source = str(payload.get("source") or "sync.peer")
    if (
        not hist_payload
        and "historical" not in peer_source
        and (first_seen or last_seen)
    ):
        repo.upsert_sighting_only(
            channel_id=obs.channel_id,
            ts=obs.ts,
            content_sha256=target_sha,
            device_id=device_id,
            source=peer_source,
            seen_at=last_seen or selection_seen,
            first_seen=first_seen or last_seen or selection_seen,
            snapshot_id=str(payload.get("snapshot_id") or "sync"),
            state_sha256=str(payload.get("state_sha256") or "sync"),
            commit=False,
            bump_count=False,
        )
    # Sightings may have arrived earlier; pull their bounds onto this version
    # (projection / first_seen / last_seen only — never reply_count history).
    repo.reconcile_version_times_from_sightings(
        channel_id=obs.channel_id,
        ts=obs.ts,
        content_sha256=target_sha,
        commit=False,
    )
    # Peer rival arrival must re-export local sibling watermarks that were
    # suppressed while solo (R11 #3). write_change_log=False skipped ingest's
    # corrective path; emit under each local device that already owns a tip.
    rival = repo._conn.execute(  # noqa: SLF001
        """
        SELECT 1 FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256!=?
        LIMIT 1
        """,
        (obs.channel_id, obs.ts, target_sha),
    ).fetchone()
    if rival is not None:
        # Only verified local capture devices — never mint correctives under
        # another peer's identity (R12 #8).
        from slack_cache_mcp.store.sqlite.repo import _LOCAL_CAPTURE_KIND_SQL

        # Half-open entity_key range seeks the (device_id, entity, entity_key)
        # index instead of a LIKE scan (R14 #8). Hex SHAs sort below 'g'.
        key_prefix = f"{obs.channel_id}|{obs.ts}|"
        local_devices = repo._conn.execute(  # noqa: SLF001
            f"""
            SELECT DISTINCT cl.device_id AS device_id
            FROM change_log cl
            JOIN sources s ON s.device_id=cl.device_id
            WHERE cl.entity='message_version'
              AND cl.entity_key >= ?
              AND cl.entity_key < ?
              AND cl.device_id != ?
              AND s.kind IN ({_LOCAL_CAPTURE_KIND_SQL})
            """,
            (key_prefix, f"{key_prefix}g", device_id),
        ).fetchall()
        for row in local_devices:
            local_id = str(row["device_id"] or "")
            if not local_id:
                continue
            # Author correctives under local_id with a clock that dominates the
            # peer event and that device's tip (R20 #6).
            local_clock = HLC(device_id=local_id)
            local_clock.observe(hlc)
            local_max = repo.max_local_hlc(local_id)
            if local_max:
                local_clock.observe(local_max)
            repo._export_corrective_selection_watermarks(  # noqa: SLF001
                channel_id=obs.channel_id,
                ts=obs.ts,
                exclude_sha=target_sha,
                device_id=local_id,
                hlc=local_clock.now(),
                workspace_key=obs.workspace_key,
            )
    # Never stamp thread observations from a prior sighting time: content hash
    # excludes reply_count, so a matching sighting may belong to a different
    # count observation. Dated counts require first_seen/last_seen on the
    # version payload itself (ingest_observation skips epoch sentinels).


def _directory_clock_mode(
    repo: SqliteRepository,
    payload: dict[str, Any],
    incoming_field_hlcs: dict[str, str],
    *,
    row_hlc: str,
    existing_field_hlcs: dict[str, str] | None = None,
) -> tuple[dict[str, str], bool, bool]:
    """Resolve field-clock handling from ``clock_epoch`` / ``clock_repair``.

    Returns ``(clocks, force_fields, fill_nulls_only)``.
    Peer rows never bump the global epoch (avoids unrelated-entity coupling).
    ``clock_repair`` facts force-apply and LWW against each other by row HLC
    stored under ``_repair_hlc``.
    """
    try:
        incoming_epoch = int(payload.get("clock_epoch") or 0)
    except (TypeError, ValueError):
        incoming_epoch = 0
    local_epoch = repo.directory_clock_epoch()
    clock_repair = bool(payload.get("clock_repair"))
    if incoming_epoch < local_epoch and not clock_repair:
        # Obsolete / pre-repair facts: never trust their clocks; only fill nulls.
        return {}, False, True
    if clock_repair or incoming_epoch > local_epoch:
        prev_repair = (existing_field_hlcs or {}).get(_REPAIR_HLC_KEY)
        if prev_repair and _hlc_dominates(prev_repair, row_hlc):
            # A newer repair already won this entity — do not regress.
            return {}, False, True
        clocks = {k: v for k, v in incoming_field_hlcs.items() if not k.startswith("_")}
        clocks[_REPAIR_HLC_KEY] = row_hlc
        return clocks, True, False
    return incoming_field_hlcs, False, False


def _apply_workspace(
    repo: SqliteRepository,
    payload: dict[str, Any],
    *,
    hlc: str,
) -> None:
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    clean_raw = sanitize(raw) if isinstance(raw, dict) else {}
    if not isinstance(clean_raw, dict):
        clean_raw = {}
    ws = Workspace(
        workspace_key=str(payload["workspace_key"]),
        team_id=payload.get("team_id"),
        enterprise_id=payload.get("enterprise_id"),
        name=payload.get("name"),
        domain=payload.get("domain"),
        self_user_id=payload.get("self_user_id"),
        self_is_guest=bool(payload.get("self_is_guest")),
        raw=clean_raw,
    )
    seen_at = str(payload.get("last_seen") or payload.get("first_seen") or "1970-01-01T00:00:00Z")
    field_hlcs = payload.get("field_hlcs")
    incoming_field_hlcs = (
        {str(k): str(v) for k, v in field_hlcs.items() if isinstance(k, str) and isinstance(v, str)}
        if isinstance(field_hlcs, dict)
        else {}
    )
    existing = repo._conn.execute(  # noqa: SLF001
        "SELECT field_hlcs_json FROM workspaces WHERE workspace_key=?",
        (ws.workspace_key,),
    ).fetchone()
    clocks, force_fields, fill_nulls_only = _directory_clock_mode(
        repo,
        payload,
        incoming_field_hlcs,
        row_hlc=hlc,
        existing_field_hlcs=_load_field_hlcs(existing["field_hlcs_json"] if existing else None),
    )
    repo.upsert_workspace(
        ws,
        hlc,
        seen_at,
        write_change_log=False,
        hlc_lww=True,
        commit=False,
        incoming_field_hlcs=clocks,
        force_fields=force_fields,
        fill_nulls_only=fill_nulls_only,
    )


def _apply_channel(
    repo: SqliteRepository,
    payload: dict[str, Any],
    *,
    hlc: str,
) -> None:
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    clean_raw = sanitize(raw) if isinstance(raw, dict) else {}
    if not isinstance(clean_raw, dict):
        clean_raw = {}
    # Ignore Slack Redux isNonExistent stubs — they must not move workspace_key.
    if clean_raw.get("isNonExistent") or clean_raw.get("is_non_existent"):
        return
    ch = Channel(
        channel_id=str(payload["channel_id"]),
        workspace_key=str(payload["workspace_key"]),
        context_team_id=payload.get("context_team_id"),
        name=payload.get("name"),
        kind=str(payload.get("kind") or "channel"),
        is_ext_shared=bool(payload.get("is_ext_shared")),
        is_archived=bool(payload.get("is_archived")),
        is_member=bool(payload.get("is_member")),
        topic=payload.get("topic"),
        purpose=payload.get("purpose"),
        im_user_id=payload.get("im_user_id"),
        raw=clean_raw,
    )
    seen_at = str(payload.get("last_seen") or payload.get("first_seen") or "1970-01-01T00:00:00Z")
    field_hlcs = payload.get("field_hlcs")
    incoming_field_hlcs = (
        {str(k): str(v) for k, v in field_hlcs.items() if isinstance(k, str) and isinstance(v, str)}
        if isinstance(field_hlcs, dict)
        else {}
    )
    existing = repo._conn.execute(  # noqa: SLF001
        "SELECT field_hlcs_json, updated_hlc, raw_json FROM channels WHERE channel_id=?",
        (ch.channel_id,),
    ).fetchone()
    clocks, force_fields, fill_nulls_only = _directory_clock_mode(
        repo,
        payload,
        incoming_field_hlcs,
        row_hlc=hlc,
        existing_field_hlcs=_load_field_hlcs(existing["field_hlcs_json"] if existing else None),
    )
    # Association membership is handled below (reset vs union). Avoid upsert's
    # INSERT OR IGNORE so rejected repairs cannot sneak a workspace link back in.
    existing_field_hlcs = _load_field_hlcs(existing["field_hlcs_json"] if existing else None)
    prev_assoc = existing_field_hlcs.get(_ASSOC_REPAIR_HLC_KEY)
    # Association resets LWW on their own marker — independent of directory force_fields.
    do_reset = bool(payload.get("workspace_keys_reset")) and not (
        prev_assoc and _hlc_dominates(prev_assoc, hlc)
    )
    if do_reset and existing is not None and existing["updated_hlc"]:
        existing_raw = _loads_dict(existing["raw_json"]) or {}
        existing_stub = bool(
            existing_raw.get("isNonExistent") or existing_raw.get("is_non_existent")
        )
        # Older repair must not wipe associations already established by a newer
        # non-stub channel row (delivery-order convergence).
        if not existing_stub and _hlc_dominates(str(existing["updated_hlc"]), hlc):
            do_reset = False
    repo.upsert_channel(
        ch,
        hlc,
        seen_at,
        write_change_log=False,
        hlc_lww=True,
        commit=False,
        incoming_field_hlcs=clocks,
        force_fields=force_fields,
        fill_nulls_only=fill_nulls_only,
        associate_workspace=False,
    )
    # Authoritative reset set from repair; ordinary facts prefer observed_workspace_key.
    assoc_keys = [wk for wk in (payload.get("workspace_keys") or []) if isinstance(wk, str) and wk]
    primary = payload.get("workspace_key")
    primary_wk = primary if isinstance(primary, str) and primary else None
    observed_raw = payload.get("observed_workspace_key")
    has_explicit_observed = isinstance(observed_raw, str) and bool(observed_raw)
    if do_reset:
        repo._conn.execute(  # noqa: SLF001
            "DELETE FROM channel_workspaces WHERE channel_id=?",
            (ch.channel_id,),
        )
        for wk in assoc_keys:
            repo._conn.execute(  # noqa: SLF001
                """
                INSERT OR IGNORE INTO channel_workspaces(channel_id, workspace_key)
                VALUES (?, ?)
                """,
                (ch.channel_id, wk),
            )
        # Persist assoc marker on the peer so later legacy unions stay blocked.
        stored = repo._conn.execute(  # noqa: SLF001
            "SELECT field_hlcs_json FROM channels WHERE channel_id=?",
            (ch.channel_id,),
        ).fetchone()
        if stored is not None:
            fmap = _load_field_hlcs(stored["field_hlcs_json"])
            fmap[_ASSOC_REPAIR_HLC_KEY] = hlc
            repo._conn.execute(  # noqa: SLF001
                "UPDATE channels SET field_hlcs_json=? WHERE channel_id=?",
                (_dump_field_hlcs(fmap), ch.channel_id),
            )
    else:
        existing2 = repo._conn.execute(  # noqa: SLF001
            "SELECT field_hlcs_json FROM channels WHERE channel_id=?",
            (ch.channel_id,),
        ).fetchone()
        field_map = _load_field_hlcs(existing2["field_hlcs_json"] if existing2 else None)
        assoc_repair_clock = field_map.get(_ASSOC_REPAIR_HLC_KEY)
        # After a newer stub-association repair, older ordinary snapshots must not
        # re-union removed links. Directory-only clock_repair must not block this.
        blocked_by_assoc_repair = bool(
            assoc_repair_clock and not _hlc_dominates(hlc, assoc_repair_clock)
        )
        if blocked_by_assoc_repair:
            pass
        elif has_explicit_observed:
            repo._conn.execute(  # noqa: SLF001
                """
                INSERT OR IGNORE INTO channel_workspaces(channel_id, workspace_key)
                VALUES (?, ?)
                """,
                (ch.channel_id, observed_raw),
            )
        elif not assoc_repair_clock:
            # Legacy/backfill: no observed_workspace_key. Prefer workspace_keys;
            # fall back to primary. Also allow lower-epoch (fill_nulls_only) rows
            # to contribute associations as a G-set until a stub-assoc repair runs.
            legacy_keys = assoc_keys if assoc_keys else ([primary_wk] if primary_wk else [])
            for wk in legacy_keys:
                repo._conn.execute(  # noqa: SLF001
                    """
                    INSERT OR IGNORE INTO channel_workspaces(channel_id, workspace_key)
                    VALUES (?, ?)
                    """,
                    (ch.channel_id, wk),
                )
    alias_items: list[Any] = []
    if isinstance(payload.get("alias_records"), list):
        alias_items.extend(payload["alias_records"])
    if isinstance(payload.get("aliases"), list):
        alias_items.extend(payload["aliases"])
    for alias in alias_items:
        alias_name: str | None = None
        alias_seen = seen_at
        if isinstance(alias, str) and alias:
            alias_name = alias
        elif isinstance(alias, dict) and isinstance(alias.get("name"), str):
            alias_name = alias["name"]
            if isinstance(alias.get("first_seen"), str) and alias["first_seen"]:
                alias_seen = alias["first_seen"]
        if not alias_name:
            continue
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO channel_aliases(channel_id, name, first_seen)
            VALUES (?, ?, ?)
            ON CONFLICT(channel_id, name) DO UPDATE SET
              first_seen=CASE
                WHEN channel_aliases.first_seen > excluded.first_seen
                THEN excluded.first_seen ELSE channel_aliases.first_seen END
            """,
            (ch.channel_id, alias_name, alias_seen),
        )


def _apply_user(
    repo: SqliteRepository,
    payload: dict[str, Any],
    *,
    hlc: str,
) -> None:
    raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
    clean_raw = sanitize(raw) if isinstance(raw, dict) else {}
    if not isinstance(clean_raw, dict):
        clean_raw = {}
    user = User(
        user_id=str(payload["user_id"]),
        team_id=payload.get("team_id"),
        name=payload.get("name"),
        real_name=payload.get("real_name"),
        display_name=payload.get("display_name"),
        title=payload.get("title"),
        email=payload.get("email"),
        is_bot=bool(payload.get("is_bot")),
        is_deleted=bool(payload.get("is_deleted")),
        is_restricted=bool(payload.get("is_restricted")),
        is_ultra_restricted=bool(payload.get("is_ultra_restricted")),
        is_external=bool(payload.get("is_external")),
        tz=payload.get("tz"),
        raw=clean_raw,
        workspace_key=payload.get("workspace_key"),
    )
    seen_at = str(payload.get("last_seen") or payload.get("first_seen") or "1970-01-01T00:00:00Z")
    workspace_keys = payload.get("workspace_keys")
    keys = [str(k) for k in workspace_keys] if isinstance(workspace_keys, list) else None
    field_hlcs = payload.get("field_hlcs")
    incoming_field_hlcs = (
        {str(k): str(v) for k, v in field_hlcs.items() if isinstance(k, str) and isinstance(v, str)}
        if isinstance(field_hlcs, dict)
        else {}
    )
    existing = repo._conn.execute(  # noqa: SLF001
        "SELECT field_hlcs_json FROM users WHERE user_id=?",
        (user.user_id,),
    ).fetchone()
    clocks, force_fields, fill_nulls_only = _directory_clock_mode(
        repo,
        payload,
        incoming_field_hlcs,
        row_hlc=hlc,
        existing_field_hlcs=_load_field_hlcs(existing["field_hlcs_json"] if existing else None),
    )
    repo.upsert_user(
        user,
        hlc,
        seen_at,
        write_change_log=False,
        hlc_lww=True,
        commit=False,
        workspace_keys=keys,
        incoming_field_hlcs=clocks,
        force_fields=force_fields,
        fill_nulls_only=fill_nulls_only,
    )


def _apply_sighting(
    repo: SqliteRepository,
    payload: dict[str, Any],
    *,
    authenticated_device_id: str,
    hlc: str,
) -> None:
    payload_device = str(payload.get("device_id") or "")
    if payload_device != authenticated_device_id:
        raise ValueError("sighting payload device_id does not match authenticated sender")
    first_seen = _pad_bare_iso_z(
        str(payload.get("first_seen") or payload.get("last_seen") or "")
    )
    last_seen = _pad_bare_iso_z(
        str(payload.get("last_seen") or payload.get("first_seen") or "")
    )
    if not last_seen:
        raise ValueError("sighting payload missing last_seen/first_seen")
    channel_id = str(payload["channel_id"])
    ts = str(payload["ts"])
    content_sha256 = str(payload["content_sha256"])
    source = str(payload.get("source") or "sync")
    repo.upsert_sighting_only(
        channel_id=channel_id,
        ts=ts,
        content_sha256=content_sha256,
        device_id=authenticated_device_id,
        source=source,
        seen_at=last_seen,
        first_seen=first_seen or last_seen,
        snapshot_id=str(payload.get("snapshot_id") or "sync"),
        state_sha256=str(payload.get("state_sha256") or "sync"),
        commit=False,
        bump_count=False,
    )
    # Merge sighting times into the version row used by projection.
    # Historical harvest must not inflate live selection bounds (R18 #3).
    repo.merge_version_sighting_times(
        channel_id=channel_id,
        ts=ts,
        content_sha256=content_sha256,
        first_seen=first_seen or last_seen,
        last_seen=last_seen,
        commit=False,
        historical="historical" in source,
    )
    # Do NOT stamp thread observations from sightings. Content hash excludes
    # reply_count, so the same version row can accumulate different counts
    # across observations; a sighting cannot know which count it observed.
    # Dated counts come only from message_version payloads (obs.reply_count)
    # applied with real times or reconciled against a prior matching sighting.
