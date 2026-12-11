"""Change-log outbox helpers (local seq watermarks / sync_cursors)."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from slack_cache_mcp.desktop.sanitize import sanitize

# Volatile / provenance fields that must not create a new outbox fact on every
# idle cycle or peer replay (issue #25 P1-2).
_VOLATILE_IDENTITY_FIELDS = frozenset(
    {
        "first_seen",
        "last_seen",
        "reply_observed_at",
        "selection_watermark_only",
        "snapshot_id",
        "state_sha256",
        "source",
        # source_rank stays in identity: choose_current ranks on it, so a later
        # higher-rank upgrade must mint a new outbox fact (issue #25 Copilot R2).
    }
)


def canonical_payload_identity(payload: dict[str, Any]) -> dict[str, Any]:
    """Return stable content used only for change-log identity.

    Observation watermarks and snapshot provenance still travel in payload_json,
    but they must not create a new outbox fact on every cache cycle.
    """
    stable = {
        key: value for key, value in payload.items() if key not in _VOLATILE_IDENTITY_FIELDS
    }
    # Eligibility bit (not the timestamp): dated observation must mint a
    # distinct fact after an undated export (R18 #7). Only set when true so
    # empty/presence exports do not identity-downgrade a dated tip (R19 #5).
    if "reply_observed_at" in payload and str(
        payload.get("reply_observed_at") or ""
    ):
        stable["reply_observation"] = True
    raw = stable.get("raw")
    if isinstance(raw, dict):
        stable["raw"] = {
            key: value
            for key, value in raw.items()
            if key not in {"__meta__", "version"}
        }
    return stable


def payload_sha256(payload: dict[str, Any]) -> str:
    blob = json.dumps(
        canonical_payload_identity(payload),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def sanitized_payload(payload: dict[str, Any]) -> dict[str, Any]:
    clean = sanitize(payload)
    if not isinstance(clean, dict):
        raise TypeError("sanitized payload must be a dict")
    return clean


def change_row_dict(
    *,
    seq: int,
    hlc: str,
    device_id: str,
    entity: str,
    entity_key: str,
    op: str,
    payload: dict[str, Any],
    payload_sha: str | None = None,
) -> dict[str, Any]:
    clean = sanitized_payload(payload)
    sha = payload_sha or payload_sha256(clean)
    return {
        "seq": seq,
        "hlc": hlc,
        "device_id": device_id,
        "entity": entity,
        "entity_key": entity_key,
        "op": op,
        "payload_json": clean,
        "payload_sha256": sha,
    }
