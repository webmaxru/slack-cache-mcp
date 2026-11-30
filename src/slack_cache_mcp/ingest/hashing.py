"""Message content hashing and search text extraction."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any

# Excluded from content hash (client-private + volatile thread stats + reactions)
_HASH_EXCLUDE = {
    "reply_count",
    "reply_users",
    "reply_users_count",
    "latest_reply",
    "subscribed",
    "last_read",
    "reactions",
}

_MRKDWN_USER = re.compile(r"<@(U[A-Z0-9]+)(?:\|([^>]+))?>")
_MRKDWN_CHAN = re.compile(r"<#(C[A-Z0-9]+)(?:\|([^>]+))?>")
_MRKDWN_LINK = re.compile(r"<(https?://[^|>]+)\|([^>]+)>")
_MRKDWN_RAW = re.compile(r"<(https?://[^>]+)>")
_MRKDWN_SPECIAL = re.compile(r"<!(here|channel|everyone)>")

# Volatile / non-user-visible keys stripped from blocks/attachments for hashing.
_BLOCK_NOISE_KEYS = frozenset(
    {
        "block_id",
        "event_payload",
        "app_unfurl_url",
        "fallback",
        "dispatch_action",
    }
)


def normalize_ts(ts: Any) -> str:
    if ts is None:
        return ""
    if isinstance(ts, float):
        return f"{ts:.6f}"
    s = str(ts)
    if re.fullmatch(r"\d+", s):
        return f"{s}.000000"
    if re.fullmatch(r"\d+\.\d+", s):
        whole, frac = s.split(".", 1)
        return f"{whole}.{frac[:6].ljust(6, '0')}"
    return s


def _strip_noise(obj: Any) -> Any:
    """Recursively drop volatile keys from nested Slack structures."""
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            if not isinstance(k, str):
                continue
            if k.startswith("_") or k in _BLOCK_NOISE_KEYS:
                continue
            out[k] = _strip_noise(v)
        return out
    if isinstance(obj, list):
        return [_strip_noise(x) for x in obj]
    return obj


def _blocks_visible_text(blocks: Any) -> str:
    """Flatten Block Kit into user-visible text for hashing/search.

    Collects leaf string ``text`` / ``url`` values and mention identifiers
    (``user_id`` / ``channel_id``) so mention-only blocks hash and fall back
    distinctly (e.g. ``@U01``). Avoids duplicating section ``text`` objects
    that also nest a ``text`` string.
    """
    parts: list[str] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            t = node.get("text")
            # Leaf mrkdwn/plain_text object: take its string, do not also walk children.
            if isinstance(t, dict) and isinstance(t.get("text"), str) and t["text"]:
                parts.append(t["text"])
                url = t.get("url")
                if isinstance(url, str) and url:
                    parts.append(url)
                # Still walk sibling keys other than the nested text object.
                for k, v in node.items():
                    if k == "text":
                        continue
                    walk(v)
                return
            if isinstance(t, str) and t:
                parts.append(t)
            url = node.get("url")
            if isinstance(url, str) and url:
                parts.append(url)
            # Rich-text user/channel mentions carry ids without a text leaf.
            uid = node.get("user_id")
            if isinstance(uid, str) and uid:
                parts.append(f"@{uid}")
            cid = node.get("channel_id")
            if isinstance(cid, str) and cid:
                parts.append(f"#{cid}")
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    if isinstance(blocks, list):
        walk(blocks)
    return "\n".join(p for p in parts if p)


def _attachment_visible_text(attachments: Any) -> str:
    parts: list[str] = []
    if not isinstance(attachments, list):
        return ""
    for att in attachments:
        if not isinstance(att, dict):
            continue
        for k in ("fallback", "text", "title", "pretext"):
            if isinstance(att.get(k), str) and att[k]:
                parts.append(att[k])
    return "\n".join(parts)


def _file_ids(msg: Mapping[str, Any]) -> list[str]:
    files = msg.get("files")
    if not isinstance(files, list):
        return []
    ids: list[str] = []
    for f in files:
        if isinstance(f, dict) and f.get("id"):
            ids.append(str(f["id"]))
    return sorted(ids)


def _edited_ts_only(msg: Mapping[str, Any]) -> str | None:
    """Hash only edited.ts — ignore volatile edited.user / shape differences."""
    edited = msg.get("edited")
    if isinstance(edited, dict) and edited.get("ts") is not None:
        return normalize_ts(edited.get("ts"))
    if isinstance(edited, str) and edited:
        return normalize_ts(edited)
    return None


def _canonical_message_fields(msg: Mapping[str, Any]) -> dict[str, Any]:
    """Normalized user-visible content for content_sha256 (issue #12 P2-2).

    Hashes: text, normalized blocks text, file ids, subtype, user, bot_id,
    thread_ts, edited.ts only. Drops full blocks/attachments trees, client_msg_id,
    and volatile edited object fields that caused spurious versions.
    """
    out: dict[str, Any] = {}
    text = msg.get("text")
    if isinstance(text, str):
        out["text"] = text
    blocks_text = _blocks_visible_text(msg.get("blocks"))
    if blocks_text:
        out["blocks_text"] = blocks_text
    att_text = _attachment_visible_text(msg.get("attachments"))
    if att_text:
        out["attachments_text"] = att_text
    for key in ("subtype", "user", "bot_id", "username"):
        if key in msg and msg[key] is not None:
            out[key] = msg[key]
    if msg.get("thread_ts") is not None:
        out["thread_ts"] = normalize_ts(msg.get("thread_ts"))
    edited_ts = _edited_ts_only(msg)
    if edited_ts:
        out["edited_ts"] = edited_ts
    fids = _file_ids(msg)
    if fids:
        out["files"] = [{"id": fid} for fid in fids]
    for k, v in msg.items():
        if isinstance(k, str) and k.startswith("whisper_"):
            out[k] = v
    return {k: v for k, v in out.items() if not str(k).startswith("_") and k not in _HASH_EXCLUDE}


def content_sha256(msg: Mapping[str, Any]) -> str:
    payload = _canonical_message_fields(msg)
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def flatten_mrkdwn(text: str) -> str:
    t = _MRKDWN_USER.sub(lambda m: f"@{m.group(2) or m.group(1)}", text)
    t = _MRKDWN_CHAN.sub(lambda m: f"#{m.group(2) or m.group(1)}", t)
    t = _MRKDWN_LINK.sub(lambda m: f"{m.group(2)} ({m.group(1)})", t)
    t = _MRKDWN_RAW.sub(lambda m: m.group(1), t)
    t = _MRKDWN_SPECIAL.sub(lambda m: f"@{m.group(1)}", t)
    return t


def search_text_from_message(msg: Mapping[str, Any]) -> str:
    """Flatten text + blocks + attachments + files for FTS (issue #12 P2-1)."""
    parts: list[str] = []
    text = msg.get("text")
    if isinstance(text, str) and text:
        parts.append(flatten_mrkdwn(text))
    blocks_text = _blocks_visible_text(msg.get("blocks"))
    if blocks_text:
        parts.append(blocks_text)
    att_text = _attachment_visible_text(msg.get("attachments"))
    if att_text:
        parts.append(att_text)
    for f in msg.get("files") or []:
        if not isinstance(f, dict):
            continue
        for k in ("title", "name", "preview", "plain_text"):
            if isinstance(f.get(k), str) and f[k]:
                parts.append(f[k])
    # Deduplicate while preserving order
    seen: set[str] = set()
    uniq: list[str] = []
    for p in parts:
        if p and p not in seen:
            seen.add(p)
            uniq.append(p)
    return "\n".join(uniq)


def text_fallback_from_message(msg: Mapping[str, Any]) -> str:
    """Prefer ``text``; else first non-empty blocks/attachments visible text."""
    text = msg.get("text")
    if isinstance(text, str) and text:
        return text
    blocks_text = _blocks_visible_text(msg.get("blocks"))
    if blocks_text:
        return blocks_text
    att_text = _attachment_visible_text(msg.get("attachments"))
    if att_text:
        return att_text
    return text if isinstance(text, str) else ""


def content_kind_from_message(msg: Mapping[str, Any]) -> str:
    """Classify primary content shape for MCP/stats."""
    files = msg.get("files")
    has_files = isinstance(files, list) and any(
        isinstance(f, dict) and f.get("id") for f in files
    )
    text = msg.get("text")
    has_text = isinstance(text, str) and bool(text.strip())
    has_blocks = bool(_blocks_visible_text(msg.get("blocks")))
    if has_files and not has_text and not has_blocks:
        return "file"
    if has_blocks and not has_text:
        return "blocks"
    if has_files and has_text:
        return "text+file"
    if has_text:
        return "text"
    if msg.get("subtype"):
        return "system"
    return "empty"
