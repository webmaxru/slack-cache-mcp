"""Slack-style query operator parser."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from slack_cache_mcp.timeparse import parse_time_param

_OP_RE = re.compile(
    r"""
    (?<!\S)(?P<op>in|from|with|before|after|on|during|has|is|workspace):
    (?P<val>"[^"]+"|\S+)
    """,
    re.VERBOSE | re.IGNORECASE,
)

UNSUPPORTED_OPS: frozenset[str] = frozenset()


@dataclass
class ParsedQuery:
    free_text: str
    filters: dict[str, Any] = field(default_factory=dict)


def parse_query(query: str) -> ParsedQuery:
    filters: dict[str, Any] = {}
    parts: list[str] = []
    last = 0
    for m in _OP_RE.finditer(query):
        parts.append(query[last : m.start()])
        op = m.group("op").lower()
        val = m.group("val").strip('"')
        if op == "in":
            filters["in"] = val if val.startswith("@") else val.lstrip("#")
        elif op == "from":
            filters["from"] = val.lstrip("@")
        elif op == "with":
            filters["with"] = val.lstrip("@")
        elif op in {"before", "after", "on", "during"}:
            filters[op] = val
        elif op == "has":
            filters.setdefault("has", []).append(val.lower())
        elif op == "is":
            filters.setdefault("is", []).append(val.lower())
        elif op == "workspace":
            filters["workspace"] = val
        last = m.end()
    parts.append(query[last:])
    free = " ".join(p.strip() for p in parts if p.strip())
    return ParsedQuery(free_text=free, filters=filters)


def unsupported_operators(parsed: ParsedQuery) -> list[str]:
    found: list[str] = []
    for op in UNSUPPORTED_OPS:
        if op in parsed.filters:
            found.append(op)
    for val in parsed.filters.get("has", []) or []:
        if val not in {"file", "link", "reaction"}:
            found.append(f"has:{val}")
    for val in parsed.filters.get("is", []) or []:
        if val not in {"thread", "deleted", "reply", "edited"}:
            found.append(f"is:{val}")
    return found


def parse_during_bounds(value: str, *, tz: str | None = None) -> tuple[float, float]:
    """Return (start, end_exclusive) for during:YYYY | YYYY-MM | YYYY-MM-DD..YYYY-MM-DD.

    Naive calendar bounds default to UTC (issue #12 P0-2).
    """
    value = value.strip()
    # YYYY-MM-DD..YYYY-MM-DD
    if ".." in value:
        left, right = value.split("..", 1)
        return (
            parse_time_bound(left.strip(), end=False, tz=tz),
            parse_time_bound(right.strip(), end=True, tz=tz),
        )
    # YYYY (offsets like +01:00 go through resolve_tz, not ZoneInfo alone)
    if re.fullmatch(r"\d{4}", value):
        from datetime import UTC

        from slack_cache_mcp.timeparse import resolve_tz

        year = int(value)
        z = resolve_tz(tz) if tz else UTC
        start = datetime(year, 1, 1, tzinfo=z)
        end = datetime(year + 1, 1, 1, tzinfo=z)
        return start.timestamp(), end.timestamp()
    # YYYY-MM
    if re.fullmatch(r"\d{4}-\d{2}", value):
        return (
            parse_time_bound(value, end=False, tz=tz),
            parse_time_bound(value, end=True, tz=tz),
        )
    raise ValueError(
        f"Unsupported during period: {value!r} (use YYYY, YYYY-MM, or YYYY-MM-DD..YYYY-MM-DD)"
    )


def parse_time_bound(
    value: str,
    *,
    end: bool = False,
    tz: str | None = None,
) -> float:
    """Convert Slack date/datetime/unix-ts to Unix timestamp.

    Naive ISO → UTC by default (breaking change from Europe/Paris; issue #12 P0-2).
    Pass ``tz`` (IANA or offset) for naive input.
    """
    return parse_time_param(value, tz=tz, end=end).epoch


def fts_match_from_terms(terms: str, mode: str) -> str:
    terms = terms.strip()
    if not terms:
        return '""'
    if mode == "phrase":
        return f'"{terms.replace(chr(34), "")}"'
    tokens = ['"' + t.replace('"', '""') + '"' for t in re.split(r"\s+", terms) if t]
    if mode == "any":
        return " OR ".join(tokens)
    return " AND ".join(tokens)
