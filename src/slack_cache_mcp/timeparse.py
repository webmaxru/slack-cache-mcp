"""Shared time-bound parsing for MCP tools and search filters.

Bound semantics (issue #12 P0-2):
- ``since`` / ``oldest`` / ``after`` (deprecated alias): inclusive lower bound
- ``until`` / ``latest`` / ``before`` (deprecated alias): exclusive upper bound

Naive ISO datetimes default to **UTC**, never the host local timezone.
Pass ``tz`` (IANA name or offset like ``+01:00``) to interpret naive values.
"""

from __future__ import annotations

import calendar
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from typing import Any
from zoneinfo import ZoneInfo


@dataclass(frozen=True)
class ResolvedBound:
    """A parsed time bound as Unix epoch seconds (float)."""

    epoch: float
    raw: str
    tz: str | None = None
    end: bool = False

    def as_slack_ts(self) -> str:
        whole = int(self.epoch)
        frac = int(round((self.epoch - whole) * 1_000_000))
        if frac >= 1_000_000:
            whole += 1
            frac = 0
        return f"{whole}.{frac:06d}"


def resolve_tz(tz: str | tzinfo | None) -> tzinfo:
    """Resolve an IANA name, offset (``+01:00``), or ``UTC``/``Z`` to a tzinfo."""
    if tz is None:
        return UTC
    if isinstance(tz, tzinfo):
        return tz
    s = str(tz).strip()
    if not s:
        return UTC
    if s.upper() in {"UTC", "Z"}:
        return UTC
    # Offset forms: +01:00, -05:00, +0100
    m = re.fullmatch(r"([+-])(\d{2}):?(\d{2})", s)
    if m:
        sign = 1 if m.group(1) == "+" else -1
        hours = int(m.group(2))
        mins = int(m.group(3))
        if hours > 23 or mins > 59:
            raise ValueError(f"Unrecognized timezone: {tz!r}")
        return timezone(sign * timedelta(hours=hours, minutes=mins))
    try:
        return ZoneInfo(s)
    except Exception as exc:
        raise ValueError(f"Unrecognized timezone: {tz!r}") from exc


def _tz_label(tz: tzinfo | None, *, explicit: str | None) -> str | None:
    if explicit is not None:
        return str(explicit)
    if tz is None or tz is UTC:
        return "UTC"
    name = getattr(tz, "key", None)
    if isinstance(name, str) and name:
        return name
    off = tz.utcoffset(None) if tz is not None else None
    if off is not None:
        total = int(off.total_seconds())
        sign = "+" if total >= 0 else "-"
        total = abs(total)
        return f"{sign}{total // 3600:02d}:{(total % 3600) // 60:02d}"
    return None


def parse_time_param(
    value: str | float | int | None,
    *,
    tz: str | tzinfo | None = None,
    end: bool = False,
) -> ResolvedBound:
    """Parse a Slack ts / epoch / ISO-8601 value into a :class:`ResolvedBound`.

    Parameters
    ----------
    value:
        Slack ``ts`` string/number, Unix epoch, or ISO-8601 date/datetime.
    tz:
        IANA name or offset applied only to **naive** ISO input. Default UTC.
    end:
        When True and the input is a calendar date (no time-of-day), advance by
        one day so the bound is exclusive of that date's end.
    """
    if value is None:
        raise ValueError("time value is required")
    if isinstance(value, (int, float)):
        return ResolvedBound(epoch=float(value), raw=str(value), tz=_tz_label(UTC, explicit=None), end=end)

    raw = str(value).strip()
    if not raw:
        raise ValueError("time value is empty")

    # Slack ts / bare epoch (always absolute; tz ignored)
    try:
        epoch = float(raw)
        return ResolvedBound(epoch=epoch, raw=raw, tz=_tz_label(UTC, explicit=None), end=end)
    except ValueError:
        pass

    explicit_tz = str(tz).strip() if isinstance(tz, str) and tz.strip() else None
    default_tz = resolve_tz(tz)

    # YYYY-MM (month bound)
    m = re.fullmatch(r"(\d{4})-(\d{2})", raw)
    if m:
        year, month = int(m.group(1)), int(m.group(2))
        if end:
            last = calendar.monthrange(year, month)[1]
            dt = datetime(year, month, last, tzinfo=default_tz) + timedelta(days=1)
        else:
            dt = datetime(year, month, 1, tzinfo=default_tz)
        return ResolvedBound(
            epoch=dt.timestamp(),
            raw=raw,
            tz=_tz_label(default_tz, explicit=explicit_tz),
            end=end,
        )

    date_only = False
    parsed: datetime | None = None

    # Explicit offset / Z first — preserve as-is (tz param ignored for aware values)
    if raw.endswith("Z") or re.search(r"[+-]\d{2}:\d{2}$", raw):
        try:
            iso = raw.replace("Z", "+00:00")
            parsed = datetime.fromisoformat(iso)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=UTC)
            # Date-only with offset is unusual; treat as datetime
            return ResolvedBound(
                epoch=parsed.timestamp(),
                raw=raw,
                tz=_tz_label(parsed.tzinfo, explicit=None),
                end=end,
            )
        except ValueError:
            parsed = None

    for fmt in ("%Y-%m-%d", "%Y/%m/%d"):
        try:
            parsed = datetime.strptime(raw, fmt).replace(tzinfo=default_tz)
            date_only = True
            break
        except ValueError:
            continue

    if parsed is None:
        for fmt in (
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%dT%H:%M:%S.%f",
            "%Y-%m-%d %H:%M:%S.%f",
        ):
            try:
                parsed = datetime.strptime(raw, fmt).replace(tzinfo=default_tz)
                break
            except ValueError:
                continue

    if parsed is None:
        try:
            iso = raw.replace("Z", "+00:00")
            parsed = datetime.fromisoformat(iso)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=default_tz)
            date_only = "T" not in raw and " " not in raw and len(raw) <= 10
        except ValueError as exc:
            raise ValueError(f"Unrecognized date/time: {raw!r}") from exc

    if date_only and end:
        parsed = parsed + timedelta(days=1)

    return ResolvedBound(
        epoch=parsed.timestamp(),
        raw=raw,
        tz=_tz_label(parsed.tzinfo or default_tz, explicit=explicit_tz),
        end=end,
    )


def resolved_bounds_dict(
    *,
    since: ResolvedBound | None = None,
    until: ResolvedBound | None = None,
    tz: str | None = None,
) -> dict[str, Any]:
    """Echo shape for MCP responses: ``{\"resolved\": {...}}``."""
    out: dict[str, Any] = {}
    if since is not None:
        out["since"] = since.as_slack_ts()
    if until is not None:
        out["until"] = until.as_slack_ts()
    label = tz
    if label is None:
        label = (since.tz if since else None) or (until.tz if until else None)
    if label is not None:
        out["tz"] = label
    return out
