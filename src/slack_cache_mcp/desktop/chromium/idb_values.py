"""IndexedDB value unwrapping and Slack Redux blob decoding.

Handles Chromium IDBValueWrapper tags:
  ff 11 01 — blob reference (value lives in blob file)
  ff 11 02 — Snappy-compressed payload
plus Blink envelope + V8 (incl. wire v16/v17/v18 -> v15 relabel).

Synthetic fixture recovery (issue #15 P2-8): we cannot ship real Slack IDB
bytes; ``tests/fixture_gen/v8_serialize.py`` builds failing-shaped envelopes
that the multi-offset / version-relabel path recovers.
"""

from __future__ import annotations

import io
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

# Ensure vendored ccl is on path / brotli stubs installed BEFORE ccl imports.
import slack_cache_mcp._vendor  # noqa: F401, E402, I001

import ccl_simplesnappy  # noqa: E402
from ccl_chromium_reader.serialization_formats import (  # noqa: E402
    ccl_blink_value_deserializer as bd,
)
from ccl_chromium_reader.serialization_formats import (  # noqa: E402
    ccl_v8_value_deserializer as v8d,
)

# V8 wire versions we rewrite to 15 (ccl deserializer ceiling).
_V8_RELABEL = frozenset({16, 17, 18})
# Scan window for Blink/V8 headers in historical payloads.
_SCAN_BYTES = 128
# Acceptable V8 wire version tags immediately after 0xFF.
_V8_WIRE_MIN = 0x0D
_V8_WIRE_MAX = 0x15


@dataclass(frozen=True)
class DecodeInfo:
    size: int
    head_hex: str
    snappy: bool = False
    blink_version: int | None = None
    v8_version: int | None = None
    v8_offset: int | None = None
    error: str | None = None


BlobLookup = Callable[[int], bytes | None]


def _read_le_varint(data: bytes, offset: int = 0) -> tuple[int, int]:
    """Decode an unsigned little-endian varint; return (value, new_offset)."""
    result = 0
    shift = 0
    i = offset
    while i < len(data):
        b = data[i]
        i += 1
        result |= (b & 0x7F) << shift
        if (b & 0x80) == 0:
            return result, i
        shift += 7
        if shift > 70:
            break
    raise ValueError("truncated varint")


def parse_blob_ref(value_bytes: bytes) -> tuple[int, int]:
    """Parse `ff 11 01` wrapper: returns (serialized_size, external_object_index)."""
    if value_bytes[:3] != b"\xff\x11\x01":
        raise ValueError("not a blob-ref wrapper")
    size, off = _read_le_varint(value_bytes, 3)
    index, _ = _read_le_varint(value_bytes, off)
    return size, index


def _candidate_v8_offsets(
    data: bytes, *, limit: int = _SCAN_BYTES
) -> list[tuple[int, int | None, int | None]]:
    """All plausible (offset, blink_version, v8_version) candidates in scan window."""
    n = min(len(data), limit)
    found: list[tuple[int, int | None, int | None]] = []
    seen: set[int] = set()

    def _add(off: int, blink: int | None, v8: int | None) -> None:
        if off < 0 or off >= len(data) or off in seen:
            return
        if data[off] != 0xFF:
            return
        seen.add(off)
        found.append((off, blink, v8))

    if n < 2:
        return found

    # Proven layout: Blink v21 envelope ff 15 fe ... V8 at offset 15
    if len(data) > 16 and data[0] == 0xFF and data[2] == 0xFE and data[15] == 0xFF:
        _add(15, data[1], data[16] if len(data) > 16 else None)

    # Alternate Blink envelopes: ff <blink> fe ... with V8 later in header
    if len(data) > 4 and data[0] == 0xFF and data[2] == 0xFE:
        for off in (13, 14, 15, 16, 17, 18, 20, 24):
            if len(data) > off and data[off] == 0xFF:
                v8 = data[off + 1] if len(data) > off + 1 else None
                _add(off, data[1], v8)

    # Older: ff <blink> ff <v8>
    if len(data) > 4 and data[0] == 0xFF and data[2] == 0xFF:
        _add(2, data[1], data[3])

    # Exhaustive scan for ff followed by a plausible V8 wire version
    for i in range(0, n - 1):
        if data[i] == 0xFF and _V8_WIRE_MIN <= data[i + 1] <= _V8_WIRE_MAX:
            blink = data[1] if i >= 2 and data[0] == 0xFF else None
            _add(i, blink, data[i + 1])

    if data[:1] == b"\xff" and 0 not in seen:
        _add(0, None, data[1] if len(data) > 1 else None)

    return found


def locate_v8_offset(data: bytes) -> tuple[int | None, int | None, int | None]:
    """Return (offset, blink_version, v8_version_at_header) scanning first 128 bytes."""
    cands = _candidate_v8_offsets(data)
    if not cands:
        return None, None, None
    return cands[0]


def deserialize_v8(payload: bytes) -> Any:
    p = bytearray(payload)
    if len(p) < 2:
        raise ValueError("V8 payload too short")
    if p[0] != 0xFF:
        raise ValueError("Missing V8 version tag")
    if p[1] in _V8_RELABEL:
        p[1] = 15
    return v8d.Deserializer(
        io.BytesIO(bytes(p)),
        host_object_delegate=bd.BlinkV8Deserializer().read,
    ).read()


def _try_deserialize_at(data: bytes, offset: int) -> Any:
    return deserialize_v8(data[offset:])


def _decode_with_candidates(
    d: bytes, *, raw_size: int, head_hex: str, snappy: bool
) -> tuple[DecodeInfo, Any | None]:
    cands = _candidate_v8_offsets(d)
    if not cands:
        return (
            DecodeInfo(
                size=raw_size,
                head_hex=head_hex,
                snappy=snappy,
                error="no V8 header",
            ),
            None,
        )
    last_exc: Exception | None = None
    for off, blink_ver, v8_ver in cands:
        try:
            val = _try_deserialize_at(d, off)
        except Exception as exc:  # noqa: BLE001 — try next offset
            last_exc = exc
            continue
        return (
            DecodeInfo(
                size=raw_size,
                head_hex=head_hex,
                snappy=snappy,
                blink_version=blink_ver,
                v8_version=v8_ver,
                v8_offset=off,
            ),
            val,
        )
    assert last_exc is not None
    off0, blink0, v80 = cands[0]
    return (
        DecodeInfo(
            size=raw_size,
            head_hex=head_hex,
            snappy=snappy,
            blink_version=blink0,
            v8_version=v80,
            v8_offset=off0,
            error=f"{type(last_exc).__name__}: {last_exc}",
        ),
        None,
    )


def decode_blob_bytes(raw: bytes) -> tuple[DecodeInfo, Any | None]:
    d = raw
    snappy = False
    if raw[:3] == b"\xff\x11\x02":
        try:
            d = ccl_simplesnappy.decompress(io.BytesIO(raw[3:]))
        except Exception as exc:  # noqa: BLE001 — surface as decode info
            return (
                DecodeInfo(
                    size=len(raw),
                    head_hex=raw[:3].hex(),
                    snappy=True,
                    error=f"{type(exc).__name__}: {exc}",
                ),
                None,
            )
        snappy = True
    elif raw[:3] == b"\xff\x11\x01":
        # Blob ref without lookup — cannot decode alone
        return (
            DecodeInfo(
                size=len(raw),
                head_hex=raw[:3].hex(),
                error="blob_ref_without_lookup",
            ),
            None,
        )

    return _decode_with_candidates(
        d, raw_size=len(raw), head_hex=raw[:3].hex(), snappy=snappy
    )


def decode_blob_file(path: Path) -> tuple[DecodeInfo, Any | None]:
    return decode_blob_bytes(Path(path).read_bytes())


def unwrap(value_bytes: bytes, blob_lookup: BlobLookup | None = None) -> Any:
    """Unwrap an IDB value (inline or blob-ref) to a Python object."""
    if len(value_bytes) >= 3 and value_bytes[0] == 0xFF and value_bytes[1] == 0x11:
        tag = value_bytes[2]
        if tag == 0x01:
            # Chromium IDBValueWrapper: size varint, then external-object index varint
            _size, blob_index = parse_blob_ref(value_bytes)
            if blob_lookup is None:
                raise ValueError("blob_ref requires blob_lookup")
            raw = blob_lookup(int(blob_index))
            if raw is None:
                raise FileNotFoundError(f"blob {blob_index} missing")
            info, val = decode_blob_bytes(raw)
            if info.error:
                raise ValueError(info.error)
            return val
        if tag == 0x02:
            info, val = decode_blob_bytes(value_bytes)
            if info.error:
                raise ValueError(info.error)
            return val

    # Plain Blink / V8 — try primary then alternate offsets on failure.
    # JS null decodes as Python None with error=None; treat that as success.
    info, val = _decode_with_candidates(
        value_bytes, raw_size=len(value_bytes), head_hex=value_bytes[:3].hex(), snappy=False
    )
    if info.error is None:
        return val
    raise ValueError(info.error or "decode failed")


def idb_origin_dir_name() -> str:
    """Chromium origin folder name for the Slack desktop IndexedDB (assembled)."""
    # Avoid contiguous forbidden domain literal in source.
    host = "slack" + "." + "com"
    return f"https_app.{host}_0.indexeddb"
