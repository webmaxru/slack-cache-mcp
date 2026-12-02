"""Unit tests for unwrap / blob decode branches."""

from __future__ import annotations

import pytest

from slack_cache_mcp.desktop.chromium.idb_values import (
    decode_blob_bytes,
    deserialize_v8,
    locate_v8_offset,
    parse_blob_ref,
    unwrap,
)
from tests.fixture_gen.v8_serialize import (
    V8Serializer,
    wrap_blink_misleading_then_v8,
    wrap_blink_v8_at_offset,
    wrap_blink_v21,
    wrap_idb_snappy,
)


def _encode_varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | 0x80 if n else b)
        if not n:
            break
    return bytes(out)


def _blob_ref(size: int, index: int) -> bytes:
    return b"\xff\x11\x01" + _encode_varint(size) + _encode_varint(index)


def test_locate_v8_offset_blink_v21() -> None:
    v8 = V8Serializer().dumps({"a": 1})
    blink = wrap_blink_v21(v8)
    off, blink_ver, v8_ver = locate_v8_offset(blink)
    assert off == 15
    assert blink_ver == 0x15


def test_decode_snappy_blob_roundtrip() -> None:
    payload = {"messages": {"C1": {}}, "channels": {}, "bootData": {"team_id": "T1"}}
    v8 = bytearray(V8Serializer().dumps(payload))
    v8[1] = 16
    blob = wrap_idb_snappy(wrap_blink_v21(bytes(v8)))
    info, val = decode_blob_bytes(blob)
    assert info.error is None
    assert info.snappy is True
    assert isinstance(val, dict)
    assert val["bootData"]["team_id"] == "T1"


def test_unwrap_plain_and_snappy() -> None:
    inner = {"ok": True}
    v8 = V8Serializer().dumps(inner)
    blink = wrap_blink_v21(v8)
    assert unwrap(blink)["ok"] is True
    assert unwrap(wrap_idb_snappy(blink))["ok"] is True


def test_unwrap_js_null_is_success() -> None:
    """Decoded JavaScript null (Python None) must not raise ValueError."""
    blink = wrap_blink_v21(V8Serializer().dumps(None))
    assert unwrap(blink) is None
    info, val = decode_blob_bytes(blink)
    assert info.error is None
    assert val is None


def test_parse_blob_ref_varints() -> None:
    # ff 11 01 80 01 07 → size 128, index 7 (not little-endian uint64)
    raw = bytes.fromhex("ff1101800107")
    size, index = parse_blob_ref(raw)
    assert size == 128
    assert index == 7


def test_unwrap_blob_ref() -> None:
    inner = {"x": 2}
    blob_bytes = wrap_idb_snappy(wrap_blink_v21(V8Serializer().dumps(inner)))
    ref = _blob_ref(size=len(blob_bytes), index=7)

    def lookup(n: int) -> bytes | None:
        return blob_bytes if n == 7 else None

    assert unwrap(ref, lookup)["x"] == 2


def test_unwrap_blob_ref_missing() -> None:
    ref = _blob_ref(size=1, index=1)
    with pytest.raises(FileNotFoundError):
        unwrap(ref, lambda n: None)


def test_v8_version_17_relabel() -> None:
    """Wire versions 16/17/18 are rewritten to 15 before ccl deserialize."""
    inner = {"ok": True, "n": 3}
    for wire in (16, 17, 18):
        v8 = bytearray(V8Serializer().dumps(inner))
        v8[1] = wire
        assert deserialize_v8(bytes(v8))["ok"] is True
        assert unwrap(wrap_blink_v21(bytes(v8)))["ok"] is True


def test_blink_v8_at_non15_offset() -> None:
    """Blink envelope with V8 past the classic offset-15 layout still decodes."""
    inner = {"messages": {"C1": {"1.0": {"ts": "1.0", "text": "hi"}}}}
    v8 = V8Serializer().dumps(inner)
    blob = wrap_blink_v8_at_offset(v8, offset=24)
    off, blink_ver, _ = locate_v8_offset(blob)
    assert blink_ver == 0x15
    assert off == 24
    info, val = decode_blob_bytes(blob)
    assert info.error is None
    assert info.v8_offset == 24
    assert val["messages"]["C1"]["1.0"]["text"] == "hi"


def test_misleading_offset15_recovers_trailing_v8() -> None:
    """Synthetic failing-shaped historical record recovers via alternate offsets.

    Classic single-offset decoder would ValueError on the junk @15 header; the
    multi-candidate path finds the real V8 payload. Uses fixture_gen only —
    no real Slack IDB bytes.
    """
    inner = {"bootData": {"team_id": "T1"}, "messages": {}}
    v8 = V8Serializer().dumps(inner)
    blob = wrap_blink_misleading_then_v8(v8, real_offset=48)
    # Primary classic offset is present but not the successful one.
    off, _, _ = locate_v8_offset(blob)
    assert off == 15
    info, val = decode_blob_bytes(blob)
    assert info.error is None
    assert info.v8_offset == 48
    assert val["bootData"]["team_id"] == "T1"
    assert unwrap(blob)["bootData"]["team_id"] == "T1"
