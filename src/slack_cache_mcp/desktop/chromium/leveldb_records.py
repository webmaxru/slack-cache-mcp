"""Harvest live + deleted LevelDB records (historical IDB values).

Uses vendored ccl RawLevelDb. Always operate on a mirror copy (skip LOCK).
"""

from __future__ import annotations

import contextlib
import io
from bisect import bisect_left
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import slack_cache_mcp._vendor  # noqa: F401
from ccl_chromium_reader import ccl_chromium_indexeddb as ccl_idb
from ccl_chromium_reader.storage_formats.ccl_leveldb import KeyState, RawLevelDb

from slack_cache_mcp.desktop.chromium.idb_values import unwrap


@dataclass(frozen=True)
class RawLevelRecord:
    user_key: bytes
    value: bytes
    seq: int
    state: str  # live | deleted | unknown
    origin_file: str
    db_id: int | None = None
    store_id: int | None = None
    database_name: str | None = None
    store_name: str | None = None
    decoded_key: str | None = None


def _state_name(state: KeyState) -> str:
    if state == KeyState.Live:
        return "live"
    if state == KeyState.Deleted:
        return "deleted"
    return "unknown"


def iter_raw_records(leveldb_dir: Path) -> Iterator[RawLevelRecord]:
    """Yield raw LevelDB records including deleted; dedupe by (user_key, seq)."""
    leveldb_dir = Path(leveldb_dir)
    if not leveldb_dir.is_dir():
        return
    seen: set[tuple[bytes, int]] = set()
    try:
        db = RawLevelDb(leveldb_dir)
    except Exception:  # noqa: BLE001 — torn/stub fixtures
        return
    try:
        for rec in db.iterate_records_raw():
            uk = bytes(rec.user_key)
            key = (uk, int(rec.seq))
            if key in seen:
                continue
            seen.add(key)
            yield RawLevelRecord(
                user_key=uk,
                value=bytes(rec.value) if rec.value is not None else b"",
                seq=int(rec.seq),
                state=_state_name(rec.state),
                origin_file=str(rec.origin_file),
            )
    except Exception:  # noqa: BLE001 — tolerate CRC/torn tails
        return
    finally:
        with contextlib.suppress(Exception):
            db.close()


def decode_record_value(
    value: bytes,
    *,
    blob_lookup: Any | None = None,
) -> tuple[Any | None, str | None]:
    """Unwrap an IDB value; return (obj, error)."""
    if not value:
        return None, "empty"
    try:
        return unwrap(value, blob_lookup), None
    except Exception as exc:  # noqa: BLE001
        return None, f"{type(exc).__name__}: {exc}"


def _parse_chromium_idb_metadata(
    raw_records: list[RawLevelRecord],
) -> tuple[
    dict[int, str],
    dict[tuple[int, int], str],
    dict[tuple[int, int, bytes], list[tuple[int, dict[int, int]]]],
    dict[tuple[int, int, bytes], list[int]],
    dict[tuple[int, int, bytes], int],
]:
    """Extract database names, object store names, external blob maps, and tombstones."""
    # Global metadata: key prefix 00 00 00 00 c9 -> db_id
    db_name_recs: dict[bytes, RawLevelRecord] = {}
    store_meta_recs: dict[tuple[int, int], RawLevelRecord] = {}
    ext_recs: list[tuple[int, int, bytes, int, bytes]] = []
    data_seqs_raw: dict[tuple[int, int, bytes], set[int]] = {}
    deleted_at_seq: dict[tuple[int, int, bytes], int] = {}

    for r in raw_records:
        if r.user_key.startswith(b"\x00\x00\x00\x00\xc9") and r.state == "live":
            prev = db_name_recs.get(r.user_key)
            if prev is None or prev.seq < r.seq:
                db_name_recs[r.user_key] = r
            continue
        try:
            db_id, store_id, index_id, prefix_len = ccl_idb.IndexedDb.read_prefix(
                io.BytesIO(r.user_key)
            )
        except Exception:  # noqa: BLE001
            continue
        tail = r.user_key[prefix_len:]
        if db_id >= 1 and store_id == 0 and index_id == 0 and r.state == "live":
            if len(tail) >= 2 and tail[0] == 50:
                parsed = ccl_idb._le_varint_from_bytes(tail[1:])  # noqa: SLF001
                if parsed is not None:
                    obj_store_id, var_raw = parsed
                    meta_off = 1 + len(var_raw)
                    if meta_off < len(tail) and tail[meta_off] == 0:
                        k_meta = (db_id, obj_store_id)
                        prev = store_meta_recs.get(k_meta)
                        if prev is None or prev.seq < r.seq:
                            store_meta_recs[k_meta] = r
        elif db_id >= 1 and store_id >= 1 and index_id == 3 and r.value:
            ext_recs.append((db_id, store_id, tail, r.seq, r.value))
        elif db_id >= 1 and store_id >= 1 and index_id == 1:
            if r.value:
                data_seqs_raw.setdefault((db_id, store_id, tail), set()).add(r.seq)
            if r.state == "deleted":
                k_del = (db_id, store_id, tail)
                prev_del = deleted_at_seq.get(k_del)
                if prev_del is None or r.seq > prev_del:
                    deleted_at_seq[k_del] = r.seq

    db_names: dict[int, str] = {}
    for rec in db_name_recs.values():
        try:
            with io.BytesIO(rec.user_key[5:]) as buff:
                origin_len = ccl_idb.read_le_varint(buff)
                if origin_len is None:
                    continue
                buff.read(origin_len * 2)
                db_len = ccl_idb.read_le_varint(buff)
                if db_len is None:
                    continue
                db_name = buff.read(db_len * 2).decode("utf-16-be", errors="replace")
            db_id = ccl_idb.decode_truncated_int(rec.value)
            db_names[db_id] = db_name
        except Exception:  # noqa: BLE001
            continue

    store_names: dict[tuple[int, int], str] = {}
    for (db_id, obj_store_id), rec in store_meta_recs.items():
        with contextlib.suppress(Exception):
            store_names[(db_id, obj_store_id)] = rec.value.decode("utf-16-be", errors="replace")

    ext_revs: dict[tuple[int, int, bytes], list[tuple[int, dict[int, int]]]] = {}
    ext_recs.sort(key=lambda item: item[3])
    for db_id, store_id, raw_key, seq, val_bytes in ext_recs:
        with contextlib.suppress(Exception):
            buff = io.BytesIO(val_bytes)
            idx = 0
            mapping: dict[int, int] = {}
            while buff.tell() < len(val_bytes):
                info = ccl_idb.IndexedDBExternalObject.from_stream(buff)
                if info.blob_number is not None:
                    mapping[idx] = int(info.blob_number)
                idx += 1
            if mapping:
                ext_revs.setdefault((db_id, store_id, raw_key), []).append((seq, mapping))

    data_seqs = {k: sorted(v) for k, v in data_seqs_raw.items()}
    return db_names, store_names, ext_revs, data_seqs, deleted_at_seq


def _resolve_ext_blob_number(
    ext_revs: dict[tuple[int, int, bytes], list[tuple[int, dict[int, int]]]],
    data_seqs: dict[tuple[int, int, bytes], list[int]],
    *,
    db_id: int,
    store_id: int,
    raw_key: bytes,
    data_seq: int,
    ext_idx: int,
) -> int | None:
    """Resolve the external blob number for the ObjectStoreData revision at ``data_seq``.

    Chromium's IndexedDB WriteBatch writes ObjectStoreData (index_id=1) before
    BlobEntryKey (index_id=3), so each data revision's blob metadata sits in
    ``[data_seq, next_data_seq)``. Never infer backward ordering from partial
    compacted histories; leave ambiguous associations unresolved.
    """
    revs = ext_revs.get((db_id, store_id, raw_key))
    if not revs:
        return None
    d_list = data_seqs.get((db_id, store_id, raw_key)) or [data_seq]
    pos = bisect_left(d_list, data_seq)
    next_d = d_list[pos + 1] if pos + 1 < len(d_list) else None

    in_win = [
        mapping
        for seq, mapping in revs
        if seq >= data_seq and (next_d is None or seq < next_d) and ext_idx in mapping
    ]
    if in_win:
        return in_win[0][ext_idx]
    return None


def _decode_idb_key_str(raw_key: bytes) -> str:
    if not raw_key:
        return ""
    try:
        parsed = ccl_idb.IdbKey(raw_key)
        val = parsed.value
        if isinstance(val, str):
            return val
        if isinstance(val, (bytes, bytearray)):
            return bytes(val).decode("utf-8", errors="replace")
        return str(val)
    except Exception:  # noqa: BLE001
        return raw_key.decode("utf-8", errors="replace")


def _strip_idb_value_version(value: bytes) -> bytes:
    """Strip Chromium ObjectStoreData LE-varint value_version prefix."""
    if not value:
        return b""
    parsed = ccl_idb._le_varint_from_bytes(value)  # noqa: SLF001
    if parsed is None:
        return value
    _ver, raw_varint = parsed
    return value[len(raw_varint) :]


def _read_chromium_blob_file(
    blob_root: Path,
    *,
    db_id: int,
    blob_number: int,
) -> bytes | None:
    p = blob_root / f"{db_id:x}" / f"{blob_number >> 8:02x}" / f"{blob_number:x}"
    if p.is_file():
        try:
            return p.read_bytes()
        except OSError:
            return None
    return None


def harvest_leveldb_dir(
    leveldb_dir: Path,
    *,
    blob_lookup: Callable[[int], bytes | None] | None = None,
    blob_root: Path | None = None,
    include_deleted: bool = True,
) -> list[tuple[RawLevelRecord, Any | None, str | None]]:
    """Return [(raw, decoded_or_None, error_or_None), ...]."""
    raw_records = list(iter_raw_records(leveldb_dir))
    is_chromium_idb = leveldb_dir.name.endswith(".indexeddb.leveldb") or any(
        r.user_key.startswith(b"\x00\x00\x00\x00") for r in raw_records
    )
    out: list[tuple[RawLevelRecord, Any | None, str | None]] = []

    if not is_chromium_idb:
        for raw in raw_records:
            if not include_deleted and raw.state == "deleted":
                continue
            if raw.state == "deleted" and not raw.value:
                out.append((raw, None, "deleted_no_value"))
                continue
            val, err = decode_record_value(raw.value, blob_lookup=blob_lookup)
            out.append((raw, val, err))
        return out

    db_names, store_names, ext_revs, data_seqs, deleted_at_seq = _parse_chromium_idb_metadata(
        raw_records
    )
    for raw in raw_records:
        try:
            db_id, store_id, index_id, prefix_len = ccl_idb.IndexedDb.read_prefix(
                io.BytesIO(raw.user_key)
            )
        except Exception:  # noqa: BLE001
            continue
        # Decode only ObjectStoreData entries (db_id >= 1, store_id >= 1, index_id == 1);
        # skip metadata (db_id == 0 / store_id == 0), blob tables (index_id == 3), and indexes.
        if db_id < 1 or store_id < 1 or index_id != 1:
            continue
        raw_key = raw.user_key[prefix_len:]
        max_data_seq = data_seqs.get((db_id, store_id, raw_key), [-1])[-1]
        is_deleted_key = (
            raw.state == "deleted"
            or deleted_at_seq.get((db_id, store_id, raw_key), -1) > raw.seq
            or max_data_seq > raw.seq
        )
        if not include_deleted and is_deleted_key:
            continue
        annotated = replace(
            raw,
            db_id=db_id,
            store_id=store_id,
            database_name=db_names.get(db_id),
            store_name=store_names.get((db_id, store_id)),
            decoded_key=_decode_idb_key_str(raw_key),
            state="deleted" if is_deleted_key else raw.state,
        )
        if raw.state == "deleted" and not annotated.value:
            out.append((annotated, None, "deleted_no_value"))
            continue

        payload = _strip_idb_value_version(annotated.value)
        if not payload:
            out.append(
                (
                    annotated,
                    None,
                    "deleted_no_value" if raw.state == "deleted" else "empty",
                )
            )
            continue

        def _rec_blob_lookup(
            ext_idx: int,
            *,
            _db_id: int = db_id,
            _store_id: int = store_id,
            _raw_key: bytes = raw_key,
            _data_seq: int = raw.seq,
        ) -> bytes | None:
            blob_number = _resolve_ext_blob_number(
                ext_revs,
                data_seqs,
                db_id=_db_id,
                store_id=_store_id,
                raw_key=_raw_key,
                data_seq=_data_seq,
                ext_idx=int(ext_idx),
            )
            if blob_root is not None:
                if blob_number is None:
                    return None
                return _read_chromium_blob_file(
                    blob_root, db_id=_db_id, blob_number=blob_number
                )
            if blob_lookup is not None:
                if blob_number is not None:
                    return blob_lookup(blob_number)
                return blob_lookup(ext_idx)
            return None

        val, err = decode_record_value(payload, blob_lookup=_rec_blob_lookup)
        if err is not None and annotated.value[:1] == b"\xff":
            # Fallback if a synthetic fixture wrote IDBValueWrapper without value_version prefix.
            val2, err2 = decode_record_value(annotated.value, blob_lookup=_rec_blob_lookup)
            if err2 is None:
                val, err = val2, None
        if err is not None and is_deleted_key and (
            err.startswith("FileNotFoundError:")
            or "blob_ref requires blob_lookup" in err
        ):
            err = "deleted_blob_missing"
        out.append((annotated, val, err))
    return out
