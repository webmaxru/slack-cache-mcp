"""SQLite IndexedDB backend: identifier quoting + bounded scan."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from slack_cache_mcp.desktop.chromium.idb_sqlite import (
    SqliteIdbBackend,
    _encode_idb_record_key,
    _quote_ident,
)


def test_quote_ident_escapes_quotes() -> None:
    assert _quote_ident("plain") == '"plain"'
    assert _quote_ident('a"b') == '"a""b"'


def test_encode_idb_record_key_preserves_types_and_blobs() -> None:
    """Typed encoding distinguishes int/text and accepts BLOB parts (#29 R10)."""
    assert _encode_idb_record_key([1]) != _encode_idb_record_key(["1"])
    assert _encode_idb_record_key([b"\x00\xff"]) == '[{"t":"b","v":"AP8="}]'
    left = _encode_idb_record_key(["a|b", "c"])
    right = _encode_idb_record_key(["a", "b|c"])
    assert left != right


def test_scan_quoted_table_and_limit(tmp_path: Path) -> None:
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    # Weird table name that must be quoted
    conn.execute('CREATE TABLE "odd name"(key TEXT, value BLOB)')
    conn.execute(
        'INSERT INTO "odd name"(key, value) VALUES (?, ?)',
        ("k1", b"not-a-v8-payload"),
    )
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    recs = list(backend.iter_records())
    assert any(r.store == "odd name" for r in recs)
    # unwrap will fail on garbage bytes — error recorded, no crash
    odd = [r for r in recs if r.store == "odd name"][0]
    assert odd.error is not None or odd.value is None


def test_scan_prefers_key_over_object_store_id(tmp_path: Path) -> None:
    """object_store_id alone is not a key; key/key_data still wins without PK (#29)."""
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    # object_store_id listed first so a naive "first matching col" would pick it.
    conn.execute(
        "CREATE TABLE msgs(object_store_id INTEGER, key TEXT, value BLOB)"
    )
    conn.execute(
        "INSERT INTO msgs(object_store_id, key, value) VALUES (?, ?, ?)",
        (1, "rec-a", b"garbage-a"),
    )
    conn.execute(
        "INSERT INTO msgs(object_store_id, key, value) VALUES (?, ?, ?)",
        (1, "rec-b", b"garbage-b"),
    )
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    rows = sorted(
        (r for r in backend.iter_records() if r.store == "msgs"),
        key=lambda r: r.key,
    )
    assert [r.key for r in rows] == ["rec-a", "rec-b"]
    assert [r.identity_key for r in rows] == [
        _encode_idb_record_key(["rec-a"]),
        _encode_idb_record_key(["rec-b"]),
    ]


def test_scan_preserves_logical_syncer_key_for_canvas(tmp_path: Path) -> None:
    """Canvas syncer.* filter needs the raw logical key, not typed JSON (#29 R11)."""
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute("CREATE TABLE docs(key TEXT PRIMARY KEY, value BLOB)")
    conn.execute(
        "INSERT INTO docs(key, value) VALUES (?, ?)",
        ("syncer.Document/D123", b"garbage"),
    )
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    rows = [r for r in backend.iter_records() if r.store == "docs"]
    assert len(rows) == 1
    assert rows[0].key == "syncer.Document/D123"
    assert rows[0].key.startswith("syncer.")
    assert rows[0].identity_key == _encode_idb_record_key(["syncer.Document/D123"])


def test_scan_empty_key_when_only_object_store_id(tmp_path: Path) -> None:
    """No durable key → empty key (payload-scoped slots); still harvests (#29 R9)."""
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute("CREATE TABLE blobs(object_store_id INTEGER, value BLOB)")
    conn.execute(
        "INSERT INTO blobs(object_store_id, value) VALUES (?, ?)",
        (7, b"garbage"),
    )
    conn.execute(
        "INSERT INTO blobs(object_store_id, value) VALUES (?, ?)",
        (7, b"garbage-2"),
    )
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    rows = [r for r in backend.iter_records() if r.store == "blobs"]
    assert len(rows) == 2
    assert all(r.key == "" for r in rows)
    assert all(r.identity_key is None for r in rows)


def test_record_identity_key_empty_does_not_fall_back_to_logical() -> None:
    """Explicit empty identity_key must not use canvas logical key (#29 R14)."""
    from slack_cache_mcp.desktop.chromium.idb_backend import IdbRecord
    from slack_cache_mcp.pipeline import _record_identity_key

    rec = IdbRecord(
        database="canvas",
        store="docs",
        key="syncer.Document/D123",
        value=None,
        seq=None,
        state="live",
        source="idb.sqlite",
        identity_key="",
    )
    assert _record_identity_key(rec) == ""


def test_scan_uses_integer_primary_key_not_object_store_id(tmp_path: Path) -> None:
    """Declared INTEGER PRIMARY KEY is durable; object_store_id is ignored (#29 R9)."""
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE msgs(id INTEGER PRIMARY KEY, object_store_id INTEGER, value BLOB)"
    )
    conn.execute(
        "INSERT INTO msgs(id, object_store_id, value) VALUES (?, ?, ?)",
        (10, 1, b"garbage-a"),
    )
    conn.execute(
        "INSERT INTO msgs(id, object_store_id, value) VALUES (?, ?, ?)",
        (11, 1, b"garbage-b"),
    )
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    rows = sorted(
        (r for r in backend.iter_records() if r.store == "msgs"),
        key=lambda r: r.key,
    )
    assert [r.key for r in rows] == ["10", "11"]
    assert [r.identity_key for r in rows] == [
        _encode_idb_record_key([10]),
        _encode_idb_record_key([11]),
    ]


def test_scan_full_composite_pk_includes_object_store_id(tmp_path: Path) -> None:
    """PRIMARY KEY(object_store_id, key) must keep both columns (#29 R10)."""
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE msgs("
        "object_store_id INTEGER, key TEXT, value BLOB, "
        "PRIMARY KEY(object_store_id, key))"
    )
    conn.execute(
        "INSERT INTO msgs(object_store_id, key, value) VALUES (?, ?, ?)",
        (1, "same", b"garbage-a"),
    )
    conn.execute(
        "INSERT INTO msgs(object_store_id, key, value) VALUES (?, ?, ?)",
        (2, "same", b"garbage-b"),
    )
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    rows = sorted(
        (r for r in backend.iter_records() if r.store == "msgs"),
        key=lambda r: r.identity_key or "",
    )
    assert [r.identity_key for r in rows] == [
        _encode_idb_record_key([1, "same"]),
        _encode_idb_record_key([2, "same"]),
    ]
    # Logical key stays the key column (canvas syncer.*) even in composite PK.
    assert [r.key for r in rows] == ["same", "same"]


def test_scan_composite_pk_preserves_syncer_logical_key(tmp_path: Path) -> None:
    """Composite PK must not hide syncer.* in the logical key (#29 R12)."""
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE docs("
        "object_store_id INTEGER, key TEXT, value BLOB, "
        "PRIMARY KEY(object_store_id, key))"
    )
    conn.execute(
        "INSERT INTO docs(object_store_id, key, value) VALUES (?, ?, ?)",
        (1, "syncer.Document/D123", b"garbage"),
    )
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    rows = [r for r in backend.iter_records() if r.store == "docs"]
    assert len(rows) == 1
    assert rows[0].key == "syncer.Document/D123"
    assert rows[0].key.startswith("syncer.")
    assert rows[0].identity_key == _encode_idb_record_key(
        [1, "syncer.Document/D123"]
    )


def test_scan_null_key_treated_as_keyless(tmp_path: Path) -> None:
    """NULL-only keys are ambiguous — empty key, no identity_key (#29 R12)."""
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute("CREATE TABLE soft(key TEXT, value BLOB)")
    conn.execute("INSERT INTO soft(key, value) VALUES (?, ?)", (None, b"garbage-a"))
    conn.execute("INSERT INTO soft(key, value) VALUES (?, ?)", (None, b"garbage-b"))
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    rows = [r for r in backend.iter_records() if r.store == "soft"]
    assert len(rows) == 2
    assert all(r.key == "" for r in rows)
    assert all(r.identity_key == "" for r in rows)  # explicit keyless, not None


def test_scan_surrogate_pk_still_exposes_logical_key(tmp_path: Path) -> None:
    """id INTEGER PK + separate key TEXT keeps syncer.* logical (#29 R13)."""
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE docs(id INTEGER PRIMARY KEY, key TEXT, value BLOB)"
    )
    conn.execute(
        "INSERT INTO docs(id, key, value) VALUES (?, ?, ?)",
        (1, "syncer.Document/D123", b"garbage"),
    )
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    rows = [r for r in backend.iter_records() if r.store == "docs"]
    assert len(rows) == 1
    assert rows[0].key == "syncer.Document/D123"
    assert rows[0].identity_key == _encode_idb_record_key([1])


def test_scan_partial_null_composite_pk_is_keyless_identity(tmp_path: Path) -> None:
    """Any NULL in a composite PK → empty identity_key (#29 R13/R14)."""
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE msgs("
        "object_store_id INTEGER, key TEXT, value BLOB, "
        "PRIMARY KEY(object_store_id, key))"
    )
    conn.execute(
        "INSERT INTO msgs(object_store_id, key, value) VALUES (?, ?, ?)",
        (None, "syncer.Document/D123", b"garbage-a"),
    )
    conn.execute(
        "INSERT INTO msgs(object_store_id, key, value) VALUES (?, ?, ?)",
        (None, "syncer.Document/D123", b"garbage-b"),
    )
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    rows = [r for r in backend.iter_records() if r.store == "msgs"]
    assert len(rows) == 2
    assert all(r.key == "syncer.Document/D123" for r in rows)
    assert all(r.identity_key == "" for r in rows)
    from slack_cache_mcp.pipeline import _record_identity_key

    assert all(_record_identity_key(r) == "" for r in rows)


def test_scan_without_rowid_falls_back_to_values(tmp_path: Path) -> None:
    """WITHOUT ROWID tables still yield values (no silent drop) (#29 R9)."""
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE wr(k TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID"
    )
    conn.execute("INSERT INTO wr(k, value) VALUES (?, ?)", ("a", b"garbage"))
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    rows = [r for r in backend.iter_records() if r.store == "wr"]
    assert len(rows) == 1
    assert rows[0].key == "a"
    assert rows[0].identity_key == _encode_idb_record_key(["a"])


def test_scan_composite_pk_encoding_unambiguous(tmp_path: Path) -> None:
    """Composite PK components must not collide via naive join (#29 R10)."""
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE comp(a TEXT, b TEXT, value BLOB, PRIMARY KEY(a, b))"
    )
    conn.execute(
        "INSERT INTO comp(a, b, value) VALUES (?, ?, ?)",
        ("a|b", "c", b"garbage-1"),
    )
    conn.execute(
        "INSERT INTO comp(a, b, value) VALUES (?, ?, ?)",
        ("a", "b|c", b"garbage-2"),
    )
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    keys = sorted(
        r.identity_key for r in backend.iter_records() if r.store == "comp"
    )
    assert len(keys) == 2
    assert keys[0] != keys[1]
    assert keys == [
        _encode_idb_record_key(["a", "b|c"]),
        _encode_idb_record_key(["a|b", "c"]),
    ]


def test_scan_blob_composite_pk_does_not_abort(tmp_path: Path) -> None:
    """BLOB PK parts encode without aborting the harvest (#29 R10)."""
    mirror = tmp_path / "mirror"
    idb = mirror / "IndexedDB"
    idb.mkdir(parents=True)
    db_path = idb / "synth.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE blobpk(a BLOB, b TEXT, value BLOB, PRIMARY KEY(a, b))"
    )
    conn.execute(
        "INSERT INTO blobpk(a, b, value) VALUES (?, ?, ?)",
        (b"\x01\x02", "x", b"garbage"),
    )
    conn.commit()
    conn.close()

    backend = SqliteIdbBackend(mirror)
    rows = [r for r in backend.iter_records() if r.store == "blobpk"]
    assert len(rows) == 1
    assert rows[0].identity_key == _encode_idb_record_key([b"\x01\x02", "x"])
    assert rows[0].error is None or "key-encode" not in (rows[0].error or "")
