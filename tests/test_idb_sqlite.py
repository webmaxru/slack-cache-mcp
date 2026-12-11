"""SQLite IndexedDB backend: identifier quoting + bounded scan."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from slack_cache_mcp.desktop.chromium.idb_sqlite import SqliteIdbBackend, _quote_ident


def test_quote_ident_escapes_quotes() -> None:
    assert _quote_ident("plain") == '"plain"'
    assert _quote_ident('a"b') == '"a""b"'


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
    """object_store_id is store-scoped; must not win over a real key column (#29 R6)."""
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
    keys = sorted(r.key for r in backend.iter_records() if r.store == "msgs")
    assert keys == ["rec-a", "rec-b"]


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
    keys = sorted(r.key for r in backend.iter_records() if r.store == "msgs")
    assert keys == ["10", "11"]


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
    keys = sorted(r.key for r in backend.iter_records() if r.store == "comp")
    assert len(keys) == 2
    assert keys[0] != keys[1]
    assert keys == ['["a","b|c"]', '["a|b","c"]']
