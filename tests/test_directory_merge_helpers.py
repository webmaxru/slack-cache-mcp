"""Characterization tests for shared directory field-merge helpers (opt pass)."""

from __future__ import annotations

import json
from pathlib import Path

from slack_cache_mcp.store.sqlite.repo import (
    _REPAIR_HLC_KEY,
    _UNKNOWN_FIELD_HLC,
    _directory_apply_repair_hlc,
    _directory_row_wins,
    _directory_seed_field_hlcs,
    _directory_take_field,
    _loads_dict,
)


def test_directory_seed_skips_nulls_and_applies_repair() -> None:
    seeded = _directory_seed_field_hlcs(
        (("name", "general"), ("topic", None), ("purpose", "hi")),
        hlc="10-0-dev1",
        incoming_field_hlcs={_REPAIR_HLC_KEY: "9-0-dev1", "purpose": "8-0-dev1"},
        fill_nulls_only=False,
    )
    # name has no incoming clock → unknown when peer clocks provided
    assert seeded["name"] == _UNKNOWN_FIELD_HLC
    assert "topic" not in seeded
    assert seeded["purpose"] == "8-0-dev1"
    assert seeded[_REPAIR_HLC_KEY] == "9-0-dev1"


def test_directory_seed_local_write_uses_row_hlc() -> None:
    seeded = _directory_seed_field_hlcs(
        (("name", "general"),),
        hlc="10-0-dev1",
        incoming_field_hlcs=None,
        fill_nulls_only=False,
    )
    assert seeded == {"name": "10-0-dev1"}


def test_directory_take_fill_nulls_only() -> None:
    clocks: dict[str, str] = {"name": "1-0-a"}
    assert (
        _directory_take_field(
            clocks,
            "name",
            "old",
            "new",
            hlc="2-0-a",
            incoming_field_hlcs=None,
            force_fields=False,
            effective_fill_nulls=True,
        )
        == "old"
    )
    assert (
        _directory_take_field(
            clocks,
            "topic",
            None,
            "hello",
            hlc="2-0-a",
            incoming_field_hlcs=None,
            force_fields=False,
            effective_fill_nulls=True,
        )
        == "hello"
    )
    assert clocks["topic"] == _UNKNOWN_FIELD_HLC


def test_directory_take_force_fields_respects_field_clock() -> None:
    clocks = {"name": "5-0-a"}
    kept = _directory_take_field(
        clocks,
        "name",
        "kept",
        "incoming",
        hlc="9-0-b",
        incoming_field_hlcs={"name": "4-0-b"},  # older than stored
        force_fields=True,
        effective_fill_nulls=False,
    )
    assert kept == "kept"
    assert clocks["name"] == "5-0-a"


def test_directory_row_wins_and_repair() -> None:
    assert _directory_row_wins(
        hlc="2-0-a", existing_updated_hlc="1-0-a", effective_fill_nulls=False
    )
    assert not _directory_row_wins(
        hlc="2-0-a", existing_updated_hlc="1-0-a", effective_fill_nulls=True
    )
    clocks: dict[str, str] = {}
    _directory_apply_repair_hlc(
        clocks,
        force_fields=True,
        effective_fill_nulls=False,
        incoming_field_hlcs={_REPAIR_HLC_KEY: "3-0-a"},
    )
    assert clocks[_REPAIR_HLC_KEY] == "3-0-a"


def test_loads_dict_tolerant() -> None:
    assert _loads_dict(None) == {}
    assert _loads_dict("not-json") == {}
    assert _loads_dict("[1]") == {}
    assert _loads_dict('{"a":1}') == {"a": 1}
    # Empty object is valid — distinguish from parse failure via default=None.
    assert _loads_dict("{}") == {}
    assert _loads_dict("{}", default=None) == {}
    assert _loads_dict(None, default=None) is None
    assert _loads_dict("not-json", default=None) is None
    assert _loads_dict("[1]", default=None) is None


def test_delete_incomplete_outbox_closes_noop_txn(tmp_path: Path) -> None:
    """No-op scrub must not leave a write txn open (R2 #1)."""
    from slack_cache_mcp.store.sqlite.repo import SqliteRepository

    repo = SqliteRepository(tmp_path / "noop_txn.db")
    assert not repo._conn.in_transaction  # noqa: SLF001
    assert repo.delete_incomplete_local_message_outbox("dev1") == 0
    assert not repo._conn.in_transaction  # noqa: SLF001
    # Subsequent writer must succeed.
    repo._conn.execute("BEGIN IMMEDIATE")  # noqa: SLF001
    repo._conn.rollback()  # noqa: SLF001
    repo.close()


def test_backfill_alias_prefetch_name_order(tmp_path: Path) -> None:
    """Bulk alias prefetch must export name order, not insertion order (R2 #2)."""
    from slack_cache_mcp.domain.models import Channel, Workspace
    from slack_cache_mcp.store.sqlite.repo import SqliteRepository

    repo = SqliteRepository(tmp_path / "alias_order.db")
    repo.upsert_workspace(
        Workspace(
            workspace_key="W1",
            team_id="T1",
            enterprise_id=None,
            name="n",
            domain=None,
            self_user_id=None,
            self_is_guest=False,
            raw={},
        ),
        "1-0-dev1",
        "2026-01-01T00:00:00Z",
        device_id="dev1",
        write_change_log=False,
    )
    repo.upsert_channel(
        Channel(
            channel_id="C1",
            workspace_key="W1",
            context_team_id=None,
            name="zeta",
            kind="public",
            is_ext_shared=False,
            is_archived=False,
            is_member=True,
            topic=None,
            purpose=None,
            im_user_id=None,
            raw={},
        ),
        "1-0-dev1",
        "2026-01-01T00:00:00Z",
        device_id="dev1",
        write_change_log=False,
    )
    # Insert aliases out of name order (zeta then alpha).
    repo._conn.execute(  # noqa: SLF001
        "INSERT OR IGNORE INTO channel_aliases(channel_id, name, first_seen) VALUES (?,?,?)",
        ("C1", "zeta", "2026-01-01T00:00:00Z"),
    )
    repo._conn.execute(  # noqa: SLF001
        "INSERT OR IGNORE INTO channel_aliases(channel_id, name, first_seen) VALUES (?,?,?)",
        ("C1", "alpha", "2026-01-02T00:00:00Z"),
    )
    repo._conn.commit()  # noqa: SLF001
    # Clear any prior channel outbox so backfill emits.
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM change_log WHERE device_id=? AND entity='channel'",
        ("dev1",),
    )
    repo._conn.commit()  # noqa: SLF001
    counts = repo.backfill_outbox(device_id="dev1", hlc="2-0-dev1")
    assert counts["channels"] >= 1
    tip = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE device_id=? AND entity='channel' AND entity_key='C1'
        ORDER BY seq DESC LIMIT 1
        """,
        ("dev1",),
    ).fetchone()
    assert tip is not None
    payload = json.loads(tip["payload_json"])
    assert payload["aliases"] == ["alpha", "zeta"]
    assert [a["name"] for a in payload["alias_records"]] == ["alpha", "zeta"]
    repo.close()


def test_delete_incomplete_outbox_preserves_malformed_and_non_objects(
    tmp_path: Path,
) -> None:
    """SQL scrub must not abort on bad JSON or delete arrays/scalars (R1 #1)."""
    from slack_cache_mcp.store.sqlite.repo import SqliteRepository

    repo = SqliteRepository(tmp_path / "incomplete.db")
    # Stub missing fields → deleted; malformed / non-object → kept.
    for key, payload in (
        ("C1|1.0|stub", '{"channel_id":"C1"}'),
        ("C1|1.0|bad", "{not-json"),
        ("C1|1.0|arr", "[1,2]"),
        (
            "C1|1.0|full",
            json.dumps(
                {
                    "channel_id": "C1",
                    "ts": "1.0",
                    "text": "",
                    "raw": {},
                    "workspace_key": "W1",
                    "content_sha256": "full",
                }
            ),
        ),
    ):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO change_log(
              hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
            ) VALUES (?,?,?,?,?,?,?)
            """,
            ("1-0-dev1", "dev1", "message_version", key, "upsert", payload, key),
        )
    repo._conn.commit()  # noqa: SLF001
    deleted = repo.delete_incomplete_local_message_outbox("dev1")
    assert deleted == 1
    keys = {
        r["entity_key"]
        for r in repo._conn.execute(  # noqa: SLF001
            "SELECT entity_key FROM change_log WHERE entity='message_version'"
        )
    }
    assert keys == {"C1|1.0|bad", "C1|1.0|arr", "C1|1.0|full"}
    repo.close()


def test_empty_raw_file_enrichment_folds(tmp_path: Path) -> None:
    """Valid ``{}`` must fold into a filed enrichment (R1 #3)."""
    from slack_cache_mcp.domain.models import Channel, MessageObservation, Workspace
    from slack_cache_mcp.ingest.hashing import content_sha256
    from slack_cache_mcp.store.sqlite.repo import SqliteRepository

    repo = SqliteRepository(tmp_path / "empty_fold.db")
    repo.upsert_device("dev1", "test")
    repo.upsert_source("src1", "dev1", "desktop", "/tmp/x", None)
    repo.begin_snapshot("snap1", "src1", "test")
    repo.upsert_workspace(
        Workspace(
            workspace_key="W1",
            team_id="T1",
            enterprise_id=None,
            name="n",
            domain=None,
            self_user_id=None,
            self_is_guest=False,
            raw={},
        ),
        "1-0-dev1",
        "2026-01-01T00:00:00Z",
        device_id="dev1",
    )
    repo.upsert_channel(
        Channel(
            channel_id="C1",
            workspace_key="W1",
            context_team_id=None,
            name="c",
            kind="public",
            is_ext_shared=False,
            is_archived=False,
            is_member=True,
            topic=None,
            purpose=None,
            im_user_id=None,
            raw={},
        ),
        "1-0-dev1",
        "2026-01-01T00:00:00Z",
        device_id="dev1",
    )
    repo.finish_snapshot(
        "snap1",
        files_copied=0,
        bytes_copied=0,
        states_decoded=1,
        decode_errors=0,
        stats_json="{}",
    )
    empty_raw: dict = {}
    filed_raw = {"files": [{"id": "F1"}]}
    empty = MessageObservation(
        channel_id="C1",
        ts="1794000000.000100",
        workspace_key="W1",
        user_id=None,
        thread_ts=None,
        subtype=None,
        text="",
        search_text="",
        content_sha256=content_sha256(empty_raw),
        edited_ts=None,
        is_deletion=False,
        is_partial=False,
        source="redux.messages",
        source_rank=50,
        raw=empty_raw,
    )
    filed = MessageObservation(
        channel_id="C1",
        ts="1794000000.000100",
        workspace_key="W1",
        user_id=None,
        thread_ts=None,
        subtype=None,
        text="",
        search_text="",
        content_sha256=content_sha256(filed_raw),
        edited_ts=None,
        is_deletion=False,
        is_partial=False,
        source="redux.messages",
        source_rank=50,
        raw=filed_raw,
    )
    repo.ingest_observation(
        empty,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-01-01T00:00:00.000000Z",
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        filed,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-01-01T01:00:00.000000Z",
        hlc="1-1-dev1",
    )
    rows = repo._conn.execute(  # noqa: SLF001
        "SELECT content_sha256, raw_json FROM message_versions WHERE channel_id='C1'"
    ).fetchall()
    assert len(rows) == 1
    assert rows[0]["content_sha256"] == filed.content_sha256
    assert "F1" in rows[0]["raw_json"]
    repo.close()
