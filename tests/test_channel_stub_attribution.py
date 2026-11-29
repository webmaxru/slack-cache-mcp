"""isNonExistent Redux stubs must not steal channel workspace attribution."""

from __future__ import annotations

from pathlib import Path

from slack_cache_mcp.desktop.slack.redux import extract_channels, is_nonexistent_channel
from slack_cache_mcp.domain.models import Channel, MessageObservation, Workspace
from slack_cache_mcp.ingest.hlc import HLC
from slack_cache_mcp.store.sqlite.repo import SqliteRepository


def _ws(key: str) -> Workspace:
    return Workspace(
        workspace_key=key,
        team_id=key,
        enterprise_id=key if key.startswith("E") else None,
        name=key,
        domain=key.lower(),
        self_user_id="U1",
        self_is_guest=False,
        raw={},
    )


def test_is_nonexistent_channel_helper() -> None:
    assert is_nonexistent_channel({"isNonExistent": True})
    assert is_nonexistent_channel({"is_non_existent": True})
    assert not is_nonexistent_channel({"isNonExistent": False, "name": "ok"})
    assert not is_nonexistent_channel({"name": "ok"})


def test_extract_channels_skips_nonexistent_stubs() -> None:
    state = {
        "channels": {
            "CGOOD": {
                "id": "CGOOD",
                "name": "real-channel",
                "is_channel": True,
                "is_private": True,
                "context_team_id": "THOME",
                "isNonExistent": False,
            },
            "CSTUB": {
                "id": "CSTUB",
                "isNonExistent": True,
                "is_channel": False,
                "is_im": False,
                "is_mpim": False,
            },
            "DSTUB": {
                "id": "DSTUB",
                "isNonExistent": True,
                "is_im": True,
                "user": "U1",
            },
        }
    }
    channels = extract_channels(state, "EOTHER")
    by_id = {c.channel_id: c for c in channels}
    assert "CGOOD" in by_id
    assert "CSTUB" not in by_id
    # Stub DMs are kept so capture_dms=false filtering still sees their IDs.
    assert by_id["DSTUB"].kind == "im"
    assert by_id["DSTUB"].raw.get("isNonExistent") is True


def test_upsert_ignores_stub_and_repair_restores_home(tmp_path: Path) -> None:
    db = tmp_path / "archive.db"
    repo = SqliteRepository(db, read_only=False)
    device = "01TESTDEVICE00000000000000"
    repo.upsert_device(device, "test")
    clock = HLC(device)
    repo.upsert_workspace(_ws("EHOME"), clock.now(), "2026-01-01T00:00:00Z", device_id=device)
    repo.upsert_workspace(_ws("EOTHER"), clock.now(), "2026-01-01T00:00:00Z", device_id=device)

    home = Channel(
        channel_id="C0BN2871CBA",
        workspace_key="EHOME",
        context_team_id="THOME",
        name="ext-portal-azure-partnership",
        kind="private",
        is_ext_shared=False,
        is_archived=False,
        is_member=True,
        topic="t",
        purpose="p",
        im_user_id=None,
        raw={
            "id": "C0BN2871CBA",
            "name": "ext-portal-azure-partnership",
            "context_team_id": "THOME",
            "is_private": True,
            "is_channel": True,
            "isNonExistent": False,
        },
    )
    h1 = clock.now()
    repo.upsert_channel(home, h1, "2026-01-01T00:00:00Z", device_id=device)

    stub = Channel(
        channel_id="C0BN2871CBA",
        workspace_key="EOTHER",
        context_team_id=None,
        name=None,
        kind="unknown",
        is_ext_shared=False,
        is_archived=False,
        is_member=False,
        topic=None,
        purpose=None,
        im_user_id=None,
        raw={"id": "C0BN2871CBA", "isNonExistent": True, "is_channel": False},
    )
    # Simulate pre-fix poison: write stub fields directly (bypass guard) then repair.
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE channels SET
          workspace_key=?, kind='unknown', raw_json=?,
          updated_hlc=?, field_hlcs_json=?
        WHERE channel_id=?
        """,
        (
            "EOTHER",
            '{"id":"C0BN2871CBA","isNonExistent":true}',
            clock.now(),
            '{"workspace_key":"999-0-' + device + '"}',
            "C0BN2871CBA",
        ),
    )
    repo._conn.execute(  # noqa: SLF001
        "INSERT OR IGNORE INTO channel_workspaces(channel_id, workspace_key) VALUES (?, ?)",
        ("C0BN2871CBA", "EOTHER"),
    )
    repo._conn.commit()  # noqa: SLF001

    # Guard: live upsert of stub is a no-op.
    before = repo._conn.execute(  # noqa: SLF001
        "SELECT workspace_key, updated_hlc FROM channels WHERE channel_id=?",
        ("C0BN2871CBA",),
    ).fetchone()
    repo.upsert_channel(stub, clock.now(), "2026-01-02T00:00:00Z", device_id=device)
    after = repo._conn.execute(  # noqa: SLF001
        "SELECT workspace_key, updated_hlc FROM channels WHERE channel_id=?",
        ("C0BN2871CBA",),
    ).fetchone()
    assert after["workspace_key"] == before["workspace_key"] == "EOTHER"
    assert after["updated_hlc"] == before["updated_hlc"]

    # Ingest a message so reproject can pick up repaired workspace_key.
    obs = MessageObservation(
        channel_id="C0BN2871CBA",
        ts="1.000000",
        workspace_key="EOTHER",
        user_id="U1",
        thread_ts=None,
        subtype=None,
        text="azure marketplace",
        search_text="azure marketplace",
        content_sha256="abc",
        edited_ts=None,
        is_deletion=False,
        is_partial=False,
        source="redux.messages",
        source_rank=100,
        raw={"ts": "1.000000", "text": "azure marketplace", "user": "U1"},
    )
    repo.ingest_observation(
        obs,
        device_id=device,
        snapshot_id="snap1",
        state_sha256="state1",
        seen_at="2026-01-01T00:00:00Z",
        hlc=clock.now(),
    )

    stats = repo.repair_nonexistent_channel_stubs(device_id=device)
    assert stats["restored"] == 1
    row = repo._conn.execute(  # noqa: SLF001
        "SELECT workspace_key, kind, name, raw_json FROM channels WHERE channel_id=?",
        ("C0BN2871CBA",),
    ).fetchone()
    assert row["workspace_key"] == "EHOME"
    assert row["kind"] == "private"
    assert row["name"] == "ext-portal-azure-partnership"
    import json as _json

    restored_raw = _json.loads(row["raw_json"])
    assert restored_raw.get("isNonExistent") is False

    wks = {
        r["workspace_key"]
        for r in repo._conn.execute(  # noqa: SLF001
            "SELECT workspace_key FROM channel_workspaces WHERE channel_id=?",
            ("C0BN2871CBA",),
        )
    }
    assert wks == {"EHOME"}

    repo.reproject_message("C0BN2871CBA", "1.000000")
    msg = repo._conn.execute(  # noqa: SLF001
        "SELECT workspace_key FROM messages WHERE channel_id=? AND ts=?",
        ("C0BN2871CBA", "1.000000"),
    ).fetchone()
    assert msg["workspace_key"] == "EHOME"

    listed_home = repo.list_channels(workspace="EHOME", query="ext-portal")
    assert any(c["id"] == "C0BN2871CBA" for c in listed_home)
    listed_other = repo.list_channels(workspace="EOTHER", query="ext-portal")
    assert not any(c["id"] == "C0BN2871CBA" for c in listed_other)
    repo.close()


def test_repair_deletes_stub_only_channels(tmp_path: Path) -> None:
    db = tmp_path / "archive.db"
    repo = SqliteRepository(db, read_only=False)
    device = "01TESTDEVICE00000000000001"
    repo.upsert_device(device, "test")
    clock = HLC(device)
    repo.upsert_workspace(_ws("EOTHER"), clock.now(), "2026-01-01T00:00:00Z", device_id=device)
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO channels(
          channel_id, workspace_key, context_team_id, name, kind,
          is_ext_shared, is_archived, is_member, topic, purpose, im_user_id,
          raw_json, first_seen, last_seen, updated_hlc
        ) VALUES (?, ?, NULL, NULL, 'unknown', 0, 0, 0, NULL, NULL, NULL, ?, ?, ?, ?)
        """,
        (
            "CSTUBONLY",
            "EOTHER",
            '{"id":"CSTUBONLY","isNonExistent":true}',
            "2026-01-01T00:00:00Z",
            "2026-01-01T00:00:00Z",
            "1-0-" + device,
        ),
    )
    repo._conn.commit()  # noqa: SLF001
    stats = repo.repair_nonexistent_channel_stubs(device_id=device)
    assert stats["deleted"] == 1
    assert (
        repo._conn.execute(  # noqa: SLF001
            "SELECT COUNT(*) AS c FROM channels WHERE channel_id='CSTUBONLY'"
        ).fetchone()["c"]
        == 0
    )
    repo.close()


def test_repair_cleans_stale_stub_associations_after_real_overwrite(tmp_path: Path) -> None:
    """Stub association must not stick even if later real upserts logged it in workspace_keys."""
    import json as _json

    db = tmp_path / "archive.db"
    repo = SqliteRepository(db, read_only=False)
    device = "01TESTDEVICE00000000000002"
    repo.upsert_device(device, "test")
    clock = HLC(device)
    repo.upsert_workspace(_ws("EHOME"), clock.now(), "2026-01-01T00:00:00Z", device_id=device)
    repo.upsert_workspace(_ws("EOTHER"), clock.now(), "2026-01-01T00:00:00Z", device_id=device)

    home = Channel(
        channel_id="CSHARED",
        workspace_key="EHOME",
        context_team_id="THOME",
        name="shared",
        kind="private",
        is_ext_shared=False,
        is_archived=False,
        is_member=True,
        topic=None,
        purpose=None,
        im_user_id=None,
        raw={"id": "CSHARED", "name": "shared", "is_private": True, "isNonExistent": False},
    )
    repo.upsert_channel(home, clock.now(), "2026-01-01T00:00:00Z", device_id=device)
    # Record a historical stub sighting from EOTHER, then a poisoned association.
    stub_hlc = clock.now()
    repo.append_entity_change(
        hlc=stub_hlc,
        device_id=device,
        entity="channel",
        entity_key="CSHARED",
        payload={
            "channel_id": "CSHARED",
            "workspace_key": "EOTHER",
            "observed_workspace_key": "EOTHER",
            "workspace_keys": ["EHOME", "EOTHER"],
            "name": None,
            "kind": "unknown",
            "raw": {"id": "CSHARED", "isNonExistent": True},
        },
    )
    repo._conn.execute(  # noqa: SLF001
        "INSERT OR IGNORE INTO channel_workspaces(channel_id, workspace_key) VALUES (?, ?)",
        ("CSHARED", "EOTHER"),
    )
    repo._conn.commit()  # noqa: SLF001
    # Later real upsert snapshots both associations into change_log.workspace_keys.
    repo.upsert_channel(home, clock.now(), "2026-01-02T00:00:00Z", device_id=device)

    stats = repo.repair_nonexistent_channel_stubs(device_id=device)
    assert stats["associations_fixed"] == 1
    wks = {
        r["workspace_key"]
        for r in repo._conn.execute(  # noqa: SLF001
            "SELECT workspace_key FROM channel_workspaces WHERE channel_id=?",
            ("CSHARED",),
        )
    }
    assert wks == {"EHOME"}
    last = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity='channel' AND entity_key='CSHARED'
        ORDER BY seq DESC LIMIT 1
        """
    ).fetchone()
    payload = _json.loads(last["payload_json"])
    assert payload.get("workspace_keys_reset") is True
    assert payload.get("clock_repair") is True
    assert payload.get("workspace_keys") == ["EHOME"]
    repo.close()
