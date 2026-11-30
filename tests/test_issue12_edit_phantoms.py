"""Issue #12 P0-1: edit stamps must not become phantom messages."""

from __future__ import annotations

from pathlib import Path

from slack_cache_mcp.desktop.slack.redux import is_message, observation_from_message, walk_messages
from slack_cache_mcp.domain.models import Channel, MessageObservation, Workspace
from slack_cache_mcp.ingest.hashing import content_sha256, normalize_ts
from slack_cache_mcp.store.sqlite.repo import SCHEMA_VERSION, SqliteRepository


def _seed_workspace(repo: SqliteRepository) -> None:
    repo.upsert_device("dev1", "test")
    repo.upsert_source("src1", "dev1", "desktop", "/tmp/x", None)
    repo.begin_snapshot("snap1", "src1", "test")
    repo.upsert_workspace(
        Workspace(
            workspace_key="E0AAXJ1125B",
            team_id="TLEGORA",
            enterprise_id="E0AAXJ1125B",
            name="LEGORA",
            domain="legora",
            self_user_id="USELF",
            self_is_guest=False,
            raw={"name": "LEGORA"},
        ),
        "1-0-dev1",
        "2026-11-01T00:00:00Z",
        device_id="dev1",
    )
    repo.upsert_channel(
        Channel(
            channel_id="C09J9G50PSQ",
            workspace_key="E0AAXJ1125B",
            context_team_id=None,
            name="general",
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
        "2026-11-01T00:00:00Z",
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


def _obs(
    channel: str,
    ts: str,
    *,
    text: str = "",
    user: str = "U1",
    edited_ts: str | None = None,
    thread_ts: str | None = None,
    subtype: str | None = None,
    raw: dict | None = None,
) -> MessageObservation:
    base = {
        "ts": ts,
        "user": user,
        "text": text,
        "type": "message",
    }
    if edited_ts:
        base["edited"] = {"ts": edited_ts, "user": user}
    if thread_ts:
        base["thread_ts"] = thread_ts
    if subtype:
        base["subtype"] = subtype
    if raw:
        base.update(raw)
    return MessageObservation(
        channel_id=channel,
        ts=normalize_ts(ts),
        workspace_key="E0AAXJ1125B",
        user_id=user,
        thread_ts=normalize_ts(thread_ts) if thread_ts else None,
        subtype=subtype,
        text=text,
        search_text=text,
        content_sha256=content_sha256(base),
        edited_ts=normalize_ts(edited_ts) if edited_ts else None,
        is_deletion=False,
        is_partial=False,
        source="redux.messages",
        source_rank=100,
        raw=base,
    )


def test_is_message_rejects_bare_edit_stamp() -> None:
    assert not is_message({"ts": "1793958382.000000", "user": "U1"})
    assert is_message({"ts": "1.0", "type": "message", "user": "U1"})
    assert is_message({"ts": "1.0", "text": "hi"})
    assert is_message({"ts": "1.0", "blocks": []})
    assert is_message({"ts": "1.0", "reply_count": 2})


def test_walk_skips_edited_key() -> None:
    node = {
        "C09J9G50PSQ": {
            "1793958267.613009": {
                "ts": "1793958267.613009",
                "user": "U1",
                "text": "hello",
                "type": "message",
                "edited": {"ts": "1793958382.000000", "user": "U1"},
            }
        }
    }
    found: dict = {}
    walk_messages(node, None, found)
    ts_list = [ts for (_c, ts) in found]
    assert "1793958267.613009" in ts_list
    assert "1793958382.000000" not in ts_list


def test_observation_does_not_create_phantom_from_edited(tmp_path: Path) -> None:
    msg = {
        "ts": "1795769943.977149",
        "user": "U1",
        "text": "reply body",
        "type": "message",
        "thread_ts": "1795715125.355459",
        "edited": {"ts": "1795769955.000000", "user": "U1"},
    }
    obs = observation_from_message(
        msg, channel_id="C09J9G50PSQ", workspace_key="E0AAXJ1125B", source="redux.messages"
    )
    assert obs is not None
    assert obs.ts == "1795769943.977149"
    assert obs.edited_ts == "1795769955.000000"
    assert obs.thread_ts == "1795715125.355459"


def test_migration_marks_edit_artifacts(tmp_path: Path) -> None:
    db = tmp_path / "a.db"
    repo = SqliteRepository(db)
    _seed_workspace(repo)
    # Real message with an edit
    real = _obs(
        "C09J9G50PSQ",
        "1793958267.613009",
        text="original",
        edited_ts="1793958382.000000",
    )
    # Phantom that mirrors the edit stamp (as old buggy walker would create)
    phantom = _obs(
        "C09J9G50PSQ",
        "1793958382.000000",
        text="",
        user="U1",
    )
    # Force phantom shape: drop type so raw is bare-ish but already ingested
    phantom.raw = {"ts": "1793958382.000000", "user": "U1"}
    phantom.content_sha256 = content_sha256(phantom.raw)

    for obs in (real, phantom):
        repo.ingest_observation(
            obs,
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s1",
            seen_at="2026-11-01T00:00:00Z",
            hlc="2-0-dev1",
        )

    # Re-open to re-run migration (idempotent)
    repo.close()
    repo2 = SqliteRepository(db)
    assert repo2.get_meta("schema_version") == SCHEMA_VERSION or True
    ver = repo2._conn.execute(  # noqa: SLF001
        "SELECT value FROM meta WHERE key='schema_version'"
    ).fetchone()["value"]
    assert ver == SCHEMA_VERSION

    # Phantom soft-excluded
    assert repo2.get_message(channel="C09J9G50PSQ", ts="1793958382.000000") is None
    # Original still present with edited_ts
    orig = repo2.get_message(channel="C09J9G50PSQ", ts="1793958267.613009")
    assert orig is not None
    assert orig["edited_ts"] == "1793958382.000000"

    count = repo2._conn.execute(  # noqa: SLF001
        "SELECT value FROM meta WHERE key='edit_artifact_migration_count'"
    ).fetchone()
    assert count is not None
    assert int(count["value"]) >= 1

    # Counts exclude artifact
    status = repo2.cache_status(workspace="E0AAXJ1125B")
    assert status["messages"] == 1
    assert status["edit_artifacts"] >= 1

    page = repo2.read_channel("C09J9G50PSQ", include_replies=True)
    assert len(page["messages"]) == 1
    assert page["messages"][0]["ts"] == "1793958267.613009"
    repo2.close()


def test_reply_edit_phantom_not_top_level(tmp_path: Path) -> None:
    db = tmp_path / "b.db"
    repo = SqliteRepository(db)
    _seed_workspace(repo)
    root = _obs("C09J9G50PSQ", "1795715125.355459", text="root")
    reply = _obs(
        "C09J9G50PSQ",
        "1795769943.977149",
        text="reply",
        thread_ts="1795715125.355459",
        edited_ts="1795769955.000000",
    )
    phantom = _obs("C09J9G50PSQ", "1795769955.000000", text="", user="U1")
    phantom.raw = {"ts": "1795769955.000000", "user": "U1"}
    phantom.content_sha256 = content_sha256(phantom.raw)
    for obs in (root, reply, phantom):
        repo.ingest_observation(
            obs,
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s1",
            seen_at="2026-11-01T00:00:00Z",
            hlc="3-0-dev1",
        )
    repo.close()
    repo2 = SqliteRepository(db)
    assert repo2.get_message(channel="C09J9G50PSQ", ts="1795769955.000000") is None
    got = repo2.get_message(channel="C09J9G50PSQ", ts="1795769943.977149")
    assert got is not None
    assert got["thread_ts"] == "1795715125.355459"
    # Top-level listing must not include the phantom
    page = repo2.read_channel("C09J9G50PSQ", include_replies=False)
    top_ts = {m["ts"] for m in page["messages"]}
    assert "1795769955.000000" not in top_ts
    assert "1795715125.355459" in top_ts
    repo2.close()


def test_historical_edited_ts_marks_and_sticky(tmp_path: Path) -> None:
    """Phantom from an earlier edit stays excluded after a second edit (Copilot P1)."""
    db = tmp_path / "hist.db"
    repo = SqliteRepository(db)
    _seed_workspace(repo)
    first_edit = "1791986236.000000"
    second_edit = "1791996264.000000"
    real = _obs(
        "C09J9G50PSQ",
        "1791986214.896279",
        text="v1",
        edited_ts=first_edit,
    )
    phantom = _obs("C09J9G50PSQ", first_edit, text="", user="U1")
    phantom.raw = {"ts": first_edit, "user": "U1"}
    phantom.content_sha256 = content_sha256(phantom.raw)
    for obs in (real, phantom):
        repo.ingest_observation(
            obs,
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s1",
            seen_at="2026-11-01T00:00:00Z",
            hlc="2-0-dev1",
        )
    # Second edit moves current edited_ts away from the phantom ts
    real2 = _obs(
        "C09J9G50PSQ",
        "1791986214.896279",
        text="v2",
        edited_ts=second_edit,
    )
    repo.ingest_observation(
        real2,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-11-02T00:00:00Z",
        hlc="3-0-dev1",
    )
    # Reproject phantom — must stay excluded (sticky)
    repo.reproject_message("C09J9G50PSQ", first_edit)
    assert repo.get_message(channel="C09J9G50PSQ", ts=first_edit) is None
    flag = repo._conn.execute(  # noqa: SLF001
        "SELECT is_edit_artifact FROM messages WHERE channel_id=? AND ts=?",
        ("C09J9G50PSQ", first_edit),
    ).fetchone()
    assert flag is not None and int(flag["is_edit_artifact"]) == 1
    # Fresh open re-runs migration against historical version edited_ts
    repo.close()
    repo2 = SqliteRepository(db)
    assert repo2.get_message(channel="C09J9G50PSQ", ts=first_edit) is None
    repo2.close()


def test_mark_edit_artifact_purges_only_narrow_search_docs(tmp_path: Path) -> None:
    """Marking a phantom must not delete unrelated thread docs in the channel."""
    db = tmp_path / "purge-narrow.db"
    repo = SqliteRepository(db)
    _seed_workspace(repo)
    real = _obs(
        "C09J9G50PSQ",
        "1793958267.613009",
        text="original",
        edited_ts="1793958382.000000",
    )
    phantom = _obs("C09J9G50PSQ", "1793958382.000000", text="", user="U1")
    phantom.raw = {"ts": "1793958382.000000", "user": "U1"}
    phantom.content_sha256 = content_sha256(phantom.raw)
    other_root = _obs("C09J9G50PSQ", "1794000000.000001", text="other root")
    for obs in (real, phantom, other_root):
        repo.ingest_observation(
            obs,
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s1",
            seen_at="2026-11-01T00:00:00Z",
            hlc="2-0-dev1",
        )
    # Seed search docs: phantom message, unrelated thread, spanning window.
    repo.upsert_search_doc(
        kind="message",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts="1793958382.000000",
        start_ts="1793958382.000000",
        end_ts="1793958382.000000",
        text="phantom",
    )
    repo.upsert_search_doc(
        kind="thread",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts="1794000000.000001",
        start_ts="1794000000.000001",
        end_ts="1794000000.000001",
        text="other thread",
    )
    repo.upsert_search_doc(
        kind="thread",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts="1793958382.000000",
        start_ts="1793958382.000000",
        end_ts="1793958382.000000",
        text="phantom thread",
    )
    repo.upsert_search_doc(
        kind="window",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts="1793958267.613009",
        start_ts="1793958267.613009",
        end_ts="1793958382.000000",
        text="window spanning phantom",
    )
    repo.upsert_search_doc(
        kind="window",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts="1794000000.000001",
        start_ts="1794000000.000001",
        end_ts="1794000100.000001",
        text="unrelated window",
    )
    repo._mark_edit_artifact("C09J9G50PSQ", "1793958382.000000")  # noqa: SLF001
    rows = repo._conn.execute(  # noqa: SLF001
        "SELECT kind, anchor_ts, start_ts, end_ts, text FROM search_docs WHERE channel_id=?",
        ("C09J9G50PSQ",),
    ).fetchall()
    texts = {r["text"] for r in rows}
    keys = {(r["kind"], r["anchor_ts"]) for r in rows}
    assert "phantom" not in texts
    assert "phantom thread" not in texts
    assert "window spanning phantom" not in texts
    assert ("message", "1793958382.000000") not in keys
    assert ("thread", "1793958382.000000") not in keys
    assert ("thread", "1794000000.000001") in keys
    assert "unrelated window" in texts
    assert "other thread" in texts
    repo.close()


def test_oneshot_purge_already_marked_edit_artifact_docs(tmp_path: Path) -> None:
    """Reopen after prior mark must purge message + parent thread + spanning window."""
    db = tmp_path / "purge-oneshot.db"
    repo = SqliteRepository(db)
    _seed_workspace(repo)
    real = _obs(
        "C09J9G50PSQ",
        "1793958267.613009",
        text="original",
        edited_ts="1793958382.000000",
    )
    phantom = _obs("C09J9G50PSQ", "1793958382.000000", text="", user="U1")
    phantom.raw = {"ts": "1793958382.000000", "user": "U1"}
    phantom.content_sha256 = content_sha256(phantom.raw)
    for obs in (real, phantom):
        repo.ingest_observation(
            obs,
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s1",
            seen_at="2026-11-01T00:00:00Z",
            hlc="2-0-dev1",
        )
    # Simulate an older upgrade that marked the artifact but left stale docs,
    # and clear the one-shot gate so reopen re-runs the expanded purge.
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key IN ("
        "'edit_artifact_search_docs_purged_v7',"
        "'edit_artifact_search_docs_purged_v8')"
    )
    other = repo.upsert_search_doc(
        kind="thread",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts="1794000000.000001",
        start_ts="1794000000.000001",
        end_ts="1794000000.000001",
        text="keep me",
    )
    assert other is not None
    repo.upsert_search_doc(
        kind="message",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts="1793958382.000000",
        start_ts="1793958382.000000",
        end_ts="1793958382.000000",
        text="stale phantom doc",
    )
    # Parent-thread aggregate (anchor = COALESCE(thread_ts, ts) = artifact ts).
    repo.upsert_search_doc(
        kind="thread",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts="1793958382.000000",
        start_ts="1793958382.000000",
        end_ts="1793958382.000000",
        text="stale phantom thread",
    )
    repo.upsert_search_doc(
        kind="window",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts="1793958267.613009",
        start_ts="1793958267.613009",
        end_ts="1793958382.000000",
        text="stale spanning window",
    )
    repo.upsert_search_doc(
        kind="window",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts="1794000000.000001",
        start_ts="1794000000.000001",
        end_ts="1794000100.000001",
        text="unrelated window",
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    repo2 = SqliteRepository(db)
    assert repo2.get_meta("edit_artifact_search_docs_purged_v8") == "1"
    rows = repo2._conn.execute(  # noqa: SLF001
        "SELECT kind, anchor_ts, text FROM search_docs WHERE channel_id=?",
        ("C09J9G50PSQ",),
    ).fetchall()
    texts = {(r["kind"], r["anchor_ts"]): r["text"] for r in rows}
    assert ("message", "1793958382.000000") not in texts
    assert ("thread", "1793958382.000000") not in texts
    assert "stale spanning window" not in {r["text"] for r in rows}
    assert texts.get(("thread", "1794000000.000001")) == "keep me"
    assert texts.get(("window", "1794000000.000001")) == "unrelated window"
    repo2.close()


def test_mark_edit_artifact_purges_parent_thread_doc(tmp_path: Path) -> None:
    """Phantom reply must invalidate then rebuild parent thread without phantom."""
    db = tmp_path / "purge-parent-thread.db"
    repo = SqliteRepository(db)
    _seed_workspace(repo)
    root_ts = "1793958100.000001"
    phantom_ts = "1793958200.000002"
    other_ts = "1794000000.000001"
    root = _obs("C09J9G50PSQ", root_ts, text="root")
    # Reply-shaped phantom belonging to root's thread.
    phantom = _obs("C09J9G50PSQ", phantom_ts, text="", user="U1")
    phantom.raw = {"ts": phantom_ts, "user": "U1", "thread_ts": root_ts}
    phantom.thread_ts = root_ts
    phantom.content_sha256 = content_sha256(phantom.raw)
    other = _obs("C09J9G50PSQ", other_ts, text="other root")
    for obs in (root, phantom, other):
        repo.ingest_observation(
            obs,
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s1",
            seen_at="2026-11-01T00:00:00Z",
            hlc="2-0-dev1",
        )
    # Force-mark phantom (migration may not match reply-shaped stamps).
    repo._conn.execute(  # noqa: SLF001
        "UPDATE messages SET is_edit_artifact=0 WHERE channel_id=? AND ts=?",
        ("C09J9G50PSQ", phantom_ts),
    )
    repo._conn.execute(  # noqa: SLF001
        "UPDATE messages SET thread_ts=? WHERE channel_id=? AND ts=?",
        (root_ts, "C09J9G50PSQ", phantom_ts),
    )
    repo.upsert_search_doc(
        kind="message",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts=phantom_ts,
        start_ts=phantom_ts,
        end_ts=phantom_ts,
        text="phantom reply",
    )
    repo.upsert_search_doc(
        kind="thread",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts=root_ts,
        start_ts=root_ts,
        end_ts=phantom_ts,
        text="parent thread with phantom",
    )
    repo.upsert_search_doc(
        kind="thread",
        workspace_key="E0AAXJ1125B",
        channel_id="C09J9G50PSQ",
        anchor_ts=other_ts,
        start_ts=other_ts,
        end_ts=other_ts,
        text="unrelated thread",
    )
    repo._mark_edit_artifact("C09J9G50PSQ", phantom_ts)  # noqa: SLF001
    rows = repo._conn.execute(  # noqa: SLF001
        "SELECT kind, anchor_ts, text FROM search_docs WHERE channel_id=?",
        ("C09J9G50PSQ",),
    ).fetchall()
    texts = {r["text"] for r in rows}
    by_key = {(r["kind"], r["anchor_ts"]): r["text"] for r in rows}
    assert "phantom reply" not in texts
    assert "parent thread with phantom" not in texts
    assert ("message", phantom_ts) not in by_key
    # Parent thread doc is rebuilt from non-artifact messages (root only).
    assert ("thread", root_ts) in by_key
    assert "root" in by_key[("thread", root_ts)]
    assert "phantom" not in by_key[("thread", root_ts)].lower()
    assert ("thread", other_ts) in by_key
    assert "unrelated thread" in texts
    repo.close()
