"""Issue #12 P1: thread observations, coverage_state, stats tool."""

from __future__ import annotations

import json
from pathlib import Path

from slack_cache_mcp.domain.models import Channel, MessageObservation, Workspace
from slack_cache_mcp.ingest.hashing import content_sha256, normalize_ts
from slack_cache_mcp.store.sqlite.repo import SqliteRepository


def _setup(repo: SqliteRepository) -> None:
    repo.upsert_device("dev1", "test")
    repo.upsert_source("src1", "dev1", "desktop", "/tmp/x", None)
    repo.begin_snapshot("snap1", "src1", "test")
    for key, name, domain in (
        ("E0AAXJ1125B", "LEGORA", "legora"),
        ("E01JHFK2BF0", "Spotify", "spotify"),
    ):
        repo.upsert_workspace(
            Workspace(
                workspace_key=key,
                team_id=key.replace("E", "T"),
                enterprise_id=key,
                name=name,
                domain=domain,
                self_user_id="U1",
                self_is_guest=False,
                raw={},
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


def _msg(
    channel: str,
    ts: str,
    text: str,
    *,
    thread_ts: str | None = None,
    reply_count: int | None = None,
    latest_reply: str | None = None,
) -> MessageObservation:
    raw: dict = {"ts": ts, "text": text, "user": "U1", "type": "message"}
    if thread_ts:
        raw["thread_ts"] = thread_ts
    if reply_count is not None:
        raw["reply_count"] = reply_count
    if latest_reply:
        raw["latest_reply"] = latest_reply
    return MessageObservation(
        channel_id=channel,
        ts=normalize_ts(ts),
        workspace_key="E0AAXJ1125B",
        user_id="U1",
        thread_ts=normalize_ts(thread_ts) if thread_ts else None,
        subtype=None,
        text=text,
        search_text=text,
        content_sha256=content_sha256(raw),
        edited_ts=None,
        is_deletion=False,
        is_partial=False,
        source="redux.messages",
        source_rank=100,
        raw=raw,
        reply_count=reply_count,
        latest_reply=normalize_ts(latest_reply) if latest_reply else None,
        reply_users=["U2"] if reply_count else [],
    )


def test_thread_observations_and_coverage(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "t.db")
    _setup(repo)
    # Root with reported 57 replies, none captured yet — mirrors LEGORA 1792263023.697519
    root_ts = "1792263023.697519"
    root = _msg(
        "C09J9G50PSQ",
        root_ts,
        "root",
        reply_count=57,
        latest_reply="1793997194.618469",
    )
    repo.ingest_observation(
        root,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-06T12:00:00Z",
        hlc="2-0-dev1",
    )
    # Second observation with same reply_count — observed_at must not advance
    root2 = _msg(
        "C09J9G50PSQ",
        root_ts,
        "root",
        reply_count=57,
        latest_reply="1793997194.618469",
    )
    repo.ingest_observation(
        root2,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-11-07T12:00:00Z",
        hlc="3-0-dev1",
    )

    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr["reply_count_reported"] == 57
    assert thr["replies_captured"] == 0
    assert thr["coverage_state"] == "never_opened"
    assert thr["reply_count_observed_at"] == "2026-11-06T12:00:00.000000Z"
    # last_seen advances on re-observation even when count is unchanged
    assert thr["reply_count_last_seen"] == "2026-11-07T12:00:00.000000Z"
    assert len(thr["observations"]) >= 1

    # Capture some replies → partial
    for i, rts in enumerate(["1792263100.000001", "1792263200.000002"]):
        repo.ingest_observation(
            _msg("C09J9G50PSQ", rts, f"r{i}", thread_ts=root_ts),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s3",
            seen_at="2026-11-08T00:00:00Z",
            hlc=f"4-{i}-dev1",
        )
    # Re-sight root to refresh coverage
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root_ts,
            "root",
            reply_count=57,
            latest_reply="1793997194.618469",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s4",
        seen_at="2026-11-08T01:00:00Z",
        hlc="5-0-dev1",
    )
    thr2 = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr2["replies_captured"] == 2
    assert thr2["coverage_state"] == "partial"

    threads = repo.list_threads(workspace="legora", include_observations=True)
    assert threads
    assert threads[0]["coverage_state"] in {
        "partial",
        "never_opened",
        "complete",
        "stale",
        "no_replies",
    }
    assert "observations" in threads[0]
    assert "count_source" in threads[0]
    thr_src = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr_src.get("count_source") == "observation"
    assert thr_src.get("reply_count_reported_source")
    repo.close()


def test_coverage_updates_on_reply_ingest_without_root_resight(tmp_path: Path) -> None:
    """Coverage must count the just-projected reply (Copilot P1)."""
    repo = SqliteRepository(tmp_path / "cov.db")
    _setup(repo)
    root_ts = "1792263023.697519"
    repo.ingest_observation(
        _msg("C09J9G50PSQ", root_ts, "root", reply_count=1, latest_reply="1792263100.000001"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-06T12:00:00Z",
        hlc="2-0-dev1",
    )
    repo.ingest_observation(
        _msg("C09J9G50PSQ", "1792263100.000001", "only reply", thread_ts=root_ts),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-11-06T13:00:00Z",
        hlc="3-0-dev1",
    )
    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr["replies_captured"] == 1
    assert thr["coverage_state"] == "complete"
    repo.close()


def test_get_thread_limit_does_not_undercount_captured(tmp_path: Path) -> None:
    """replies_captured is the archive total, not the page length."""
    repo = SqliteRepository(tmp_path / "thr-limit.db")
    _setup(repo)
    root_ts = "1792263023.697519"
    repo.ingest_observation(
        _msg("C09J9G50PSQ", root_ts, "root", reply_count=2, latest_reply="1792263200.000002"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-06T12:00:00Z",
        hlc="2-0-dev1",
    )
    for i, rts in enumerate(["1792263100.000001", "1792263200.000002"]):
        repo.ingest_observation(
            _msg("C09J9G50PSQ", rts, f"r{i}", thread_ts=root_ts),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256=f"s{i}",
            seen_at="2026-11-06T13:00:00Z",
            hlc=f"3-{i}-dev1",
        )
    thr = repo.get_thread("C09J9G50PSQ", root_ts, limit=1)
    assert len(thr["replies"]) == 1
    assert thr["replies_returned"] == 1
    assert thr["replies_captured"] == 2
    assert thr["replies_has_more"] is True
    assert thr["coverage_state"] == "complete"
    meta_only = repo.get_thread("C09J9G50PSQ", root_ts, limit=0)
    assert meta_only["replies"] == []
    assert meta_only["replies_returned"] == 0
    assert meta_only["replies_captured"] == 2
    assert meta_only["replies_has_more"] is True
    assert meta_only["coverage_state"] == "complete"
    repo.close()


def test_workspace_resolve_case_insensitive(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "t.db")
    _setup(repo)
    assert repo.resolve_workspace_key("legora") == "E0AAXJ1125B"
    assert repo.resolve_workspace_key("LEGORA") == "E0AAXJ1125B"
    assert repo.resolve_workspace_key("spotify") == "E01JHFK2BF0"
    try:
        repo.resolve_workspace_key("nope")
        raise AssertionError("expected LookupError")
    except LookupError:
        pass
    chans = repo.list_channels(workspace="legora")
    assert any(c["id"] == "C09J9G50PSQ" for c in chans)
    repo.close()


def test_stats_counts(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "t.db")
    _setup(repo)

    def _ingest_simple(ts: str, text: str, **kw: object) -> None:
        repo.ingest_observation(
            _msg("C09J9G50PSQ", ts, text, **kw),  # type: ignore[arg-type]
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s",
            seen_at="2026-11-15T00:00:00Z",
            hlc="9-0-dev1",
        )

    _ingest_simple("1794000000.000001", "a")
    _ingest_simple("1794000001.000002", "b")
    _ingest_simple(
        "1794000002.000003",
        "reply",
        thread_ts="1794000000.000001",
    )
    # Edit artifact in window
    real = _msg("C09J9G50PSQ", "1794000100.000010", "edited-msg")
    real.edited_ts = "1794000200.000000"
    real.raw["edited"] = {"ts": "1794000200.000000", "user": "U1"}
    real.content_sha256 = content_sha256(real.raw)
    repo.ingest_observation(
        real,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-15T00:00:00Z",
        hlc="10-0-dev1",
    )
    phantom = _msg("C09J9G50PSQ", "1794000200.000000", "")
    phantom.raw = {"ts": "1794000200.000000", "user": "U1"}
    phantom.content_sha256 = content_sha256(phantom.raw)
    repo.ingest_observation(
        phantom,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-15T00:00:00Z",
        hlc="11-0-dev1",
    )
    repo.close()
    repo2 = SqliteRepository(tmp_path / "t.db")

    st = repo2.stats(
        "legora",
        since="2026-11-01T00:00:00+01:00",
        until="2026-12-01T00:00:00+01:00",
    )
    assert st["workspace"] == "E0AAXJ1125B"
    assert st["excluded_edit_artifacts"] >= 1
    assert st["messages"] >= 3
    assert st["top_level"] >= 2
    assert st["replies"] >= 1
    assert "resolved" in st
    assert int(float(st["resolved"]["since"])) == 1793487600
    repo2.close()


def test_read_txn_isolates(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "t.db")
    _setup(repo)
    with repo.read_txn():
        status = repo.cache_status()
        assert "messages" in status
        mode = repo.ensure_wal()
        assert mode.lower() == "wal"
    # Nested same-thread reentry must leave connection out of deferred TX.
    with repo.read_txn(), repo.read_txn():
        assert "messages" in repo.cache_status()
    # No leftover deferred transaction.
    repo._conn.execute("BEGIN IMMEDIATE")  # noqa: SLF001
    repo._conn.execute("COMMIT")  # noqa: SLF001
    repo.close()


def test_epoch_seen_at_skips_thread_observations(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "epoch.db")
    _setup(repo)
    root_ts = "1792263023.697519"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root_ts,
            "root",
            reply_count=3,
            latest_reply="1792263100.000001",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="1970-01-01T00:00:00Z",
        hlc="2-0-dev1",
    )
    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr["reply_count_reported"] == 3
    assert thr["reply_count_observed_at"] is None
    assert thr["observations"] == []
    # Outbox version payload carries first_seen/last_seen for peers.
    row = repo._conn.execute(  # noqa: SLF001
        "SELECT payload_json FROM change_log WHERE entity='message_version' LIMIT 1"
    ).fetchone()
    assert row is not None
    payload = json.loads(row["payload_json"])
    assert payload["first_seen"] == "1970-01-01T00:00:00.000000Z"
    assert payload["last_seen"] == "1970-01-01T00:00:00.000000Z"
    repo.close()


def test_reply_count_arrival_order_and_last_reply_lww(tmp_path: Path) -> None:
    """Resolve by greatest latest_reply (not arrival order); last_reply keeps MAX."""
    repo = SqliteRepository(tmp_path / "order.db")
    _setup(repo)
    root_ts = "1792263023.697519"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root_ts,
            "root",
            reply_count=56,
            latest_reply="1792263200.000002",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-08T12:00:00Z",
        hlc="2-0-dev1",
    )
    # Older-snapshot observation: higher count but older latest_reply must lose.
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root_ts,
            "root",
            reply_count=57,
            latest_reply="1792263100.000001",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-11-07T12:00:00Z",
        hlc="3-0-dev1",
    )
    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr["reply_count_reported"] == 56
    assert thr["reply_count_observed_at"] == "2026-11-08T12:00:00.000000Z"
    assert thr["reply_count_last_seen"] == "2026-11-08T12:00:00.000000Z"
    row = repo._conn.execute(  # noqa: SLF001
        "SELECT last_reply_ts FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", root_ts),
    ).fetchone()
    assert row is not None
    assert row["last_reply_ts"] == "1792263200.000002"
    repo.close()


def test_reply_count_watermark_blocks_stale_after_unchanged_resight(
    tmp_path: Path,
) -> None:
    """Same latest_reply: largest reply_count wins; last_seen is max obs time."""
    repo = SqliteRepository(tmp_path / "wm.db")
    _setup(repo)
    root_ts = "1792263023.697519"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root_ts,
            "root",
            reply_count=57,
            latest_reply="1792263100.000001",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-06T12:00:00Z",
        hlc="2-0-dev1",
    )
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root_ts,
            "root",
            reply_count=57,
            latest_reply="1792263100.000001",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-11-08T12:00:00Z",
        hlc="3-0-dev1",
    )
    # Stale smaller count with same latest_reply must not win on tie-break.
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root_ts,
            "root",
            reply_count=56,
            latest_reply="1792263100.000001",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s3",
        seen_at="2026-11-07T12:00:00Z",
        hlc="4-0-dev1",
    )
    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr["reply_count_reported"] == 57
    assert thr["reply_count_observed_at"] == "2026-11-06T12:00:00.000000Z"
    assert thr["reply_count_last_seen"] == "2026-11-08T12:00:00.000000Z"
    repo.close()


def test_stale_later_obs_with_older_latest_reply_does_not_lower(
    tmp_path: Path,
) -> None:
    """Later-seen stale snapshot (older latest_reply, smaller count) must not lower."""
    repo = SqliteRepository(tmp_path / "stale-later.db")
    _setup(repo)
    root_ts = "1794394524.922309"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root_ts,
            "root",
            reply_count=61,
            latest_reply="1795000000.000061",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-30T21:11:00Z",
        hlc="2-0-dev1",
    )
    # Later observation time, but older Slack latest_reply + lower count.
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root_ts,
            "root",
            reply_count=58,
            latest_reply="1794900000.000058",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-12-01T10:00:00Z",
        hlc="3-0-dev1",
    )
    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr["reply_count_reported"] == 61
    assert thr["reply_count_observed_at"] == "2026-11-30T21:11:00.000000Z"
    assert thr["reply_count_last_seen"] == "2026-12-01T10:00:00.000000Z"
    src = thr.get("reply_count_reported_source")
    assert src
    parsed = json.loads(src) if isinstance(src, str) else src
    assert parsed["observed_at"] == "2026-11-30T21:11:00.000000Z"
    repo.close()


def test_reply_count_zero_with_users_ignored(tmp_path: Path) -> None:
    """reply_count=0 with nonempty reply_users is UNKNOWN and must not zero reported."""
    repo = SqliteRepository(tmp_path / "zero-users.db")
    _setup(repo)
    root_ts = "1794838264.782029"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root_ts,
            "root",
            reply_count=6,
            latest_reply="1794839000.000006",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-20T12:00:00Z",
        hlc="2-0-dev1",
    )
    zero = _msg(
        "C09J9G50PSQ",
        root_ts,
        "root",
        reply_count=0,
        latest_reply="1794839000.000006",
    )
    zero.reply_users = ["U2", "U3"]
    zero.raw["reply_count"] = 0
    zero.raw["reply_users"] = ["U2", "U3"]
    zero.content_sha256 = content_sha256(zero.raw)
    repo.ingest_observation(
        zero,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-11-21T12:00:00Z",
        hlc="3-0-dev1",
    )
    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr["reply_count_reported"] == 6
    assert any(
        o["reply_count"] is None and o["reply_users_json"]
        for o in thr["observations"]
    )
    assert not any(
        o["reply_count"] == 0 and o["reply_users_json"]
        for o in thr["observations"]
    )
    repo.close()


def test_first_observation_zero_count_preserves_reply_users(tmp_path: Path) -> None:
    """Sole observation with reply_count=0 + users must not drop users / no_replies."""
    repo = SqliteRepository(tmp_path / "zero-only-users.db")
    _setup(repo)
    root_ts = "1794838264.782029"
    zero = _msg("C09J9G50PSQ", root_ts, "root", reply_count=0)
    zero.reply_users = ["U2", "U3"]
    zero.raw["reply_count"] = 0
    zero.raw["reply_users"] = ["U2", "U3"]
    zero.content_sha256 = content_sha256(zero.raw)
    repo.ingest_observation(
        zero,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-21T12:00:00Z",
        hlc="2-0-dev1",
    )
    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr["coverage_state"] != "no_replies"
    row = repo._conn.execute(  # noqa: SLF001
        "SELECT reply_users_json FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", root_ts),
    ).fetchone()
    assert json.loads(row["reply_users_json"]) == ["U2", "U3"]
    st = repo.stats(
        "legora",
        since="2026-11-01T00:00:00Z",
        until="2026-12-01T00:00:00Z",
    )
    assert st["threads_started"]["total"] >= 1
    repo.close()


def test_captured_floor_applies_on_first_reply_projection(tmp_path: Path) -> None:
    """First captured reply must raise reported via post-projection coverage refresh."""
    repo = SqliteRepository(tmp_path / "floor.db")
    _setup(repo)
    root_ts = "1794838264.782029"
    repo.ingest_observation(
        _msg("C09J9G50PSQ", root_ts, "root", reply_count=0),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-20T12:00:00Z",
        hlc="2-0-dev1",
    )
    thr0 = repo.get_thread("C09J9G50PSQ", root_ts)
    assert int(thr0["reply_count_reported"] or 0) == 0
    reply = _msg(
        "C09J9G50PSQ",
        "1794838265.000001",
        "reply",
        thread_ts=root_ts,
    )
    repo.ingest_observation(
        reply,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-11-20T12:01:00Z",
        hlc="3-0-dev1",
    )
    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert int(thr["replies_captured"] or 0) == 1
    assert int(thr["reply_count_reported"] or 0) == 1
    assert thr.get("count_source") == "captured_floor"
    assert thr["coverage_state"] == "complete"
    repo.close()


def test_missing_max_includes_proven_uncaptured_last_reply(tmp_path: Path) -> None:
    """Older thread with reported=0 + in-window uncaptured last_reply → max≥1."""
    repo = SqliteRepository(tmp_path / "missing-max.db")
    _setup(repo)
    # Older root; ignored zero count; last_reply in November window, not captured.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          subscribed, last_reply_ts, updated_hlc, coverage_state, reply_users_json
        ) VALUES (?, ?, 0, 0, NULL, ?, '1-0-dev1', 'never_opened', ?)
        """,
        ("C09J9G50PSQ", "1760000000.000001", "1762500000.000099", json.dumps(["U2"])),
    )
    repo._conn.commit()  # noqa: SLF001
    st = repo.stats(
        "legora",
        since="2025-11-01T00:00:00Z",
        until="2025-12-01T00:00:00Z",
        detail=True,
    )
    assert st["missing_replies"]["min"] >= 1
    assert st["missing_replies"]["max"] >= 1
    assert st["missing_replies"]["max"] >= st["missing_replies"]["min"]
    assert st["older_threads_missing_replies"] >= 1
    older = [
        d
        for d in st["missing_replies"]["detail"]
        if d.get("kind") == "older" and d.get("thread_ts") == "1760000000.000001"
    ]
    assert older
    assert older[0]["missing_max_contrib"] >= 1
    repo.close()


def test_older_threads_active_requires_in_window_evidence(tmp_path: Path) -> None:
    """Lifetime last_reply past ``until`` must not alone mark a thread active."""
    repo = SqliteRepository(tmp_path / "older.db")
    _setup(repo)
    # October root, December last reply — no November evidence.
    root_ts = "1760000000.000001"  # ~2025-10-09
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root_ts,
            "root",
            reply_count=2,
            latest_reply="1765000000.000001",  # ~2025-12-06
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2025-12-06T12:00:00Z",
        hlc="2-0-dev1",
    )
    st = repo.stats(
        "legora",
        since="2025-11-01T00:00:00Z",
        until="2025-12-01T00:00:00Z",
    )
    assert st["older_threads_active"] == 0

    # Capture a November reply → now active in the window.
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            "1762500000.000002",  # ~2025-11-07
            "nov reply",
            thread_ts=root_ts,
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2025-11-07T12:00:00Z",
        hlc="3-0-dev1",
    )
    st2 = repo.stats(
        "legora",
        since="2025-11-01T00:00:00Z",
        until="2025-12-01T00:00:00Z",
    )
    assert st2["older_threads_active"] == 1
    repo.close()


def test_older_threads_active_via_in_window_last_reply_ts(tmp_path: Path) -> None:
    """Pre-v6 threads without observations can use last_reply_ts in-window."""
    repo = SqliteRepository(tmp_path / "older-lr.db")
    _setup(repo)
    root_ts = "1760000000.000001"  # ~2025-10-09
    # Seed thread meta directly: no observation rows, last_reply in November.
    # Channel row from _setup supplies workspace via LEFT JOIN channels.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          subscribed, last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 2, 0, NULL, ?, '1-0-dev1', 'never_opened')
        """,
        ("C09J9G50PSQ", root_ts, "1762500000.000002"),  # ~2025-11-07
    )
    repo._conn.commit()  # noqa: SLF001
    st = repo.stats(
        "legora",
        since="2025-11-01T00:00:00Z",
        until="2025-12-01T00:00:00Z",
    )
    assert st["older_threads_active"] == 1
    # Without since, older_threads must stay 0 (no double-count into missing_max).
    st_all = repo.stats("legora")
    assert st_all["older_threads_active"] == 0
    repo.close()


def test_stats_without_since_does_not_double_count_missing(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "nosince.db")
    _setup(repo)
    root_ts = "1792263023.697519"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root_ts,
            "root",
            reply_count=5,
            latest_reply="1792263100.000001",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-06T12:00:00Z",
        hlc="2-0-dev1",
    )
    st = repo.stats("legora")
    assert st["older_threads_active"] == 0
    # Without since, missing comes only from threads_started (not older double-count).
    assert st["missing_replies"]["max"] == 5
    assert st["missing_replies"]["min"] == 5
    repo.close()


def test_sync_dated_version_stamps_thread_observation(
    tmp_path: Path,
) -> None:
    """Version payloads with first_seen/last_seen date reply_count observations."""
    from slack_cache_mcp.sync.apply import apply_change_rows

    repo = SqliteRepository(tmp_path / "sync-dated.db")
    _setup(repo)
    root_ts = "1792263023.697519"
    sha = "sha-dated-root"
    apply_change_rows(
        repo,
        [
            {
                "hlc": "3-0-dev1",
                "device_id": "dev1",
                "entity": "message_version",
                "entity_key": f"C09J9G50PSQ|{root_ts}|{sha}",
                "op": "upsert",
                "payload_json": {
                    "channel_id": "C09J9G50PSQ",
                    "ts": root_ts,
                    "workspace_key": "E0AAXJ1125B",
                    "content_sha256": sha,
                    "source_rank": 100,
                    "user_id": "U1",
                    "text": "root",
                    "search_text": "root",
                    "raw": {
                        "ts": root_ts,
                        "text": "root",
                        "user": "U1",
                        "reply_count": 3,
                        "latest_reply": "1792263100.000001",
                    },
                    "source": "sync",
                    "reply_count": 3,
                    "latest_reply": "1792263100.000001",
                    "reply_users": ["U2"],
                    "first_seen": "2026-11-06T12:00:00Z",
                    "last_seen": "2026-11-06T12:00:00Z",
                },
            }
        ],
    )
    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr["reply_count_reported"] == 3
    assert thr["reply_count_observed_at"] == "2026-11-06T12:00:00.000000Z"
    assert thr["reply_count_last_seen"] == "2026-11-06T12:00:00.000000Z"
    assert any(o["observed_at"] == "2026-11-06T12:00:00.000000Z" for o in thr["observations"])
    repo.close()


def test_sync_version_then_sighting_does_not_invent_count_observation(
    tmp_path: Path,
) -> None:
    """Version-then-sighting must not invent a dated count (hash excludes counts)."""
    from slack_cache_mcp.sync.apply import apply_change_rows

    repo = SqliteRepository(tmp_path / "sync-version-then-sight.db")
    _setup(repo)
    root_ts = "1792263023.697519"
    sha = "sha-undated-root-vts"
    apply_change_rows(
        repo,
        [
            {
                "hlc": "2-0-dev1",
                "device_id": "dev1",
                "entity": "message_version",
                "entity_key": f"C09J9G50PSQ|{root_ts}|{sha}",
                "op": "upsert",
                "payload_json": {
                    "channel_id": "C09J9G50PSQ",
                    "ts": root_ts,
                    "workspace_key": "E0AAXJ1125B",
                    "content_sha256": sha,
                    "source_rank": 100,
                    "user_id": "U1",
                    "text": "root",
                    "search_text": "root",
                    "raw": {
                        "ts": root_ts,
                        "text": "root",
                        "user": "U1",
                        "reply_count": 4,
                        "latest_reply": "1792263100.000001",
                    },
                    "source": "sync",
                    "reply_count": 4,
                    "latest_reply": "1792263100.000001",
                },
            }
        ],
    )
    apply_change_rows(
        repo,
        [
            {
                "hlc": "3-0-dev1",
                "device_id": "dev1",
                "entity": "sighting",
                "entity_key": f"C09J9G50PSQ|{root_ts}|{sha}|dev1|sync",
                "op": "upsert",
                "payload_json": {
                    "channel_id": "C09J9G50PSQ",
                    "ts": root_ts,
                    "content_sha256": sha,
                    "device_id": "dev1",
                    "source": "sync",
                    "first_seen": "2026-11-06T15:00:00Z",
                    "last_seen": "2026-11-06T15:00:00Z",
                    "snapshot_id": "snap1",
                    "state_sha256": "s",
                },
            }
        ],
    )
    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr is not None
    assert thr["reply_count_reported"] == 4
    # Sightings alone must not date counts (same-hash counts are ambiguous).
    assert thr["reply_count_observed_at"] is None
    assert thr["reply_count_last_seen"] is None
    repo.close()


def test_sync_sighting_then_undated_version_does_not_borrow_sighting_time(
    tmp_path: Path,
) -> None:
    """Undated version must not date its count from a prior matching sighting."""
    from slack_cache_mcp.sync.apply import apply_change_rows

    repo = SqliteRepository(tmp_path / "sync-sight-then-version.db")
    _setup(repo)
    root_ts = "1792263023.697519"
    sha = "sha-sight-first-root"
    apply_change_rows(
        repo,
        [
            {
                "hlc": "2-0-dev1",
                "device_id": "dev1",
                "entity": "sighting",
                "entity_key": f"C09J9G50PSQ|{root_ts}|{sha}|dev1|sync",
                "op": "upsert",
                "payload_json": {
                    "channel_id": "C09J9G50PSQ",
                    "ts": root_ts,
                    "content_sha256": sha,
                    "device_id": "dev1",
                    "source": "sync",
                    "first_seen": "2026-11-08T12:00:00Z",
                    "last_seen": "2026-11-08T12:00:00Z",
                    "snapshot_id": "snap1",
                    "state_sha256": "s",
                },
            }
        ],
    )
    apply_change_rows(
        repo,
        [
            {
                "hlc": "3-0-dev1",
                "device_id": "dev1",
                "entity": "message_version",
                "entity_key": f"C09J9G50PSQ|{root_ts}|{sha}",
                "op": "upsert",
                "payload_json": {
                    "channel_id": "C09J9G50PSQ",
                    "ts": root_ts,
                    "workspace_key": "E0AAXJ1125B",
                    "content_sha256": sha,
                    "source_rank": 100,
                    "user_id": "U1",
                    "text": "root",
                    "search_text": "root",
                    "raw": {
                        "ts": root_ts,
                        "text": "root",
                        "user": "U1",
                        "reply_count": 5,
                        "latest_reply": "1792263100.000001",
                    },
                    "source": "sync",
                    "reply_count": 5,
                    "latest_reply": "1792263100.000001",
                },
            }
        ],
    )
    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr is not None
    assert thr["reply_count_reported"] == 5
    assert thr["reply_count_observed_at"] is None
    assert thr["reply_count_last_seen"] is None
    # Dated count=6 at t2 must still apply (watermark not advanced by sighting).
    apply_change_rows(
        repo,
        [
            {
                "hlc": "4-0-dev1",
                "device_id": "dev1",
                "entity": "message_version",
                "entity_key": f"C09J9G50PSQ|{root_ts}|sha-dated-6",
                "op": "upsert",
                "payload_json": {
                    "channel_id": "C09J9G50PSQ",
                    "ts": root_ts,
                    "workspace_key": "E0AAXJ1125B",
                    "content_sha256": "sha-dated-6",
                    "source_rank": 100,
                    "user_id": "U1",
                    "text": "root",
                    "search_text": "root",
                    "raw": {"ts": root_ts, "text": "root", "user": "U1", "reply_count": 6},
                    "source": "sync",
                    "reply_count": 6,
                    "latest_reply": "1792263100.000001",
                    "first_seen": "2026-11-07T12:00:00Z",
                    "last_seen": "2026-11-07T12:00:00Z",
                },
            }
        ],
    )
    thr2 = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr2["reply_count_reported"] == 6
    assert thr2["reply_count_last_seen"] == "2026-11-07T12:00:00.000000Z"
    repo.close()


def test_sighting_alone_does_not_fabricate_reply_count_observation(
    tmp_path: Path,
) -> None:
    """Reply sightings must not invent thread_observations / advance watermarks."""
    from slack_cache_mcp.sync.apply import apply_change_rows

    repo = SqliteRepository(tmp_path / "sight-no-fab.db")
    _setup(repo)
    root_ts = "1792263023.697519"
    reply_ts = "1792263100.000001"
    root_sha = "sha-root-count5"
    reply_sha = "sha-reply-only"
    # Undated root version with count=5 (pending observation).
    apply_change_rows(
        repo,
        [
            {
                "hlc": "2-0-dev1",
                "device_id": "dev1",
                "entity": "message_version",
                "entity_key": f"C09J9G50PSQ|{root_ts}|{root_sha}",
                "op": "upsert",
                "payload_json": {
                    "channel_id": "C09J9G50PSQ",
                    "ts": root_ts,
                    "workspace_key": "E0AAXJ1125B",
                    "content_sha256": root_sha,
                    "source_rank": 100,
                    "user_id": "U1",
                    "text": "root",
                    "search_text": "root",
                    "raw": {"ts": root_ts, "text": "root", "user": "U1", "reply_count": 5},
                    "source": "sync",
                    "reply_count": 5,
                    "latest_reply": reply_ts,
                },
            }
        ],
    )
    thr = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr["reply_count_reported"] == 5
    assert thr["reply_count_observed_at"] is None

    # Reply version + sighting at t3 must not invent a count=5 observation.
    apply_change_rows(
        repo,
        [
            {
                "hlc": "3-0-dev1",
                "device_id": "dev1",
                "entity": "message_version",
                "entity_key": f"C09J9G50PSQ|{reply_ts}|{reply_sha}",
                "op": "upsert",
                "payload_json": {
                    "channel_id": "C09J9G50PSQ",
                    "ts": reply_ts,
                    "workspace_key": "E0AAXJ1125B",
                    "content_sha256": reply_sha,
                    "source_rank": 100,
                    "user_id": "U2",
                    "thread_ts": root_ts,
                    "text": "reply",
                    "search_text": "reply",
                    "raw": {"ts": reply_ts, "text": "reply", "user": "U2", "thread_ts": root_ts},
                    "source": "sync",
                },
            },
            {
                "hlc": "3-1-dev1",
                "device_id": "dev1",
                "entity": "sighting",
                "entity_key": f"C09J9G50PSQ|{reply_ts}|{reply_sha}|dev1|sync",
                "op": "upsert",
                "payload_json": {
                    "channel_id": "C09J9G50PSQ",
                    "ts": reply_ts,
                    "content_sha256": reply_sha,
                    "device_id": "dev1",
                    "source": "sync",
                    "first_seen": "2026-11-08T12:00:00Z",
                    "last_seen": "2026-11-08T12:00:00Z",
                    "snapshot_id": "snap1",
                    "state_sha256": "s",
                },
            },
        ],
    )
    thr2 = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr2["reply_count_reported"] == 5
    assert thr2["reply_count_observed_at"] is None
    assert thr2["reply_count_last_seen"] is None

    # Dated root observation with count=7 at t2 must still apply (watermark clear).
    apply_change_rows(
        repo,
        [
            {
                "hlc": "4-0-dev1",
                "device_id": "dev1",
                "entity": "message_version",
                "entity_key": f"C09J9G50PSQ|{root_ts}|sha-root-count7",
                "op": "upsert",
                "payload_json": {
                    "channel_id": "C09J9G50PSQ",
                    "ts": root_ts,
                    "workspace_key": "E0AAXJ1125B",
                    "content_sha256": "sha-root-count7",
                    "source_rank": 100,
                    "user_id": "U1",
                    "text": "root",
                    "search_text": "root",
                    "raw": {"ts": root_ts, "text": "root", "user": "U1", "reply_count": 7},
                    "source": "sync",
                    "reply_count": 7,
                    "latest_reply": reply_ts,
                    "first_seen": "2026-11-07T12:00:00Z",
                    "last_seen": "2026-11-07T12:00:00Z",
                },
            }
        ],
    )
    thr3 = repo.get_thread("C09J9G50PSQ", root_ts)
    assert thr3["reply_count_reported"] == 7
    assert thr3["reply_count_last_seen"] == "2026-11-07T12:00:00.000000Z"
    repo.close()


def test_reply_count_last_seen_backfill_on_upgrade(tmp_path: Path) -> None:
    """Seed watermark as max(observed_at, max count-observation observed_at)."""
    db = tmp_path / "wm-backfill.db"
    repo = SqliteRepository(db)
    _setup(repo)
    root_ts = "1792263023.697519"
    # Change timestamp older than a later unchanged-count observation.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          subscribed, last_reply_ts, updated_hlc, coverage_state,
          reply_count_observed_at, reply_count_last_seen
        ) VALUES (?, ?, 5, 0, NULL, NULL, '1-0-dev1', 'never_opened', ?, NULL)
        """,
        ("C09J9G50PSQ", root_ts, "2026-11-05T12:00:00.000000Z"),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply,
          reply_users_json, observed_at, source
        ) VALUES
          (?, ?, 5, NULL, NULL, '2026-11-05T12:00:00.000000Z', 'sync'),
          (?, ?, 5, NULL, NULL, '2026-11-07T12:00:00.000000Z', 'sync')
        """,
        ("C09J9G50PSQ", root_ts, "C09J9G50PSQ", root_ts),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key IN ("
        "'reply_count_last_seen_backfill_v6', 'reply_count_last_seen_backfill_v7',"
        "'reply_count_last_seen_backfill_v8')"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    repo2 = SqliteRepository(db)
    row = repo2._conn.execute(  # noqa: SLF001
        "SELECT reply_count_last_seen FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", root_ts),
    ).fetchone()
    assert row is not None
    # Must prefer later count observation over older reply_count_observed_at.
    assert row["reply_count_last_seen"] == "2026-11-07T12:00:00.000000Z"
    assert repo2.get_meta("reply_count_last_seen_backfill_v8") == "1"
    repo2.close()


def test_older_threads_active_via_count_observation_in_window(
    tmp_path: Path,
) -> None:
    """Count observations alone must NOT mark older threads active (issue #15)."""
    repo = SqliteRepository(tmp_path / "older-count.db")
    _setup(repo)
    root_ts = "1760000000.000001"  # ~2025-10-09
    # Seed older root with no captured replies and no last_reply_ts in window.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          subscribed, last_reply_ts, updated_hlc, coverage_state,
          reply_count_observed_at, reply_count_last_seen
        ) VALUES (?, ?, 3, 0, NULL, NULL, '1-0-dev1', 'never_opened',
                  '2025-11-15T12:00:00Z', '2025-11-15T12:00:00Z')
        """,
        ("C09J9G50PSQ", root_ts),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply,
          reply_users_json, observed_at, source
        ) VALUES
          (?, ?, 0, NULL, NULL, '2025-11-02T12:00:00.000000Z', 'desktop'),
          (?, ?, 3, NULL, NULL, '2025-11-15T12:00:00.000000Z', 'desktop')
        """,
        ("C09J9G50PSQ", root_ts, "C09J9G50PSQ", root_ts),
    )
    repo._conn.commit()  # noqa: SLF001
    st = repo.stats(
        "legora",
        since="2025-11-01T00:00:00Z",
        until="2025-12-01T00:00:00Z",
    )
    assert st["older_threads_active"] == 0
    assert st["older_threads_captured_replies"] == 0
    assert st["older_threads_missing_replies"] == 0
    repo.close()


def test_unchanged_count_observation_not_period_activity(tmp_path: Path) -> None:
    """Repeated same reply_count in-window is not older-thread activity."""
    repo = SqliteRepository(tmp_path / "older-unchanged.db")
    _setup(repo)
    root_ts = "1760000000.000002"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          subscribed, last_reply_ts, updated_hlc, coverage_state,
          reply_count_observed_at, reply_count_last_seen
        ) VALUES (?, ?, 3, 0, NULL, NULL, '1-0-dev1', 'never_opened',
                  '2025-10-15T12:00:00Z', '2025-11-15T12:00:00Z')
        """,
        ("C09J9G50PSQ", root_ts),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply,
          reply_users_json, observed_at, source
        ) VALUES
          (?, ?, 3, NULL, NULL, '2025-10-15T12:00:00.000000Z', 'desktop'),
          (?, ?, 3, NULL, NULL, '2025-11-15T12:00:00.000000Z', 'desktop')
        """,
        ("C09J9G50PSQ", root_ts, "C09J9G50PSQ", root_ts),
    )
    repo._conn.commit()  # noqa: SLF001
    st = repo.stats(
        "legora",
        since="2025-11-01T00:00:00Z",
        until="2025-12-01T00:00:00Z",
    )
    assert st["older_threads_active"] == 0
    repo.close()


def test_no_replies_coverage_and_stats_total(tmp_path: Path) -> None:
    """Standalone posts are no_replies and excluded from threads_started.total."""
    repo = SqliteRepository(tmp_path / "no-replies.db")
    _setup(repo)
    # Standalone: reply_count=0, no users, no latest_reply.
    repo.ingest_observation(
        _msg("C09J9G50PSQ", "1794000000.000001", "standalone", reply_count=0),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-15T00:00:00Z",
        hlc="2-0-dev1",
    )
    # Real never_opened: evidence of replies, nothing captured.
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            "1794000100.000002",
            "threaded",
            reply_count=3,
            latest_reply="1794000200.000003",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-11-15T01:00:00Z",
        hlc="3-0-dev1",
    )
    thr0 = repo.get_thread("C09J9G50PSQ", "1794000000.000001")
    assert thr0["coverage_state"] == "no_replies"
    thr1 = repo.get_thread("C09J9G50PSQ", "1794000100.000002")
    assert thr1["coverage_state"] == "never_opened"
    st = repo.stats(
        "legora",
        since="2026-11-01T00:00:00Z",
        until="2026-12-01T00:00:00Z",
    )
    assert st["threads_started"]["no_replies"] >= 1
    assert st["threads_started"]["never_opened"] >= 1
    assert st["threads_started"]["total"] == (
        st["threads_started"]["complete"]
        + st["threads_started"]["partial"]
        + st["threads_started"]["never_opened"]
        + st["threads_started"]["stale"]
    )
    assert st["threads_started"]["total"] == st["threads_started"]["never_opened"]
    repo.close()


def test_missing_min_from_started_and_older_last_reply(tmp_path: Path) -> None:
    """missing_min sums started gaps + 1 per older in-window uncaptured last_reply."""
    repo = SqliteRepository(tmp_path / "missing-min.db")
    _setup(repo)
    # Started in window with gap 4.
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            "1762500000.000010",  # ~2025-11-07
            "nov root",
            reply_count=4,
            latest_reply="1762501000.000014",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2025-11-07T12:00:00Z",
        hlc="2-0-dev1",
    )
    # Older thread: last_reply in window, not captured → min +1, max + full gap.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          subscribed, last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 5, 0, NULL, ?, '1-0-dev1', 'never_opened')
        """,
        ("C09J9G50PSQ", "1760000000.000001", "1762500000.000099"),
    )
    repo._conn.commit()  # noqa: SLF001
    st = repo.stats(
        "legora",
        since="2025-11-01T00:00:00Z",
        until="2025-12-01T00:00:00Z",
        detail=True,
    )
    assert st["missing_replies"]["min"] == 4 + 1
    assert st["missing_replies"]["max"] == 4 + 5
    assert st["older_threads_active"] == 1
    assert isinstance(st["missing_replies"].get("detail"), list)
    assert len(st["missing_replies"]["detail"]) >= 2
    repo.close()


def test_exclude_system_subtypes_filters_threads_and_always_counts_system(
    tmp_path: Path,
) -> None:
    """system_subtype_messages always counted; exclude flag filters threads_started."""
    repo = SqliteRepository(tmp_path / "sys.db")
    _setup(repo)

    def _ingest(ts: str, text: str, *, subtype: str | None = None, **kw: object) -> None:
        obs = _msg("C09J9G50PSQ", ts, text, **kw)  # type: ignore[arg-type]
        if subtype:
            obs.subtype = subtype
            obs.raw["subtype"] = subtype
            obs.content_sha256 = content_sha256(obs.raw)
        repo.ingest_observation(
            obs,
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s",
            seen_at="2026-11-15T00:00:00Z",
            hlc="9-0-dev1",
        )

    _ingest("1794000000.000001", "hello")
    _ingest("1794000001.000002", "join", subtype="channel_join", reply_count=0)
    _ingest(
        "1794000002.000003",
        "thread",
        reply_count=2,
        latest_reply="1794000003.000004",
    )

    st = repo.stats(
        "legora",
        since="2026-11-01T00:00:00Z",
        until="2026-12-01T00:00:00Z",
    )
    assert st["system_subtype_messages"] >= 1
    st_ex = repo.stats(
        "legora",
        since="2026-11-01T00:00:00Z",
        until="2026-12-01T00:00:00Z",
        exclude_system_subtypes=True,
    )
    assert st_ex["system_subtype_messages"] >= 1
    assert st_ex["top_level"] < st["top_level"]
    # channel_join standalone excluded from threads when flag set
    assert st_ex["threads_started"]["no_replies"] < st["threads_started"]["no_replies"] or (
        st_ex["threads_started"]["no_replies"] == 0
    )
    repo.close()


def test_export_excludes_edit_artifacts(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "export.db")
    _setup(repo)
    real = _msg("C09J9G50PSQ", "1794000100.000010", "edited-msg")
    real.edited_ts = "1794000200.000000"
    real.raw["edited"] = {"ts": "1794000200.000000", "user": "U1"}
    real.content_sha256 = content_sha256(real.raw)
    repo.ingest_observation(
        real,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-15T00:00:00Z",
        hlc="10-0-dev1",
    )
    phantom = _msg("C09J9G50PSQ", "1794000200.000000", "")
    phantom.raw = {"ts": "1794000200.000000", "user": "U1"}
    phantom.content_sha256 = content_sha256(phantom.raw)
    repo.ingest_observation(
        phantom,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-11-15T00:00:00Z",
        hlc="11-0-dev1",
    )
    exported = repo.list_messages_for_export(workspace="E0AAXJ1125B")
    assert all(int(m.get("is_edit_artifact") or 0) == 0 for m in exported)
    assert not any(m["ts"] == "1794000200.000000" for m in exported)
    repo.close()
