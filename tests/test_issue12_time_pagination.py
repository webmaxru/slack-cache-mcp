"""Issue #12 P0-2 / P0-3: shared time parser + read_channel pagination."""

from __future__ import annotations

from pathlib import Path

from slack_cache_mcp.domain.models import Channel, MessageObservation, Workspace
from slack_cache_mcp.ingest.hashing import content_sha256, normalize_ts
from slack_cache_mcp.search.query import parse_during_bounds
from slack_cache_mcp.store.sqlite.repo import SqliteRepository
from slack_cache_mcp.timeparse import parse_time_param


def _setup(repo: SqliteRepository, channel: str = "C09J9G50PSQ") -> None:
    repo.upsert_device("dev1", "test")
    repo.upsert_source("src1", "dev1", "desktop", "/tmp/x", None)
    repo.begin_snapshot("snap1", "src1", "test")
    repo.upsert_workspace(
        Workspace(
            workspace_key="E0AAXJ1125B",
            team_id="T1",
            enterprise_id="E0AAXJ1125B",
            name="LEGORA",
            domain="legora",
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
            channel_id=channel,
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


def _ingest(repo: SqliteRepository, channel: str, ts: str, text: str) -> None:
    raw = {"ts": ts, "text": text, "user": "U1", "type": "message"}
    obs = MessageObservation(
        channel_id=channel,
        ts=normalize_ts(ts),
        workspace_key="E0AAXJ1125B",
        user_id="U1",
        thread_ts=None,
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
    )
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-01T00:00:00Z",
        hlc="2-0-dev1",
    )


def test_read_channel_parses_iso_since(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "t.db")
    _setup(repo)
    # Sept message (before Nov)
    _ingest(repo, "C09J9G50PSQ", "1788959606.961449", "sept")
    # Nov message
    _ingest(repo, "C09J9G50PSQ", "1795544501.052959", "nov")

    page = repo.read_channel(
        "C09J9G50PSQ",
        since="2026-11-01",
        order="oldest",
        tz="UTC",
    )
    assert "resolved" in page
    assert page["resolved"]["since"] == "1793491200.000000"
    ts_set = {m["ts"] for m in page["messages"]}
    assert "1788959606.961449" not in ts_set
    assert "1795544501.052959" in ts_set

    # after alias works the same
    page2 = repo.read_channel(
        "C09J9G50PSQ",
        after="2026-11-01T00:00:00Z",
        order="oldest",
    )
    assert {m["ts"] for m in page2["messages"]} == ts_set
    repo.close()


def test_during_year_accepts_offset_tz() -> None:
    """during:YYYY with tz=+01:00 must not raise ZoneInfoNotFoundError (Copilot P2)."""
    start, end = parse_during_bounds("2026", tz="+01:00")
    assert end > start
    # 2026-01-01T00:00:00+01:00 == 2025-12-31T23:00:00Z
    assert abs(start - 1767222000.0) < 1.0


def test_read_channel_rejects_bad_time(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "t.db")
    _setup(repo)
    try:
        repo.read_channel("C09J9G50PSQ", since="not-a-date")
        raise AssertionError("expected ValueError")
    except ValueError:
        pass
    repo.close()


def test_pagination_no_duplicates(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "t.db")
    ch = "C09J9G50PSQ"
    _setup(repo, ch)
    # 25 synthetic messages
    for i in range(25):
        ts = f"{1790000000 + i}.000000"
        _ingest(repo, ch, ts, f"m{i}")

    seen_oldest: list[str] = []
    cursor = None
    while True:
        page = repo.read_channel(ch, order="oldest", limit=7, cursor=cursor)
        seen_oldest.extend(m["ts"] for m in page["messages"])
        if not page["has_more"]:
            break
        cursor = page["next_cursor"]
        assert cursor

    seen_newest: list[str] = []
    cursor = None
    while True:
        page = repo.read_channel(ch, order="newest", limit=7, cursor=cursor)
        seen_newest.extend(m["ts"] for m in page["messages"])
        if not page["has_more"]:
            break
        cursor = page["next_cursor"]

    assert len(seen_oldest) == 25
    assert len(set(seen_oldest)) == 25
    assert len(seen_newest) == 25
    assert len(set(seen_newest)) == 25
    assert set(seen_oldest) == set(seen_newest)
    # Cursor paging with since=<last ts> inclusive must not duplicate when using cursor
    first = repo.read_channel(ch, order="oldest", limit=5)
    last_ts = first["messages"][-1]["ts"]
    # Inclusive since alone would re-include last_ts; cursor must skip it.
    page = repo.read_channel(
        ch, order="oldest", limit=5, since=last_ts, cursor=first["next_cursor"]
    )
    assert last_ts not in {m["ts"] for m in page["messages"]}
    repo.close()


def test_paris_tz_bound() -> None:
    # Acceptance window: since=2026-11-01T00:00:00+01:00 → 1793487600
    b = parse_time_param("2026-11-01T00:00:00+01:00")
    assert int(b.epoch) == 1793487600
    naive = parse_time_param("2026-11-01T00:00:00", tz="+01:00")
    assert int(naive.epoch) == 1793487600
