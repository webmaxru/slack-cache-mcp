"""Issue #12 P2: empty text, hashing, bots, historical error classes."""

from __future__ import annotations

from pathlib import Path

from slack_cache_mcp.desktop.chromium.leveldb_records import decode_record_value
from slack_cache_mcp.desktop.slack.redux import observation_from_message
from slack_cache_mcp.domain.models import Channel, Workspace
from slack_cache_mcp.ingest.hashing import content_sha256, search_text_from_message
from slack_cache_mcp.store.sqlite.repo import SqliteRepository


def test_hash_ignores_volatile_edited_and_block_noise() -> None:
    a = {
        "ts": "1794504882.002749",
        "text": "same text",
        "user": "U1",
        "blocks": [
            {
                "type": "rich_text",
                "block_id": "abc",
                "elements": [
                    {"type": "rich_text_section", "elements": [{"type": "text", "text": "same text"}]}
                ],
            }
        ],
    }
    b = {
        "ts": "1794504882.002749",
        "text": "same text",
        "user": "U1",
        "blocks": [
            {
                "type": "rich_text",
                "block_id": "DIFFERENT",
                "elements": [
                    {"type": "rich_text_section", "elements": [{"type": "text", "text": "same text"}]}
                ],
            }
        ],
        "client_msg_id": "x-y-z",
        "edited": {"ts": "1.0", "user": "U1"},
    }
    c = {
        "ts": "1794504882.002749",
        "text": "same text",
        "user": "U1",
        "blocks": [
            {
                "type": "rich_text",
                "block_id": "zzz",
                "elements": [
                    {"type": "rich_text_section", "elements": [{"type": "text", "text": "same text"}]}
                ],
            }
        ],
        "edited": {"ts": "1.0", "user": "UOTHER"},
    }
    # Without edited.ts, a should match itself regardless of block_id / client_msg_id
    a2 = dict(a)
    a2["blocks"] = [
        {
            "type": "rich_text",
            "block_id": "other",
            "elements": [
                {"type": "rich_text_section", "elements": [{"type": "text", "text": "same text"}]}
            ],
        }
    ]
    assert content_sha256(a) == content_sha256(a2)
    # Same edited.ts → same hash even if edited.user differs
    assert content_sha256(b) == content_sha256(c)


def test_search_text_from_blocks_and_files() -> None:
    msg = {
        "ts": "1794251597.583869",
        "user": "U0BUSMUU1U5",
        "text": "",
        "blocks": [
            {
                "type": "rich_text",
                "elements": [
                    {
                        "type": "rich_text_section",
                        "elements": [{"type": "text", "text": "from blocks"}],
                    }
                ],
            }
        ],
        "files": [{"id": "F1", "title": "doc.pdf", "name": "doc.pdf"}],
    }
    st = search_text_from_message(msg)
    assert "from blocks" in st
    assert "doc.pdf" in st
    obs = observation_from_message(
        msg, channel_id="C09J9G50PSQ", workspace_key="E0AAXJ1125B", source="redux.messages"
    )
    assert obs is not None
    assert obs.text == "from blocks"
    assert obs.file_ids == ["F1"]
    assert obs.content_kind in {"blocks", "text+file", "file"}


def test_rich_text_mentions_hash_and_fallback() -> None:
    """Mention-only blocks must hash distinctly and produce @U / #C fallback text."""
    mention_a = {
        "ts": "1794251597.583869",
        "user": "U1",
        "text": "",
        "blocks": [
            {
                "type": "rich_text",
                "elements": [
                    {
                        "type": "rich_text_section",
                        "elements": [{"type": "user", "user_id": "U01AAA"}],
                    }
                ],
            }
        ],
    }
    mention_b = {
        "ts": "1794251597.583869",
        "user": "U1",
        "text": "",
        "blocks": [
            {
                "type": "rich_text",
                "elements": [
                    {
                        "type": "rich_text_section",
                        "elements": [{"type": "user", "user_id": "U01BBB"}],
                    }
                ],
            }
        ],
    }
    assert content_sha256(mention_a) != content_sha256(mention_b)
    assert "@U01AAA" in search_text_from_message(mention_a)
    obs = observation_from_message(
        mention_a,
        channel_id="C09J9G50PSQ",
        workspace_key="E0AAXJ1125B",
        source="redux.messages",
    )
    assert obs is not None
    assert "@U01AAA" in obs.text


def test_rich_text_url_only_hash_and_fallback() -> None:
    """URL-only rich_text links must hash and fall back without empty text."""
    link_a = {
        "ts": "1794251597.583869",
        "user": "U1",
        "text": "",
        "blocks": [
            {
                "type": "rich_text",
                "elements": [
                    {
                        "type": "rich_text_section",
                        "elements": [{"type": "link", "url": "https://example.com/a"}],
                    }
                ],
            }
        ],
    }
    link_b = {
        "ts": "1794251597.583869",
        "user": "U1",
        "text": "",
        "blocks": [
            {
                "type": "rich_text",
                "elements": [
                    {
                        "type": "rich_text_section",
                        "elements": [{"type": "link", "url": "https://example.com/b"}],
                    }
                ],
            }
        ],
    }
    assert content_sha256(link_a) != content_sha256(link_b)
    assert "https://example.com/a" in search_text_from_message(link_a)
    obs = observation_from_message(
        link_a,
        channel_id="C09J9G50PSQ",
        workspace_key="E0AAXJ1125B",
        source="redux.messages",
    )
    assert obs is not None
    assert "https://example.com/a" in obs.text


def test_bot_message_fields() -> None:
    msg = {
        "ts": "1793005213.420059",
        "user": "USLACK",
        "bot_id": "BBOT1",
        "username": "AlertBot",
        "text": "",
        "type": "message",
        "blocks": [
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": "bot says hi"},
            }
        ],
    }
    obs = observation_from_message(
        msg, channel_id="D0CBY06QR8B", workspace_key="E01JHFK2BF0", source="redux.messages"
    )
    assert obs is not None
    assert obs.bot_id == "BBOT1"
    assert obs.username == "AlertBot"
    assert "bot says hi" in obs.text


def test_bot_projected_to_messages(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "t.db")
    repo.upsert_device("dev1", "test")
    repo.upsert_source("src1", "dev1", "desktop", "/tmp/x", None)
    repo.begin_snapshot("snap1", "src1", "test")
    repo.upsert_workspace(
        Workspace(
            workspace_key="E01JHFK2BF0",
            team_id="T1",
            enterprise_id="E01JHFK2BF0",
            name="Spotify",
            domain="spotify",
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
            channel_id="D0CBY06QR8B",
            workspace_key="E01JHFK2BF0",
            context_team_id=None,
            name=None,
            kind="im",
            is_ext_shared=False,
            is_archived=False,
            is_member=True,
            topic=None,
            purpose=None,
            im_user_id="USLACK",
            raw={},
        ),
        "1-0-dev1",
        "2026-11-01T00:00:00Z",
        device_id="dev1",
    )
    msg = {
        "ts": "1793005213.420059",
        "user": "USLACK",
        "bot_id": "BBOT1",
        "username": "AlertBot",
        "text": "",
        "type": "message",
        "blocks": [
            {"type": "section", "text": {"type": "mrkdwn", "text": "deploy done"}},
        ],
    }
    obs = observation_from_message(
        msg, channel_id="D0CBY06QR8B", workspace_key="E01JHFK2BF0", source="redux.messages"
    )
    assert obs is not None
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-01T00:00:00Z",
        hlc="2-0-dev1",
    )
    got = repo.get_message(channel="D0CBY06QR8B", ts="1793005213.420059")
    assert got is not None
    assert got["bot_id"] == "BBOT1"
    assert "deploy done" in got["text"]
    assert got.get("content_kind")
    repo.close()


def test_deleted_no_value_classified() -> None:
    val, err = decode_record_value(b"")
    assert val is None
    assert err == "empty"


def test_historical_error_classes_in_cache_status(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "t.db")
    repo.upsert_device("dev1", "test")
    repo.upsert_source("src1", "dev1", "desktop", "/tmp/x", None)
    repo.begin_snapshot("snap1", "src1", "test")
    repo.record_source_yield(
        "snap1",
        "idb.historical",
        errors=100,
        extras={"error_classes": {"deleted_no_value": 90, "ValueError": 10}},
    )
    repo.finish_snapshot(
        "snap1",
        files_copied=0,
        bytes_copied=0,
        states_decoded=0,
        decode_errors=100,
        stats_json="{}",
    )
    status = repo.cache_status()
    classes = {c["class"]: c["count"] for c in status["historical_error_classes"]}
    assert classes.get("deleted_no_value") == 90
    assert classes.get("ValueError") == 10
    repo.close()
