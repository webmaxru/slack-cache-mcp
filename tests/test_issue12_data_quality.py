"""Issue #12/#15 P2: empty text, hashing, bots, files, historical error classes."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from slack_cache_mcp.desktop.chromium.leveldb_records import decode_record_value
from slack_cache_mcp.desktop.slack.redux import extract_files, observation_from_message
from slack_cache_mcp.domain.models import Channel, FileMeta, Workspace
from slack_cache_mcp.ingest.hashing import (
    content_kind_from_message,
    content_sha256,
    search_text_from_message,
    text_fallback_from_message,
)
from slack_cache_mcp.store.sqlite.repo import SqliteRepository
from slack_cache_mcp.sync.apply import apply_change_rows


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


def test_hash_ignores_username_and_whisper_and_attachment_fallback() -> None:
    """Issue #15 P1-6: same text/blocks/files/edited_ts but different username → same hash."""
    base = {
        "ts": "1794504882.002749",
        "text": "same text",
        "user": "U1",
        "bot_id": "B1",
        "blocks": [
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": "same text"},
            }
        ],
        "files": [{"id": "F1"}],
        "edited": {"ts": "2.0", "user": "U1"},
        "attachments": [{"fallback": "noise-a", "text": "att"}],
    }
    noisy = dict(base)
    noisy["username"] = "DisplayNameA"
    noisy["whisper_cc"] = {"x": 1}
    noisy["attachments"] = [{"fallback": "noise-b", "text": "att"}]
    assert content_sha256(base) == content_sha256(noisy)
    # Real content change still diverges
    changed = dict(base)
    changed["text"] = "different"
    assert content_sha256(base) != content_sha256(changed)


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
        extras={
            "error_classes": {"deleted_no_value": 90, "ValueError": 10},
            "hard_errors": 10,
        },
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


def test_unknown_attachment_content_kind_without_files() -> None:
    msg = {"ts": "1794251597.583869", "user": "U0BUSMUU1U5", "text": "", "type": "message"}
    assert content_kind_from_message(msg) == "unknown_attachment"
    obs = observation_from_message(
        msg, channel_id="C09J9G50PSQ", workspace_key="E0AAXJ1125B", source="redux.messages"
    )
    assert obs is not None
    assert obs.content_kind == "unknown_attachment"
    assert obs.file_ids == []


def test_file_only_message_links_message_files(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "t.db")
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
            channel_id="C09J9G50PSQ",
            workspace_key="E0AAXJ1125B",
            context_team_id=None,
            name="general",
            kind="channel",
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
    msg = {
        "ts": "1794251597.583869",
        "user": "U0BUSMUU1U5",
        "text": "",
        "type": "message",
        "files": [{"id": "FFILE1", "name": "a.pdf", "title": "a.pdf", "created": 1794251597}],
    }
    assert content_kind_from_message(msg) == "file"
    obs = observation_from_message(
        msg, channel_id="C09J9G50PSQ", workspace_key="E0AAXJ1125B", source="redux.messages"
    )
    assert obs is not None
    assert obs.content_kind == "file"
    assert obs.file_ids == ["FFILE1"]
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-01T00:00:00Z",
        hlc="2-0-dev1",
    )
    got = repo.get_message(channel="C09J9G50PSQ", ts="1794251597.583869", versions=True)
    assert got is not None
    assert got["content_kind"] == "file"
    assert got.get("file_ids") == ["FFILE1"]
    assert got.get("versions")
    row = repo._conn.execute(
        "SELECT has_files, version_count FROM messages WHERE channel_id=? AND ts=?",
        ("C09J9G50PSQ", "1794251597.583869"),
    ).fetchone()
    assert int(row["has_files"]) == 1
    link = repo._conn.execute(
        "SELECT file_id FROM message_files WHERE channel_id=? AND ts=?",
        ("C09J9G50PSQ", "1794251597.583869"),
    ).fetchone()
    assert link is not None
    assert link["file_id"] == "FFILE1"
    frow = repo._conn.execute("SELECT created FROM files WHERE file_id=?", ("FFILE1",)).fetchone()
    assert frow is not None
    assert float(frow["created"]) == 1794251597.0
    repo.close()


def test_extract_files_sets_created() -> None:
    state = {
        "files": {
            "F9": {
                "id": "F9",
                "name": "x.png",
                "created": 1700000000,
                "user": "U1",
                "size": 12,
            }
        }
    }
    files = extract_files(state, "E1")
    assert len(files) == 1
    assert files[0].file_id == "F9"
    assert files[0].created == 1700000000.0


def test_message_version_rehash_dedupe_migration(tmp_path: Path) -> None:
    """Two raw payloads that canonicalize equal but were stored under different old hashes."""
    repo = SqliteRepository(tmp_path / "t.db")
    # Force re-run of the one-shot migration after seeding legacy rows.
    repo._conn.execute("DELETE FROM meta WHERE key LIKE 'message_version_rehash_dedupe_v7%'")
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
            channel_id="C0BN2871CBA",
            workspace_key="E01JHFK2BF0",
            context_team_id=None,
            name="alerts",
            kind="channel",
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
    channel = "C0BN2871CBA"
    ts = "1794504882.002749"
    raw_a = {
        "ts": ts,
        "text": "hello",
        "user": "U1",
        "username": "Alice",
        "whisper_cc": 1,
    }
    raw_b = {
        "ts": ts,
        "text": "hello",
        "user": "U1",
        "username": "Bob",
        "whisper_cc": 2,
    }
    new_sha = content_sha256(raw_a)
    assert new_sha == content_sha256(raw_b)
    # Legacy hashes that diverge only because they baked in username/whisper noise.
    old_a = hashlib.sha256(b"legacy-a").hexdigest()
    old_b = hashlib.sha256(b"legacy-b").hexdigest()
    assert old_a != old_b
    assert old_a != new_sha and old_b != new_sha
    for sha, raw, rank, seen in (
        (old_a, raw_a, 50, "2026-11-01T00:00:00Z"),
        (old_b, raw_b, 100, "2026-11-02T00:00:00Z"),
    ):
        repo._conn.execute(
            """
            INSERT INTO message_versions(
              channel_id, ts, content_sha256, edited_ts, is_deletion, is_partial,
              source_rank, user_id, thread_ts, subtype, text, search_text, raw_json,
              first_seen, last_seen
            ) VALUES (?, ?, ?, NULL, 0, 0, ?, ?, NULL, NULL, ?, ?, ?, ?, ?)
            """,
            (
                channel,
                ts,
                sha,
                rank,
                "U1",
                "hello",
                "hello",
                json.dumps(raw),
                seen,
                seen,
            ),
        )
        repo._conn.execute(
            """
            INSERT INTO message_sightings(
              channel_id, ts, content_sha256, device_id, source,
              first_seen, last_seen, sightings
            ) VALUES (?, ?, ?, 'dev1', 'redux.messages', ?, ?, 1)
            """,
            (channel, ts, sha, seen, seen),
        )
    repo._conn.execute(
        """
        INSERT INTO messages(
          channel_id, ts, ts_num, workspace_key, user_id, thread_ts, is_reply,
          subtype, text, search_text, current_sha256, version_count, edited_ts,
          deleted_state, has_files, has_links, first_seen, last_seen
        ) VALUES (?, ?, ?, 'E01JHFK2BF0', 'U1', NULL, 0, NULL, 'hello', 'hello',
                  ?, 2, NULL, 'none', 0, 0, '2026-11-01T00:00:00Z', '2026-11-02T00:00:00Z')
        """,
        (channel, ts, float(ts), old_b),
    )
    repo._conn.commit()
    assert (
        repo._conn.execute(
            "SELECT COUNT(*) AS c FROM message_versions WHERE channel_id=? AND ts=?",
            (channel, ts),
        ).fetchone()["c"]
        == 2
    )

    repo._backfill_message_version_rehash_dedupe_v7()

    vers = repo._conn.execute(
        "SELECT content_sha256, source_rank FROM message_versions WHERE channel_id=? AND ts=?",
        (channel, ts),
    ).fetchall()
    assert len(vers) == 1
    assert vers[0]["content_sha256"] == new_sha
    assert int(vers[0]["source_rank"]) == 100
    sights = repo._conn.execute(
        "SELECT content_sha256, sightings FROM message_sightings WHERE channel_id=? AND ts=?",
        (channel, ts),
    ).fetchall()
    assert len(sights) == 1
    assert sights[0]["content_sha256"] == new_sha
    assert int(sights[0]["sightings"]) == 2
    msg = repo.get_message(channel=channel, ts=ts, versions=True)
    assert msg is not None
    assert msg["version_count"] == 1
    assert len(msg["versions"]) == 1
    assert msg["versions"][0]["content_sha256"] == new_sha
    cur = repo._conn.execute(
        "SELECT current_sha256, version_count FROM messages WHERE channel_id=? AND ts=?",
        (channel, ts),
    ).fetchone()
    assert cur["current_sha256"] == new_sha
    assert int(cur["version_count"]) == 1
    assert repo.get_meta("message_version_rehash_dedupe_v7") == "1"
    repo.close()


def test_text_fallback_includes_attachment_fallback() -> None:
    """Display text keeps attachment fallback; hashing still ignores it."""
    msg = {
        "ts": "1.0",
        "user": "U1",
        "text": "",
        "attachments": [{"fallback": "Shared a file", "title": ""}],
    }
    assert text_fallback_from_message(msg) == "Shared a file"
    # Hashing ignores fallback-only attachments (no attachments_text key).
    assert content_sha256(msg) == content_sha256(
        {"ts": "1.0", "user": "U1", "text": "", "attachments": [{"fallback": "other"}]}
    )


def test_partial_file_ref_preserves_existing_metadata(tmp_path: Path) -> None:
    """ID-only reproject must not erase previously stored file raw_json / columns."""
    repo = SqliteRepository(tmp_path / "files.db")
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
            channel_id="C09J9G50PSQ",
            workspace_key="E0AAXJ1125B",
            context_team_id=None,
            name="general",
            kind="channel",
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
    full = {
        "id": "F1",
        "name": "doc.pdf",
        "title": "doc",
        "user": "U9",
        "mimetype": "application/pdf",
        "filetype": "pdf",
        "size": 42,
        "url_private": "https://files.example/doc.pdf",
    }
    repo.upsert_file(
        FileMeta(
            file_id="F1",
            workspace_key="E0AAXJ1125B",
            user_id="U9",
            name="doc.pdf",
            title="doc",
            mimetype="application/pdf",
            filetype="pdf",
            size=42,
            preview_text=None,
            raw=full,
            created=1700000000.0,
        ),
        "1-0-dev1",
        "2026-11-01T00:00:00Z",
    )
    # Message with only file_ids (no files[] metadata) — must merge, not wipe.
    msg = {
        "ts": "1794251597.583869",
        "user": "U1",
        "text": "see file",
        "type": "message",
        "file_ids": ["F1"],
    }
    obs = observation_from_message(
        msg, channel_id="C09J9G50PSQ", workspace_key="E0AAXJ1125B", source="redux.messages"
    )
    assert obs is not None
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-02T00:00:00Z",
        hlc="2-0-dev1",
    )
    row = repo._conn.execute(
        "SELECT name, user_id, mimetype, filetype, size, raw_json FROM files WHERE file_id=?",
        ("F1",),
    ).fetchone()
    assert row["name"] == "doc.pdf"
    assert row["user_id"] == "U9"
    assert row["mimetype"] == "application/pdf"
    assert row["filetype"] == "pdf"
    assert int(row["size"]) == 42
    stored = json.loads(row["raw_json"])
    assert stored.get("url_private") == "https://files.example/doc.pdf"
    repo.close()


def test_upsert_file_enriches_nullable_columns(tmp_path: Path) -> None:
    """ID-only row first, then full metadata must fill previously NULL columns."""
    repo = SqliteRepository(tmp_path / "enrich.db")
    repo.upsert_file(
        FileMeta(
            file_id="F2",
            workspace_key="E0AAXJ1125B",
            user_id=None,
            name=None,
            title=None,
            mimetype=None,
            filetype=None,
            size=None,
            preview_text=None,
            raw={"id": "F2"},
            created=None,
        ),
        "1-0-dev1",
        "2026-11-01T00:00:00Z",
    )
    repo.upsert_file(
        FileMeta(
            file_id="F2",
            workspace_key="E0AAXJ1125B",
            user_id="U2",
            name="x.png",
            title="x",
            mimetype="image/png",
            filetype="png",
            size=99,
            preview_text=None,
            raw={
                "id": "F2",
                "user": "U2",
                "name": "x.png",
                "mimetype": "image/png",
                "filetype": "png",
                "size": 99,
            },
            created=1700000001.0,
        ),
        "2-0-dev1",
        "2026-11-02T00:00:00Z",
    )
    row = repo._conn.execute(
        "SELECT user_id, name, mimetype, filetype, size FROM files WHERE file_id=?",
        ("F2",),
    ).fetchone()
    assert row["user_id"] == "U2"
    assert row["name"] == "x.png"
    assert row["mimetype"] == "image/png"
    assert row["filetype"] == "png"
    assert int(row["size"]) == 99
    repo.close()


def test_rehash_migration_reprojects_unchanged_hashes(tmp_path: Path) -> None:
    """Legacy empty messages with already-canonical hashes still reproject."""
    repo = SqliteRepository(tmp_path / "reproj.db")
    repo._conn.execute("DELETE FROM meta WHERE key LIKE 'message_version_rehash_dedupe_v7%'")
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
            channel_id="C09J9G50PSQ",
            workspace_key="E0AAXJ1125B",
            context_team_id=None,
            name="general",
            kind="channel",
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
    raw = {"ts": "1794251597.583869", "user": "U1", "text": "", "type": "message"}
    sha = content_sha256(raw)
    repo._conn.execute(
        """
        INSERT INTO message_versions(
          channel_id, ts, content_sha256, edited_ts, is_deletion, is_partial,
          source_rank, user_id, thread_ts, subtype, text, search_text, raw_json,
          first_seen, last_seen
        ) VALUES (?, ?, ?, NULL, 0, 0, 100, 'U1', NULL, NULL, '', '', ?, ?, ?)
        """,
        (
            "C09J9G50PSQ",
            "1794251597.583869",
            sha,
            json.dumps(raw),
            "2026-11-01T00:00:00Z",
            "2026-11-01T00:00:00Z",
        ),
    )
    repo._conn.execute(
        """
        INSERT INTO messages(
          channel_id, ts, ts_num, workspace_key, user_id, thread_ts, is_reply,
          subtype, text, search_text, current_sha256, version_count, edited_ts,
          deleted_state, has_files, has_links, content_kind, first_seen, last_seen
        ) VALUES (?, ?, ?, 'E0AAXJ1125B', 'U1', NULL, 0, NULL, '', '', ?, 1, NULL,
                  'none', 0, 0, 'empty', '2026-11-01T00:00:00Z', '2026-11-01T00:00:00Z')
        """,
        ("C09J9G50PSQ", "1794251597.583869", 1794251597.583869, sha),
    )
    repo._conn.commit()
    repo._backfill_message_version_rehash_dedupe_v7()
    got = repo.get_message(channel="C09J9G50PSQ", ts="1794251597.583869")
    assert got is not None
    assert got["content_kind"] == "unknown_attachment"
    repo.close()


def test_sync_import_canonicalizes_legacy_version_hash(tmp_path: Path) -> None:
    """Pre-v7 message_version rows rehash on import instead of duplicating."""
    repo = SqliteRepository(tmp_path / "sync-hash.db")
    repo.upsert_device("dev1", "test")
    repo.upsert_source("src1", "dev1", "desktop", "/tmp/x", None)
    repo.begin_snapshot("snap1", "src1", "test")
    repo.upsert_workspace(
        Workspace(
            workspace_key="W1",
            team_id="T1",
            enterprise_id="W1",
            name="W",
            domain="w",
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
            channel_id="C1",
            workspace_key="W1",
            context_team_id=None,
            name="general",
            kind="channel",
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
    raw = {"ts": "9.000001", "text": "hello", "user": "U1", "username": "Alice"}
    new_sha = content_sha256(raw)
    legacy_sha = hashlib.sha256(b"legacy-pre-v7").hexdigest()
    assert legacy_sha != new_sha
    # Local archive already migrated to canonical hash.
    obs = observation_from_message(
        raw, channel_id="C1", workspace_key="W1", source="redux.messages"
    )
    assert obs is not None
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-11-01T00:00:00Z",
        hlc="2-0-dev1",
        write_change_log=False,
    )
    assert (
        repo._conn.execute(
            "SELECT COUNT(*) AS c FROM message_versions WHERE channel_id='C1' AND ts='9.000001'"
        ).fetchone()["c"]
        == 1
    )
    stats = apply_change_rows(
        repo,
        [
            {
                "hlc": "3-0-PEER",
                "device_id": "PEER1",
                "entity": "message_version",
                "entity_key": f"C1|9.000001|{legacy_sha}",
                "op": "upsert",
                "payload_json": {
                    "channel_id": "C1",
                    "ts": "9.000001",
                    "workspace_key": "W1",
                    "content_sha256": legacy_sha,
                    "edited_ts": None,
                    "is_deletion": False,
                    "is_partial": False,
                    "source_rank": 50,
                    "user_id": "U1",
                    "thread_ts": None,
                    "subtype": None,
                    "text": "hello",
                    "search_text": "hello",
                    "raw": raw,
                    "source": "sync",
                    "first_seen": "2026-11-02T00:00:00Z",
                    "last_seen": "2026-11-02T00:00:00Z",
                },
            },
            {
                "hlc": "4-0-PEER",
                "device_id": "PEER1",
                "entity": "sighting",
                "entity_key": f"C1|9.000001|{legacy_sha}|PEER1|sync",
                "op": "upsert",
                "payload_json": {
                    "channel_id": "C1",
                    "ts": "9.000001",
                    "content_sha256": legacy_sha,
                    "device_id": "PEER1",
                    "source": "sync",
                    "first_seen": "2026-11-02T00:00:00Z",
                    "last_seen": "2026-11-02T00:00:00Z",
                    "snapshot_id": "peer",
                    "state_sha256": "peer",
                },
            },
        ],
    )
    assert stats["failed"] == 0
    vers = repo._conn.execute(
        "SELECT content_sha256 FROM message_versions WHERE channel_id='C1' AND ts='9.000001'"
    ).fetchall()
    assert len(vers) == 1
    assert vers[0]["content_sha256"] == new_sha
    sight = repo._conn.execute(
        """
        SELECT content_sha256 FROM message_sightings
        WHERE channel_id='C1' AND ts='9.000001' AND device_id='PEER1'
        """
    ).fetchone()
    assert sight is not None
    assert sight["content_sha256"] == new_sha
    repo.close()



def test_content_sha_alias_resolves_legacy_sighting_with_many_versions(tmp_path: Path) -> None:
    """Persisted aliases resolve old hashes even when multiple versions remain."""
    repo = SqliteRepository(tmp_path / "alias.db")
    channel = "C1"
    ts = "1794504882.002749"
    raw1 = {"ts": ts, "text": "a", "user": "U1"}
    raw2 = {"ts": ts, "text": "b", "user": "U1", "edited": {"ts": "1794504883.000000"}}
    sha1 = content_sha256(raw1)
    sha2 = content_sha256(raw2)
    assert sha1 != sha2
    old1 = hashlib.sha256(b"old-a").hexdigest()
    old2 = hashlib.sha256(b"old-b").hexdigest()
    for sha, raw in ((sha1, raw1), (sha2, raw2)):
        repo._conn.execute(
            """
            INSERT INTO message_versions(
              channel_id, ts, content_sha256, edited_ts, is_deletion, is_partial,
              source_rank, user_id, thread_ts, subtype, text, search_text, raw_json,
              first_seen, last_seen
            ) VALUES (?, ?, ?, NULL, 0, 0, 50, 'U1', NULL, NULL, ?, ?, ?, 't', 't')
            """,
            (channel, ts, sha, raw["text"], raw["text"], json.dumps(raw)),
        )
    repo.record_content_sha_alias(channel, ts, old1, sha1)
    repo.record_content_sha_alias(channel, ts, old2, sha2)
    repo._conn.commit()
    assert repo.resolve_content_sha256(channel, ts, old1) == sha1
    assert repo.resolve_content_sha256(channel, ts, old2) == sha2
    # Without alias, multi-version must not invent a mapping.
    unknown = hashlib.sha256(b"unknown").hexdigest()
    assert repo.resolve_content_sha256(channel, ts, unknown) == unknown
    repo.close()

