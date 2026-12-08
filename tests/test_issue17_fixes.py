"""Regression tests for Issue #17 (P1-1, P1-2, P2-3, P2-4, P2-5, P2-6)."""

from __future__ import annotations

import json
import sqlite3
import struct
from pathlib import Path

from slack_cache_mcp.config import load_settings
from slack_cache_mcp.desktop.chromium.leveldb_records import harvest_leveldb_dir
from slack_cache_mcp.domain.models import Channel, FileMeta, MessageObservation, Workspace
from slack_cache_mcp.ingest.hashing import (
    content_sha256,
    content_sha256_without_files,
    normalize_ts,
)
from slack_cache_mcp.mcp_server.server import build_server
from slack_cache_mcp.pipeline import run_snapshot_once
from slack_cache_mcp.store.sqlite.repo import SCHEMA_VERSION, SqliteRepository
from tests.fixture_gen.v8_serialize import V8Serializer, wrap_blink_v21, wrap_idb_snappy


def _seed_ws_and_channel(
    repo: SqliteRepository,
    *,
    workspace_key: str = "E0SYNTH1001",
    domain: str = "synthws",
    channel_id: str = "C0SYNTH1001",
) -> None:
    repo.upsert_device("dev1", "test")
    repo.upsert_source("src1", "dev1", "desktop", "/tmp/x", None)
    repo.begin_snapshot("snap1", "src1", "test")
    repo.upsert_workspace(
        Workspace(
            workspace_key=workspace_key,
            team_id=workspace_key.replace("E", "T"),
            enterprise_id=workspace_key,
            name=domain.upper(),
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
            channel_id=channel_id,
            workspace_key=workspace_key,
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
    text: str,
    *,
    workspace_key: str = "E0SYNTH1001",
    thread_ts: str | None = None,
    reply_count: int | None = None,
    latest_reply: str | None = None,
    files: list[dict] | None = None,
    source: str = "redux.messages",
    source_rank: int = 100,
) -> MessageObservation:
    raw: dict = {"ts": ts, "text": text, "user": "U1", "type": "message"}
    if thread_ts:
        raw["thread_ts"] = thread_ts
    if reply_count is not None:
        raw["reply_count"] = reply_count
    if latest_reply:
        raw["latest_reply"] = latest_reply
    if files is not None:
        raw["files"] = files
    return MessageObservation(
        channel_id=channel,
        ts=normalize_ts(ts),
        workspace_key=workspace_key,
        user_id="U1",
        thread_ts=normalize_ts(thread_ts) if thread_ts else None,
        subtype=None,
        text=text,
        search_text=text,
        content_sha256=content_sha256(raw),
        edited_ts=None,
        is_deletion=False,
        is_partial=False,
        source=source,
        source_rank=source_rank,
        raw=raw,
        reply_count=reply_count,
        latest_reply=normalize_ts(latest_reply) if latest_reply else None,
        reply_users=["U2"] if reply_count else [],
    )


# ---------------------------------------------------------------------------
# P1-1: Windowed thread missing-reply bounds & partition-sum invariant
# ---------------------------------------------------------------------------


def test_p1_1_window_missing_bounds_cross_month_and_partition_invariant(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "p1_1.db")
    _seed_ws_and_channel(repo)

    # 2026-11-15T00:00:00Z = 1794700800
    # 2026-12-01T00:00:00Z = 1796083200
    # 2026-12-10T00:00:00Z = 1796860800
    nov_root_ts = "1794700800.000100"  # Nov 15
    nov_reply_ts = "1794787200.000100"  # Nov 16 (captured)
    dec_last_ts = "1796169600.000100"  # Dec 02 (NOT captured)

    # Thread A: starts in Nov, 2 replies reported, 0 captured, last_reply_ts in Dec (uncaptured).
    repo.ingest_observation(
        _obs("C0SYNTH1001", "1794700000.000100", "A root", reply_count=2, latest_reply=dec_last_ts),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-12-02T00:00:00Z",
        hlc="1-0-dev1",
    )

    # Thread B: starts in Nov, 3 replies reported, 1 captured in Nov, last_reply_ts in Dec (uncaptured).
    repo.ingest_observation(
        _obs("C0SYNTH1001", nov_root_ts, "B root", reply_count=3, latest_reply="1796256000.000100"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-12-02T00:00:00Z",
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        _obs("C0SYNTH1001", nov_reply_ts, "B reply 1", thread_ts=nov_root_ts),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-12-02T00:00:00Z",
        hlc="1-0-dev1",
    )

    # Thread C: starts in Dec, 2 replies reported, 1 captured on Dec 03, last_reply IS captured.
    dec_root_ts = "1796200000.000100"
    dec_cap_ts = "1796250000.000100"
    repo.ingest_observation(
        _obs("C0SYNTH1001", dec_root_ts, "C root", reply_count=2, latest_reply=dec_cap_ts),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-12-03T00:00:00Z",
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        _obs("C0SYNTH1001", dec_cap_ts, "C reply", thread_ts=dec_root_ts),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-12-03T00:00:00Z",
        hlc="1-0-dev1",
    )

    overall = repo.stats("E0SYNTH1001")
    # Overall missing = A(2) + B(2) + C(1) = 5
    assert overall["missing_replies"] == {"min": 5, "max": 5}

    nov = repo.stats("E0SYNTH1001", since="2026-11-01T00:00:00Z", until="2026-12-01T00:00:00Z")
    dec = repo.stats("E0SYNTH1001", since="2026-12-01T00:00:00Z", until="2027-01-01T00:00:00Z")

    # In Nov: A(last_uncap in Dec -> min=0, max=1), B(last_uncap in Dec -> min=0, max=1) => min=0, max=2
    assert nov["missing_replies"] == {"min": 0, "max": 2}
    # In Dec: A(last_in_win & uncap -> min=1, max=2), B(last_in_win & uncap -> min=1, max=2),
    # C(all_in_win -> min=1, max=1) => min=3, max=5
    assert dec["missing_replies"] == {"min": 3, "max": 5}

    # Partition-sum invariant across arbitrary 3-way split
    w1 = repo.stats("E0SYNTH1001", until="2026-11-20T00:00:00Z")
    w2 = repo.stats("E0SYNTH1001", since="2026-11-20T00:00:00Z", until="2026-12-02T12:00:00Z")
    w3 = repo.stats("E0SYNTH1001", since="2026-12-02T12:00:00Z")
    total_min = (
        w1["missing_replies"]["min"]
        + w2["missing_replies"]["min"]
        + w3["missing_replies"]["min"]
    )
    total_max = (
        w1["missing_replies"]["max"]
        + w2["missing_replies"]["max"]
        + w3["missing_replies"]["max"]
    )
    assert total_min <= overall["missing_replies"]["min"]
    assert total_max >= overall["missing_replies"]["min"]
    repo.close()


# ---------------------------------------------------------------------------
# P1-2: Hashing stability, unfiled<->filed live dedupe, v8 rehash migration
# ---------------------------------------------------------------------------


def test_p1_2_hashing_normalization_and_live_file_enrichment(tmp_path: Path) -> None:
    # Identical content despite dict key order, missing text vs "", redundant blocks_text, thread_ts==ts
    a = {
        "ts": "1794000000.000100",
        "user": "U1",
        "blocks": [{"type": "rich_text", "elements": [{"type": "rich_text_section", "elements": [{"type": "text", "text": "hi"}]}]}],
    }
    b = {
        "ts": "1794000000.000100",
        "user": "U1",
        "text": "",
        "subtype": "",
        "thread_ts": "1794000000.000100",
        "blocks": [{"elements": [{"elements": [{"text": "hi", "type": "text"}], "type": "rich_text_section"}], "type": "rich_text"}],
    }
    assert content_sha256(a) == content_sha256(b)

    c = {"ts": "1794000001.000100", "user": "U1", "text": "hello", "blocks": [{"type": "section", "text": {"type": "mrkdwn", "text": "hello"}}]}
    d = {"ts": "1794000001.000100", "user": "U1", "text": "hello"}
    assert content_sha256(c) == content_sha256(d)

    # Live unfiled -> filed enrichment in ingest_observation
    repo = SqliteRepository(tmp_path / "p1_2_live.db")
    _seed_ws_and_channel(repo)
    ts1 = "1794000010.000100"
    repo.ingest_observation(
        _obs("C0SYNTH1001", ts1, "see attached", files=[]),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T10:00:00Z",
        hlc="1-0-dev1",
    )
    filed_obs = _obs("C0SYNTH1001", ts1, "see attached", files=[{"id": "F01ATTACH1"}])
    repo.ingest_observation(
        filed_obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-12-01T11:00:00Z",
        hlc="1-1-dev1",
    )
    rows = repo._conn.execute(
        "SELECT content_sha256, raw_json FROM message_versions WHERE channel_id='C0SYNTH1001' AND ts=?",
        (ts1,),
    ).fetchall()
    assert len(rows) == 1
    assert rows[0]["content_sha256"] == filed_obs.content_sha256
    assert "F01ATTACH1" in rows[0]["raw_json"]

    # Reverse order: filed first, then unfiled folds into filed version
    ts2 = "1794000020.000100"
    filed2 = _obs("C0SYNTH1001", ts2, "doc here", files=[{"id": "F02ATTACH2"}])
    repo.ingest_observation(
        filed2,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s3",
        seen_at="2026-12-01T12:00:00Z",
        hlc="1-2-dev1",
    )
    repo.ingest_observation(
        _obs("C0SYNTH1001", ts2, "doc here", files=[]),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s4",
        seen_at="2026-12-01T13:00:00Z",
        hlc="1-3-dev1",
    )
    rows2 = repo._conn.execute(
        "SELECT content_sha256 FROM message_versions WHERE channel_id='C0SYNTH1001' AND ts=?",
        (ts2,),
    ).fetchall()
    assert len(rows2) == 1
    assert rows2[0]["content_sha256"] == filed2.content_sha256
    assert content_sha256_without_files(filed2.raw) == content_sha256(
        {"ts": ts2, "user": "U1", "text": "doc here", "type": "message"}
    )
    repo.close()


def test_p1_2_v8_migration_runs_independently_of_v7_flag(tmp_path: Path) -> None:
    db_path = tmp_path / "v7_preexisting.db"
    repo = SqliteRepository(db_path)
    _seed_ws_and_channel(repo)
    repo.close()

    # Simulate a pre-v8 DB where v7 flag was already set, but two unfiled+filed versions exist.
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    ts = "1794000030.000100"
    raw_unfiled = {"ts": ts, "user": "U1", "text": "shared msg", "type": "message"}
    raw_filed = {"ts": ts, "user": "U1", "text": "shared msg", "type": "message", "files": [{"id": "F99"}]}
    sha_u = "old_unfiled_sha_" + "0" * 48
    sha_f = content_sha256(raw_filed)
    for sha, raw in ((sha_u, raw_unfiled), (sha_f, raw_filed)):
        conn.execute(
            """
            INSERT INTO message_versions(
              channel_id, ts, content_sha256, source_rank, first_seen, last_seen,
              edited_ts, is_deletion, is_partial, is_edit_artifact, user_id,
              thread_ts, subtype, text, search_text, raw_json, reply_count, latest_reply
            ) VALUES (?, ?, ?, 100, '2026-12-01T00:00:00Z', '2026-12-01T01:00:00Z',
                      NULL, 0, 0, 0, 'U1', NULL, NULL, 'shared msg', 'shared msg', ?, 0, NULL)
            """,
            ("C0SYNTH1001", ts, sha, json.dumps(raw)),
        )
        conn.execute(
            """
            INSERT INTO message_sightings(
              channel_id, ts, content_sha256, device_id, source,
              first_seen, last_seen, sightings, first_snapshot_id, last_snapshot_id, last_state_sha256
            ) VALUES (?, ?, ?, 'dev1', 'redux.messages',
                      '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', 1, 'snap1', 'snap1', 's')
            """,
            ("C0SYNTH1001", ts, sha),
        )
    conn.execute(
        """
        INSERT INTO messages(
          channel_id, ts, ts_num, workspace_key, is_reply, current_sha256, version_count,
          deleted_state, user_id, thread_ts, subtype, text,
          search_text, edited_ts, first_seen, last_seen, reply_count, latest_reply
        ) VALUES ('C0SYNTH1001', ?, ?, 'E0SYNTH1001', 0, ?, 2, 'none', 'U1', NULL, NULL,
                  'shared msg', 'shared msg', NULL, '2026-12-01T00:00:00Z', '2026-12-01T01:00:00Z', 0, NULL)
        """,
        (ts, float(ts), sha_u),
    )
    conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES ('schema_version', '7')")
    conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES ('message_version_rehash_dedupe_v7', '1')")
    conn.execute("DELETE FROM meta WHERE key='message_version_rehash_dedupe_v8'")
    conn.commit()
    conn.close()

    reopened = SqliteRepository(db_path)
    assert reopened.get_meta("schema_version") == SCHEMA_VERSION
    assert reopened.get_meta("message_version_rehash_dedupe_v8") == "1"
    versions = reopened._conn.execute(
        "SELECT content_sha256 FROM message_versions WHERE channel_id='C0SYNTH1001' AND ts=?",
        (ts,),
    ).fetchall()
    assert len(versions) == 1
    assert versions[0]["content_sha256"] == sha_f
    msg = reopened._conn.execute(
        "SELECT current_sha256, version_count FROM messages WHERE channel_id='C0SYNTH1001' AND ts=?",
        (ts,),
    ).fetchone()
    assert msg["current_sha256"] == sha_f
    assert msg["version_count"] == 1
    reopened.close()


# ---------------------------------------------------------------------------
# P2-3: Thread observation provenance & v8 backfill
# ---------------------------------------------------------------------------


def test_p2_3_captured_floor_and_provenance_backfill(tmp_path: Path) -> None:
    db_path = tmp_path / "p2_3.db"
    repo = SqliteRepository(db_path)
    _seed_ws_and_channel(repo)

    root_ts = "1794838264.000100"
    # Root reports 1 reply, but we capture 2 replies -> captured_floor should write a matching observation.
    repo.ingest_observation(
        _obs("C0SYNTH1001", root_ts, "root", reply_count=1, latest_reply="1794838265.000100"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T10:00:00Z",
        hlc="1-0-dev1",
    )
    for i, rts in enumerate(("1794838265.000100", "1794838266.000100"), start=1):
        repo.ingest_observation(
            _obs("C0SYNTH1001", rts, f"r{i}", thread_ts=root_ts),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s1",
            seen_at="2026-12-01T10:00:00Z",
            hlc=f"1-{i}-dev1",
        )

    th = repo._conn.execute(
        "SELECT reply_count_reported, count_source, reply_count_reported_source FROM threads WHERE thread_ts=?",
        (root_ts,),
    ).fetchone()
    assert th["reply_count_reported"] == 2
    assert th["count_source"] == "captured_floor"
    ref = json.loads(th["reply_count_reported_source"])
    obs_row = repo._conn.execute(
        "SELECT source, reply_count FROM thread_observations WHERE channel_id='C0SYNTH1001' AND thread_ts=? AND observed_at=? AND source=?",
        (root_ts, ref["observed_at"], ref["source"]),
    ).fetchone()
    assert obs_row is not None
    assert obs_row["source"] == "captured_floor"
    assert obs_row["reply_count"] == 2
    repo.close()

    # Corrupt a v7 DB row so reply_count_reported mismatches its reply_count_reported_source,
    # then verify v8 migration repairs it.
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "UPDATE threads SET reply_count_reported=1, count_source='observation' WHERE thread_ts=?",
        (root_ts,),
    )
    conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES ('schema_version', '7')")
    conn.execute("DELETE FROM meta WHERE key='thread_provenance_v8'")
    conn.commit()
    conn.close()

    reopened = SqliteRepository(db_path)
    th2 = reopened._conn.execute(
        "SELECT reply_count_reported, count_source, reply_count_reported_source FROM threads WHERE thread_ts=?",
        (root_ts,),
    ).fetchone()
    assert th2["reply_count_reported"] == 2
    assert th2["count_source"] == "captured_floor"
    ref2 = json.loads(th2["reply_count_reported_source"])
    obs2 = reopened._conn.execute(
        "SELECT source, reply_count FROM thread_observations WHERE channel_id='C0SYNTH1001' AND thread_ts=? AND observed_at=? AND source=?",
        (root_ts, ref2["observed_at"], ref2["source"]),
    ).fetchone()
    assert obs2["source"] == "captured_floor"
    assert obs2["reply_count"] == 2
    reopened.close()


# ---------------------------------------------------------------------------
# P2-4: list_files workspace resolution, file_id query, message_refs, MCP error
# ---------------------------------------------------------------------------


def test_p2_4_list_files_resolution_file_id_refs_and_unknown_workspace(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    settings = load_settings(data_dir=data_dir)
    repo = SqliteRepository(settings.archive_db)
    _seed_ws_and_channel(repo)
    ts = "1794000100.000100"
    repo.upsert_file(
        FileMeta(
            file_id="F01SPEC99",
            workspace_key="E0SYNTH1001",
            user_id="U1",
            name="architecture.pdf",
            title="Architecture Spec",
            mimetype="application/pdf",
            filetype="pdf",
            size=4096,
            preview_text="system diagram",
            raw={},
        ),
        "1-0-dev1",
        "2026-12-01T10:00:00Z",
    )
    repo.ingest_observation(
        _obs("C0SYNTH1001", ts, "here is the spec", files=[{"id": "F01SPEC99"}]),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T10:00:00Z",
        hlc="1-0-dev1",
    )

    by_slug = repo.list_files(workspace="synthws")
    assert len(by_slug) == 1
    assert by_slug[0]["file_id"] == "F01SPEC99"
    assert by_slug[0]["message_refs"] == [f"slk://E0SYNTH1001/C0SYNTH1001/{ts}"]

    by_id = repo.list_files(query="F01SPEC99")
    assert len(by_id) == 1
    assert by_id[0]["name"] == "architecture.pdf"

    repo.close()

    # Check MCP server unknown_workspace handling
    mcp = build_server(settings)
    tool_fn = mcp._tool_manager._tools["list_files"].fn  # noqa: SLF001
    err_res = tool_fn(workspace="does_not_exist")
    assert err_res["error"] == "unknown_workspace"


# ---------------------------------------------------------------------------
# P2-5: Chromium IDB LevelDB key/prefix/blob decoding & unchanged skip
# ---------------------------------------------------------------------------


def _varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | 0x80 if n else b)
        if not n:
            break
    return bytes(out)


def _idb_string_key(s: str) -> bytes:
    return b"\x01" + _varint(len(s)) + s.encode("utf-16-be")


def _write_leveldb_log(path: Path, entries: list[tuple[int, bytes, bytes]], *, seq_start: int = 1) -> None:
    batch = bytearray()
    batch += struct.pack("<QI", seq_start, len(entries))
    for state, key, val in entries:
        batch.append(state)  # 1 = Live, 0 = Deleted
        batch += _varint(len(key)) + key
        if state != 0:
            batch += _varint(len(val)) + val
    # Full log record header: crc(4) + len(2) + type=1(Full)
    header = struct.pack("<IHB", 0, len(batch), 1)
    path.write_bytes(header + bytes(batch))


def test_p2_5_chromium_idb_leveldb_blobs_and_unchanged_skip(tmp_path: Path) -> None:
    from ccl_chromium_reader import ccl_chromium_indexeddb as ccl_idb

    profile = tmp_path / "profile"
    idb_level = profile / "IndexedDB" / "https_app.slack.com_0.indexeddb.leveldb"
    idb_blob = profile / "IndexedDB" / "https_app.slack.com_0.indexeddb.blob"
    idb_level.mkdir(parents=True)
    (idb_level / "CURRENT").write_text("MANIFEST-000001\n", encoding="utf-8")
    (idb_level / "MANIFEST-000001").write_bytes(b"\x00")
    (idb_level / "LOCK").write_text("held", encoding="utf-8")

    # Build two Redux payloads: one inline Snappy with value_version=1, one external blob with value_version=1
    def _redux_payload(ts: str, text: str) -> dict:
        return {
            "bootData": {"team_id": "T0SYNTHAAA", "user_id": "U0SELF0001", "enterprise_id": "E0SYNTHAAA"},
            "teams": {"T0SYNTHAAA": {"id": "T0SYNTHAAA", "name": "Synth", "domain": "synth", "enterprise_id": "E0SYNTHAAA"}},
            "channels": {
                "C0SYNTHPUB1": {
                    "id": "C0SYNTHPUB1",
                    "name": "general",
                    "is_channel": True,
                    "is_member": True,
                }
            },
            "messages": {
                "C0SYNTHPUB1": {
                    ts: {"type": "message", "ts": ts, "user": "U0SELF0001", "text": text}
                }
            },
        }

    inline_blob = wrap_idb_snappy(wrap_blink_v21(V8Serializer().dumps(_redux_payload("1763400900.000100", "inline idb msg"))))
    ext_blob = wrap_idb_snappy(wrap_blink_v21(V8Serializer().dumps(_redux_payload("1763400901.000100", "external blob idb msg"))))

    # Write external blob #5 under IndexedDB/https_app.slack.com_0.indexeddb.blob/1/00/5
    blob_file = idb_blob / "1" / "00" / "5"
    blob_file.parent.mkdir(parents=True, exist_ok=True)
    blob_file.write_bytes(ext_blob)

    db_id = 1
    store_id = 1
    origin = "https://app.slack.com"
    db_name = "redux-persist-v1"
    store_name = "persist"

    global_meta_key = (
        b"\x00\x00\x00\x00\xc9"
        + _varint(len(origin))
        + origin.encode("utf-16-be")
        + _varint(len(db_name))
        + db_name.encode("utf-16-be")
    )
    store_meta_key = ccl_idb.IndexedDb.make_prefix(db_id, 0, 0) + b"\x32" + _varint(store_id) + b"\x00"

    raw_k1 = _idb_string_key("persist:state1")
    raw_k2 = _idb_string_key("persist:state2")
    raw_k3 = _idb_string_key("persist:deleted_missing")

    # ExternalObject entry (index_id=3): type=0(Blob), blob_number=5, mime="", size=len(ext_blob)
    ext_obj_val = b"\x00" + _varint(5) + _varint(0) + _varint(len(ext_blob))
    ext_obj_missing_val = b"\x00" + _varint(99) + _varint(0) + _varint(12)

    blob_ref_val = b"\x01" + b"\xff\x11\x01" + _varint(len(ext_blob)) + _varint(0)
    missing_ref_val = b"\x01" + b"\xff\x11\x01" + _varint(12) + _varint(0)

    entries = [
        (1, global_meta_key, b"\x01"),
        (1, store_meta_key, store_name.encode("utf-16-be")),
        (1, ccl_idb.IndexedDb.make_prefix(db_id, store_id, 1) + raw_k1, b"\x01" + inline_blob),
        (1, ccl_idb.IndexedDb.make_prefix(db_id, store_id, 1) + raw_k2, blob_ref_val),
        (1, ccl_idb.IndexedDb.make_prefix(db_id, store_id, 3) + raw_k2, ext_obj_val),
        # Live record with missing blob followed by tombstone -> should classify as soft deleted_blob_missing
        (1, ccl_idb.IndexedDb.make_prefix(db_id, store_id, 1) + raw_k3, missing_ref_val),
        (1, ccl_idb.IndexedDb.make_prefix(db_id, store_id, 3) + raw_k3, ext_obj_missing_val),
        (0, ccl_idb.IndexedDb.make_prefix(db_id, store_id, 1) + raw_k3, b""),
    ]
    _write_leveldb_log(idb_level / "000003.log", entries)

    harvested = harvest_leveldb_dir(idb_level, blob_root=idb_blob)
    # Only the ObjectStoreData entries (index_id == 1) are returned; metadata/index_id==3 skipped.
    live_vals = [val for raw, val, err in harvested if raw.state == "live" and err is None]
    assert len(live_vals) == 2
    assert all(raw.database_name == db_name and raw.store_name == store_name for raw, _, _ in harvested)
    texts = {
        next(iter(v["messages"]["C0SYNTHPUB1"].values()))["text"]
        for v in live_vals
    }
    assert texts == {"inline idb msg", "external blob idb msg"}
    # Live record with missing blob followed by a tombstone must emit deleted_blob_missing (soft error).
    all_errs = {err for _, _, err in harvested if err is not None}
    assert "deleted_blob_missing" in all_errs
    assert "deleted_no_value" in all_errs
    assert not any(e.startswith("FileNotFoundError:") for e in all_errs)

    # Full pipeline snapshot #1 & #2 (unchanged IDB skip)
    # Provide minimal Local Storage root-state / local-settings so pipeline treats profile as valid
    (profile / "local-settings.json").write_text("{}", encoding="utf-8")
    data = tmp_path / "data"
    settings = load_settings(data_dir=data, source=profile)
    res1 = run_snapshot_once(settings)
    sy1 = res1["sources"][0]["source_yield"]
    assert sy1.get("idb.leveldb", {}).get("messages", 0) >= 1
    repo = SqliteRepository(settings.archive_db, read_only=True)
    msgs = repo.read_channel("C0SYNTHPUB1", limit=10)["messages"]
    assert {m["text"] for m in msgs} == {"inline idb msg", "external blob idb msg"}
    repo.close()

    res2 = run_snapshot_once(settings)
    sy2 = res2["sources"][0]["source_yield"]
    assert sy2.get("idb.leveldb.historical", {}).get("errors", 0) == 0
    repo2 = SqliteRepository(settings.archive_db, read_only=True)
    last_sy = repo2._conn.execute(
        """
        SELECT extras_json FROM source_yield
        WHERE source_name='idb.leveldb.historical'
        ORDER BY snapshot_id DESC LIMIT 1
        """
    ).fetchone()
    assert last_sy is not None
    assert json.loads(last_sy["extras_json"]).get("skipped_unchanged") is True
    repo2.close()


# ---------------------------------------------------------------------------
# P2-6: stats as_of + per-channel freshness / possibly_incomplete
# ---------------------------------------------------------------------------


def test_p2_6_stats_as_of_and_channel_freshness(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "p2_6.db")
    _seed_ws_and_channel(repo, channel_id="C_COMPLETE")
    repo.upsert_channel(
        Channel(
            channel_id="C_BEHIND_STATUS",
            workspace_key="E0SYNTH1001",
            context_team_id=None,
            name="behind-status",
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
    repo.upsert_channel(
        Channel(
            channel_id="C_BEHIND_THREAD",
            workspace_key="E0SYNTH1001",
            context_team_id=None,
            name="behind-thread",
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

    repo.ingest_observation(
        _obs("C_COMPLETE", "1794000000.000100", "all good"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T10:00:00Z",
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        _obs("C_BEHIND_STATUS", "1794000000.000100", "older msg"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T10:00:00Z",
        hlc="1-1-dev1",
    )
    repo.update_channel_status(
        "C_BEHIND_STATUS",
        newest_ts="1794000000.000100",
        oldest_ts="1794000000.000100",
        captured_count=1,
        latest_ts_reported="1795000000.000100",
        unread_count=3,
        seen_at="2026-12-01T10:00:00Z",
    )
    repo.ingest_observation(
        _obs("C_BEHIND_THREAD", "1794000000.000100", "thread root", reply_count=1, latest_reply="1795500000.000100"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T10:00:00Z",
        hlc="1-2-dev1",
    )

    st = repo.stats("E0SYNTH1001")
    assert st["as_of"] is not None
    ch = st["channels"]
    assert ch["C_COMPLETE"]["possibly_incomplete"] is False
    assert ch["C_COMPLETE"]["newest_captured_ts"] == "1794000000.000100"
    assert ch["C_COMPLETE"]["newest_known_ts"] == "1794000000.000100"

    assert ch["C_BEHIND_STATUS"]["possibly_incomplete"] is True
    assert ch["C_BEHIND_STATUS"]["newest_captured_ts"] == "1794000000.000100"
    assert ch["C_BEHIND_STATUS"]["newest_known_ts"] == "1795000000.000100"

    assert ch["C_BEHIND_THREAD"]["possibly_incomplete"] is True
    assert ch["C_BEHIND_THREAD"]["newest_captured_ts"] == "1794000000.000100"
    assert ch["C_BEHIND_THREAD"]["newest_known_ts"] == "1795500000.000100"
    repo.close()


# ---------------------------------------------------------------------------
# Copilot review regression tests
# ---------------------------------------------------------------------------


def test_copilot_idb_external_blob_resolved_per_revision_and_db_scoped(tmp_path: Path) -> None:
    from ccl_chromium_reader import ccl_chromium_indexeddb as ccl_idb

    from slack_cache_mcp.desktop.chromium.idb_backend import open_idb_backend

    def _varint(n: int) -> bytes:
        out = bytearray()
        while True:
            b = n & 0x7F
            n >>= 7
            if n:
                out.append(b | 0x80)
            else:
                out.append(b)
                break
        return bytes(out)

    def _idb_string_key(text: str) -> bytes:
        u16 = text.encode("utf-16-be")
        return b"\x01" + _varint(len(text)) + u16

    profile = tmp_path / "profile_rev"
    idb_root = profile / "IndexedDB"
    host = "https_app.slack.com_0"
    idb_level = idb_root / f"{host}.indexeddb.leveldb"
    idb_blob = idb_root / f"{host}.indexeddb.blob"
    idb_level.mkdir(parents=True)
    (idb_level / "CURRENT").write_text("MANIFEST-000001\n", encoding="utf-8")
    (idb_level / "MANIFEST-000001").write_bytes(b"\x00")
    (idb_blob / "1" / "00").mkdir(parents=True)

    ser = V8Serializer()
    rev1_blob = wrap_idb_snappy(wrap_blink_v21(ser.dumps({"messages": {"C1": {"1794000000.0001": {"ts": "1794000000.0001", "text": "rev1 msg"}}}})))
    rev2_blob = wrap_idb_snappy(wrap_blink_v21(ser.dumps({"messages": {"C1": {"1794000000.0002": {"ts": "1794000000.0002", "text": "rev2 msg"}}}})))
    (idb_blob / "1" / "00" / "5").write_bytes(rev1_blob)
    (idb_blob / "1" / "00" / "6").write_bytes(rev2_blob)

    raw_k = _idb_string_key("persist:state")
    raw_k_db2 = _idb_string_key("persist:other_db")

    entries = [
        # Revision 1 in db=1: ObjectStoreData (seq=1) + BlobEntryKey blob=5 (seq=2)
        (1, ccl_idb.IndexedDb.make_prefix(1, 1, 1) + raw_k, b"\x01\xff\x11\x01" + _varint(len(rev1_blob)) + _varint(0)),
        (1, ccl_idb.IndexedDb.make_prefix(1, 1, 3) + raw_k, b"\x00" + _varint(5) + _varint(0) + _varint(len(rev1_blob))),
        # Revision 2 in db=1: ObjectStoreData (seq=3) + BlobEntryKey blob=6 (seq=4)
        (1, ccl_idb.IndexedDb.make_prefix(1, 1, 1) + raw_k, b"\x01\xff\x11\x01" + _varint(len(rev2_blob)) + _varint(0)),
        (1, ccl_idb.IndexedDb.make_prefix(1, 1, 3) + raw_k, b"\x00" + _varint(6) + _varint(0) + _varint(len(rev2_blob))),
        # db=2 references blob=5 which only exists in db=1 (missing in db=2)
        (1, ccl_idb.IndexedDb.make_prefix(2, 1, 1) + raw_k_db2, b"\x01\xff\x11\x01" + _varint(len(rev1_blob)) + _varint(0)),
        (1, ccl_idb.IndexedDb.make_prefix(2, 1, 3) + raw_k_db2, b"\x00" + _varint(5) + _varint(0) + _varint(len(rev1_blob))),
    ]
    _write_leveldb_log(idb_level / "000003.log", entries)

    harvested = harvest_leveldb_dir(idb_level, blob_root=idb_blob)
    db1_texts = {
        next(iter(val["messages"]["C1"].values()))["text"]
        for raw, val, err in harvested
        if raw.db_id == 1 and err is None and isinstance(val, dict)
    }
    assert db1_texts == {"rev1 msg", "rev2 msg"}

    db2_recs = [r for r in harvested if r[0].db_id == 2]
    assert len(db2_recs) == 1
    assert db2_recs[0][1] is None
    assert db2_recs[0][2] is not None

    # Also verify open_idb_backend keeps blob_root lookup DB-scoped (no cross-DB rglob fallback)
    backend_recs = [r for r in open_idb_backend(profile).iter_records(include_deleted=True) if r.key == "persist:other_db"]
    assert len(backend_recs) == 1
    assert backend_recs[0].value is None
    assert backend_recs[0].error is not None


def test_copilot_idb_skip_fingerprint_respects_capture_dms(tmp_path: Path) -> None:
    from dataclasses import replace

    from ccl_chromium_reader import ccl_chromium_indexeddb as ccl_idb

    def _varint(n: int) -> bytes:
        out = bytearray()
        while True:
            b = n & 0x7F
            n >>= 7
            if n:
                out.append(b | 0x80)
            else:
                out.append(b)
                break
        return bytes(out)

    profile = tmp_path / "profile_dms"
    idb_level = profile / "IndexedDB" / "https_app.slack.com_0.indexeddb.leveldb"
    idb_level.mkdir(parents=True)
    (idb_level / "CURRENT").write_text("MANIFEST-000001\n", encoding="utf-8")
    (idb_level / "MANIFEST-000001").write_bytes(b"\x00")
    (profile / "local-settings.json").write_text("{}", encoding="utf-8")

    ser = V8Serializer()
    state = {
        "bootData": {
            "user_id": "U1",
            "team_id": "T0SYNTH1001",
            "enterprise_id": "E0SYNTH1001",
        },
        "teams": {
            "T0SYNTH1001": {
                "id": "T0SYNTH1001",
                "name": "SYNTHWS",
                "domain": "synthws",
                "enterprise_id": "E0SYNTH1001",
            }
        },
        "channels": {
            "D0SYNTHDM1": {"id": "D0SYNTHDM1", "is_im": True, "user": "U2"},
        },
        "messages": {
            "D0SYNTHDM1": {
                "1794000000.000100": {
                    "ts": "1794000000.000100",
                    "user": "U2",
                    "text": "dm message in idb",
                }
            }
        },
    }
    inline_blob = wrap_idb_snappy(wrap_blink_v21(ser.dumps(state)))
    raw_k = b"\x01" + _varint(len("persist:dm")) + "persist:dm".encode("utf-16-be")
    _write_leveldb_log(
        idb_level / "000003.log",
        [(1, ccl_idb.IndexedDb.make_prefix(1, 1, 1) + raw_k, b"\x01" + inline_blob)],
    )

    data = tmp_path / "data_dms"
    base_settings = load_settings(data_dir=data, source=profile)
    s_no_dm = replace(base_settings, capture_dms=False)
    run_snapshot_once(s_no_dm)
    r1 = SqliteRepository(s_no_dm.archive_db, read_only=True)
    assert r1.read_channel("D0SYNTHDM1", limit=10)["messages"] == []
    r1.close()

    # Flip capture_dms=True without modifying IndexedDB/ -> must not skip!
    s_with_dm = replace(base_settings, capture_dms=True)
    run_snapshot_once(s_with_dm)
    r2 = SqliteRepository(s_with_dm.archive_db, read_only=True)
    msgs = r2.read_channel("D0SYNTHDM1", limit=10)["messages"]
    assert [m["text"] for m in msgs] == ["dm message in idb"]
    r2.close()


def test_idb_dir_fingerprint_detects_same_size_blob_changes(tmp_path: Path) -> None:
    from slack_cache_mcp.pipeline import _idb_dir_fingerprint

    blob = (
        tmp_path
        / "IndexedDB"
        / "https_app.slack.com_0.indexeddb.blob"
        / "1"
        / "00"
        / "5"
    )
    blob.parent.mkdir(parents=True)
    blob.write_bytes(b"first")
    first = _idb_dir_fingerprint(blob.parents[3])

    blob.write_bytes(b"other")

    assert first is not None
    assert _idb_dir_fingerprint(blob.parents[3]) != first


def test_copilot_sync_resolve_chained_alias_and_fold_export_raw(tmp_path: Path) -> None:
    from slack_cache_mcp.sync.apply import apply_change_row

    # 1) resolve_content_sha256 follows remap -> alias -> alias chain
    repo = SqliteRepository(tmp_path / "alias_chain.db")
    _seed_ws_and_channel(repo)
    filed_obs = _obs(
        "C0SYNTH1001",
        "1794000000.000500",
        "attached doc",
        files=[{"id": "F1", "name": "doc.pdf"}],
    )
    repo.ingest_observation(
        filed_obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T10:00:00Z",
        hlc="1-0-dev1",
    )
    repo.record_content_sha_alias("C0SYNTH1001", "1794000000.000500", "unfiled_mid", "mid_hop")
    repo.record_content_sha_alias("C0SYNTH1001", "1794000000.000500", "mid_hop", filed_obs.content_sha256)
    resolved = repo.resolve_content_sha256(
        "C0SYNTH1001",
        "1794000000.000500",
        "legacy_sha",
        remap={("C0SYNTH1001", "1794000000.000500", "legacy_sha"): "unfiled_mid"},
    )
    assert resolved == filed_obs.content_sha256

    # 2) Folding unfiled onto filed emits surviving filed raw in change_log
    unfiled_obs = _obs("C0SYNTH1001", "1794000000.000500", "attached doc", source_rank=90)
    repo.ingest_observation(
        unfiled_obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-12-01T10:05:00Z",
        hlc="2-0-dev1",
        write_change_log=True,
    )
    cl_rows = repo._conn.execute(
        """
        SELECT seq, device_id, entity, entity_key, op, payload_json, payload_sha256, hlc
        FROM change_log
        WHERE entity='message_version' AND entity_key=?
        ORDER BY seq DESC LIMIT 1
        """,
        (f"C0SYNTH1001|1794000000.000500|{filed_obs.content_sha256}",),
    ).fetchone()
    assert cl_rows is not None
    exported_payload = json.loads(cl_rows["payload_json"])
    assert exported_payload["content_sha256"] == filed_obs.content_sha256
    assert content_sha256(exported_payload["raw"]) == filed_obs.content_sha256
    assert exported_payload["raw"]["files"][0]["id"] == "F1"

    # 3) Applying a legacy unfiled version + sighting onto a peer that already has filed_obs
    peer = SqliteRepository(tmp_path / "peer.db")
    _seed_ws_and_channel(peer)
    peer.ingest_observation(
        filed_obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T10:00:00Z",
        hlc="1-0-dev1",
    )
    peer.upsert_device("dev2", "peer2")
    remap: dict[tuple[str, str, str], str] = {}
    legacy_ver_payload = {
        "channel_id": "C0SYNTH1001",
        "ts": "1794000000.000500",
        "workspace_key": "E0SYNTH1001",
        "content_sha256": "legacy_old_sha",
        "text": "attached doc",
        "search_text": "attached doc",
        "raw": unfiled_obs.raw,
        "source": "desktop.redux",
        "source_rank": 60,
        "first_seen": "2026-12-01T10:01:00Z",
        "last_seen": "2026-12-01T10:01:00Z",
    }
    legacy_sight_payload = {
        "channel_id": "C0SYNTH1001",
        "ts": "1794000000.000500",
        "content_sha256": "legacy_old_sha",
        "device_id": "dev2",
        "source": "desktop.redux",
        "first_seen": "2026-12-01T10:01:00Z",
        "last_seen": "2026-12-01T10:01:00Z",
        "snapshot_id": "snap_dev2",
        "state_sha256": "s_dev2",
    }
    apply_change_row(
        peer,
        {
            "device_id": "dev2",
            "entity": "message_version",
            "entity_key": "C0SYNTH1001|1794000000.000500|legacy_old_sha",
            "op": "upsert",
            "hlc": "3-0-dev2",
            "payload": legacy_ver_payload,
        },
        hash_remap=remap,
    )
    apply_change_row(
        peer,
        {
            "device_id": "dev2",
            "entity": "sighting",
            "entity_key": "C0SYNTH1001|1794000000.000500|legacy_old_sha|dev2|desktop.redux",
            "op": "upsert",
            "hlc": "3-1-dev2",
            "payload": legacy_sight_payload,
        },
        hash_remap=remap,
    )
    sights = peer._conn.execute(
        "SELECT content_sha256, device_id FROM message_sightings WHERE channel_id='C0SYNTH1001' AND ts='1794000000.000500'"
    ).fetchall()
    assert {(r["device_id"], r["content_sha256"]) for r in sights} == {
        ("dev1", filed_obs.content_sha256),
        ("dev2", filed_obs.content_sha256),
    }
    # Also verify importing the folded export payload does not create a reverse alias
    apply_change_row(
        peer,
        {
            "device_id": "dev1",
            "entity": "message_version",
            "entity_key": cl_rows["entity_key"],
            "op": "upsert",
            "hlc": cl_rows["hlc"],
            "payload": exported_payload,
        },
    )
    rev_alias = peer._conn.execute(
        "SELECT new_sha FROM content_sha_aliases WHERE channel_id='C0SYNTH1001' AND ts='1794000000.000500' AND old_sha=?",
        (filed_obs.content_sha256,),
    ).fetchone()
    assert rev_alias is None
    repo.close()
    peer.close()


def test_copilot_r2_incomplete_idb_history_does_not_resolve_stale_blob(tmp_path: Path) -> None:
    from ccl_chromium_reader import ccl_chromium_indexeddb as ccl_idb

    def _varint(n: int) -> bytes:
        out = bytearray()
        while True:
            b = n & 0x7F
            n >>= 7
            if n:
                out.append(b | 0x80)
            else:
                out.append(b)
                break
        return bytes(out)

    idb_level = tmp_path / "https_app.slack.com_0.indexeddb.leveldb"
    idb_blob = tmp_path / "https_app.slack.com_0.indexeddb.blob"
    idb_level.mkdir(parents=True)
    (idb_level / "CURRENT").write_text("MANIFEST-000001\n", encoding="utf-8")
    (idb_level / "MANIFEST-000001").write_bytes(b"\x00")
    (idb_blob / "1" / "00").mkdir(parents=True)

    ser = V8Serializer()
    old_blob = wrap_idb_snappy(wrap_blink_v21(ser.dumps({"messages": {"C1": {"1.1": {"ts": "1.1", "text": "stale blob5"}}}})))
    new_blob = wrap_idb_snappy(wrap_blink_v21(ser.dumps({"messages": {"C1": {"1.2": {"ts": "1.2", "text": "current blob6"}}}})))
    (idb_blob / "1" / "00" / "5").write_bytes(old_blob)
    (idb_blob / "1" / "00" / "6").write_bytes(new_blob)

    raw_k = b"\x01" + _varint(len("persist:k")) + "persist:k".encode("utf-16-be")
    raw_k_ambig = b"\x01" + _varint(len("persist:ambig")) + "persist:ambig".encode("utf-16-be")
    entries = [
        # Orphaned BlobEntryKey(5) at seq=1 (its ObjectStoreData was compacted away),
        # followed by current ObjectStoreData(seq=2) + BlobEntryKey(6) at seq=3.
        (1, ccl_idb.IndexedDb.make_prefix(1, 1, 3) + raw_k, b"\x00" + _varint(5) + _varint(0) + _varint(len(old_blob))),
        (1, ccl_idb.IndexedDb.make_prefix(1, 1, 1) + raw_k, b"\x01\xff\x11\x01" + _varint(len(new_blob)) + _varint(0)),
        (1, ccl_idb.IndexedDb.make_prefix(1, 1, 3) + raw_k, b"\x00" + _varint(6) + _varint(0) + _varint(len(new_blob))),
        # Ambiguous: orphaned BlobEntryKey(5) precedes ObjectStoreData with NO matching post-data BlobEntryKey.
        (1, ccl_idb.IndexedDb.make_prefix(1, 1, 3) + raw_k_ambig, b"\x00" + _varint(5) + _varint(0) + _varint(len(old_blob))),
        (1, ccl_idb.IndexedDb.make_prefix(1, 1, 1) + raw_k_ambig, b"\x01\xff\x11\x01" + _varint(len(new_blob)) + _varint(0)),
    ]
    _write_leveldb_log(idb_level / "000003.log", entries)

    harvested = harvest_leveldb_dir(idb_level, blob_root=idb_blob)
    by_key = {raw.decoded_key: (val, err) for raw, val, err in harvested}
    val_k, err_k = by_key["persist:k"]
    assert err_k is None
    assert next(iter(val_k["messages"]["C1"].values()))["text"] == "current blob6"

    val_ambig, err_ambig = by_key["persist:ambig"]
    assert val_ambig is None
    assert err_ambig is not None


def test_copilot_r2_inline_idb_only_persists_workspace_and_channels(tmp_path: Path) -> None:
    from ccl_chromium_reader import ccl_chromium_indexeddb as ccl_idb

    def _varint(n: int) -> bytes:
        out = bytearray()
        while True:
            b = n & 0x7F
            n >>= 7
            if n:
                out.append(b | 0x80)
            else:
                out.append(b)
                break
        return bytes(out)

    profile = tmp_path / "profile_inline_only"
    idb_level = profile / "IndexedDB" / "https_app.slack.com_0.indexeddb.leveldb"
    idb_level.mkdir(parents=True)
    (idb_level / "CURRENT").write_text("MANIFEST-000001\n", encoding="utf-8")
    (idb_level / "MANIFEST-000001").write_bytes(b"\x00")
    (profile / "local-settings.json").write_text("{}", encoding="utf-8")

    state = {
        "bootData": {
            "user_id": "U1",
            "team_id": "T0SYNTH1001",
            "enterprise_id": "E0SYNTH1001",
        },
        "teams": {
            "T0SYNTH1001": {
                "id": "T0SYNTH1001",
                "name": "SYNTHWS",
                "domain": "synthws",
                "enterprise_id": "E0SYNTH1001",
            }
        },
        "channels": {
            "C0INLINE1": {"id": "C0INLINE1", "name": "inline-chan", "is_channel": True, "is_member": True},
        },
        "messages": {
            "C0INLINE1": {
                "1794000000.000100": {
                    "ts": "1794000000.000100",
                    "user": "U1",
                    "text": "inline workspace test msg",
                }
            }
        },
    }
    inline_blob = wrap_idb_snappy(wrap_blink_v21(V8Serializer().dumps(state)))
    raw_k = b"\x01" + _varint(len("persist:root")) + "persist:root".encode("utf-16-be")
    _write_leveldb_log(
        idb_level / "000003.log",
        [(1, ccl_idb.IndexedDb.make_prefix(1, 1, 1) + raw_k, b"\x01" + inline_blob)],
    )

    settings = load_settings(data_dir=tmp_path / "data_inline", source=profile)
    run_snapshot_once(settings)

    repo = SqliteRepository(settings.archive_db, read_only=True)
    st = repo.stats("synthws")
    assert st["workspace"] != "unknown"
    assert st["messages"] == 1
    assert "C0INLINE1" in st["channels"]
    hits = repo.search_fts("inline", filters={"workspace": st["workspace"]}, limit=10)
    assert len(hits) == 1
    assert hits[0]["workspace_key"] == st["workspace"]
    repo.close()


def test_copilot_r2_sync_reconciles_folded_times_and_retargets_orphan_sighting(tmp_path: Path) -> None:
    from slack_cache_mcp.sync.apply import apply_change_row

    peer = SqliteRepository(tmp_path / "reconcile_peer.db")
    _seed_ws_and_channel(peer)
    ts = "1794000000.000700"
    filed_obs = _obs(
        "C0SYNTH1001",
        ts,
        "folded file msg",
        files=[{"id": "F99", "name": "spec.pdf"}],
    )
    unfiled_obs = _obs("C0SYNTH1001", ts, "folded file msg", files=[])
    other_ver = _obs("C0SYNTH1001", ts, "earlier edit", files=[])

    peer.ingest_observation(
        filed_obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T12:00:00Z",
        hlc="1-0-dev1",
    )
    # Add a second version so single-version fallback in resolve_content_sha256 cannot hide missing retargeting.
    peer.ingest_observation(
        other_ver,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-12-01T11:30:00Z",
        hlc="1-1-dev1",
    )
    peer.upsert_device("dev2", "peer2")
    # Pre-existing sighting referencing unfiled_obs.content_sha256 before the unfiled version arrives.
    peer._conn.execute(
        """
        INSERT INTO message_sightings(
          channel_id, ts, content_sha256, device_id, source,
          first_seen, last_seen, sightings, first_snapshot_id, last_snapshot_id,
          last_state_sha256
        ) VALUES (?, ?, ?, 'dev2', 'desktop.redux', '2026-12-01T09:00:00Z', '2026-12-01T09:00:00Z', 1, 'sp2', 'sp2', 'st2')
        """,
        ("C0SYNTH1001", ts, unfiled_obs.content_sha256),
    )
    peer._conn.commit()

    apply_change_row(
        peer,
        {
            "device_id": "dev2",
            "entity": "message_version",
            "entity_key": f"C0SYNTH1001|{ts}|{unfiled_obs.content_sha256}",
            "op": "upsert",
            "hlc": "2-0-dev2",
            "payload": {
                "channel_id": "C0SYNTH1001",
                "ts": ts,
                "workspace_key": "E0SYNTH1001",
                "content_sha256": unfiled_obs.content_sha256,
                "text": "folded file msg",
                "search_text": "folded file msg",
                "raw": unfiled_obs.raw,
                "source": "desktop.redux",
                "source_rank": 60,
                "first_seen": "2026-12-01T10:00:00Z",
                "last_seen": "2026-12-01T13:00:00Z",
            },
        },
    )

    mv = peer._conn.execute(
        "SELECT first_seen, last_seen FROM message_versions WHERE channel_id=? AND ts=? AND content_sha256=?",
        ("C0SYNTH1001", ts, filed_obs.content_sha256),
    ).fetchone()
    assert mv is not None
    # Reconciled from both 10:00-13:00 payload bounds and 09:00 pre-existing retargeted sighting.
    assert mv["first_seen"] == "2026-12-01T09:00:00.000000Z"
    assert mv["last_seen"] == "2026-12-01T13:00:00.000000Z"

    s_rows = peer._conn.execute(
        "SELECT content_sha256 FROM message_sightings WHERE channel_id=? AND ts=? AND device_id='dev2'",
        ("C0SYNTH1001", ts),
    ).fetchall()
    assert [r["content_sha256"] for r in s_rows] == [filed_obs.content_sha256]
    peer.close()


def test_copilot_r2_bounded_window_missing_last_reply_and_workspace_channel_filter(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "stats_bounds_ws.db")
    _seed_ws_and_channel(repo, workspace_key="E0WS1", domain="wsone", channel_id="C0WS1")
    repo.upsert_workspace(
        Workspace(
            workspace_key="E0WS2",
            team_id="T0WS2",
            enterprise_id="E0WS2",
            name="WSTWO",
            domain="wstwo",
            self_user_id="U2",
            self_is_guest=False,
            raw={},
        ),
        "1-0-dev1",
        "2026-11-01T00:00:00Z",
        device_id="dev1",
    )
    repo.upsert_channel(
        Channel(
            channel_id="C0WS2",
            workspace_key="E0WS2",
            context_team_id=None,
            name="other-ws-chan",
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

    # Nov root reporting 2 replies, 0 captured, NO latest_reply metadata.
    repo.ingest_observation(
        _obs("C0WS1", "1794700800.000100", "nov root no last_reply", workspace_key="E0WS1", reply_count=2, latest_reply=None),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T00:00:00Z",
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        _obs("C0WS2", "1795000000.000100", "ws2 msg", workspace_key="E0WS2"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-12-01T00:00:00Z",
        hlc="1-1-dev1",
    )

    # Bounded window (until Dec 1): min must be 0 because replies could be in Dec; max=2.
    bounded = repo.stats("wsone", since="2026-11-01T00:00:00Z", until="2026-12-01T00:00:00Z")
    assert bounded["missing_replies"] == {"min": 0, "max": 2}

    # Unbounded upper window (no until): all replies >= root >= since, so min=2, max=2.
    unbounded = repo.stats("wsone", since="2026-11-01T00:00:00Z")
    assert unbounded["missing_replies"] == {"min": 2, "max": 2}

    # Explicit channel belonging to another workspace must not leak freshness timestamps.
    cross_ws = repo.stats("wsone", channel="C0WS2")
    assert cross_ws["channels"] == {}
    same_ws = repo.stats("wsone", channel="C0WS1")
    assert "C0WS1" in same_ws["channels"]
    repo.close()


def test_copilot_r3_captured_floor_does_not_hide_higher_reported_reply_count(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "floor_vs_reported.db")
    _seed_ws_and_channel(repo)

    root_ts = "1794000000.000100"
    # Order 1: replies arrive before root metadata.
    for r_ts in ("1794000000.000300", "1794000000.000310"):
        repo.ingest_observation(
            _obs("C0SYNTH1001", r_ts, f"reply {r_ts}", thread_ts=root_ts),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s1",
            seen_at="2026-12-01T10:00:00Z",
            hlc="1-0-dev1",
        )
    repo.ingest_observation(
        _obs(
            "C0SYNTH1001",
            root_ts,
            "thread root",
            reply_count=10,
            latest_reply="1794000000.000305",
        ),
        device_id="dev1",
        snapshot_id="snap2",
        state_sha256="s2",
        seen_at="2026-12-01T10:05:00Z",
        hlc="2-0-dev1",
    )

    row = repo._conn.execute(
        "SELECT reply_count_reported, replies_captured, coverage_state, last_reply_ts "
        "FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C0SYNTH1001", root_ts),
    ).fetchone()
    assert row is not None
    assert row["reply_count_reported"] == 10
    assert row["replies_captured"] == 2
    assert row["coverage_state"] == "partial"
    assert row["last_reply_ts"] == "1794000000.000310"

    # Order 2: root arrives first, then replies arrive (captured_floor written after real obs).
    root_ts2 = "1794000000.000200"
    repo.ingest_observation(
        _obs(
            "C0SYNTH1001",
            root_ts2,
            "thread root 2",
            reply_count=10,
            latest_reply="1794000000.000305",
        ),
        device_id="dev1",
        snapshot_id="snap3",
        state_sha256="s3",
        seen_at="2026-12-01T10:06:00Z",
        hlc="3-0-dev1",
    )
    for r_ts in ("1794000000.000300", "1794000000.000310"):
        repo.ingest_observation(
            _obs("C0SYNTH1001", r_ts, f"reply2 {r_ts}", thread_ts=root_ts2),
            device_id="dev1",
            snapshot_id="snap4",
            state_sha256="s4",
            seen_at="2026-12-01T10:07:00Z",
            hlc="4-0-dev1",
        )
    row2 = repo._conn.execute(
        "SELECT reply_count_reported, replies_captured, coverage_state, last_reply_ts "
        "FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C0SYNTH1001", root_ts2),
    ).fetchone()
    assert row2 is not None
    assert row2["reply_count_reported"] == 10
    assert row2["replies_captured"] == 2
    assert row2["coverage_state"] == "partial"
    assert row2["last_reply_ts"] == "1794000000.000310"

    # Floor still applies when captured > reported.
    root_ts3 = "1794000000.000400"
    repo.ingest_observation(
        _obs(
            "C0SYNTH1001",
            root_ts3,
            "thread root 3",
            reply_count=1,
            latest_reply="1794000000.000405",
        ),
        device_id="dev1",
        snapshot_id="snap5",
        state_sha256="s5",
        seen_at="2026-12-01T10:08:00Z",
        hlc="5-0-dev1",
    )
    for r_ts in ("1794000000.000405", "1794000000.000410"):
        repo.ingest_observation(
            _obs("C0SYNTH1001", r_ts, f"reply3 {r_ts}", thread_ts=root_ts3),
            device_id="dev1",
            snapshot_id="snap6",
            state_sha256="s6",
            seen_at="2026-12-01T10:09:00Z",
            hlc="6-0-dev1",
        )
    row3 = repo._conn.execute(
        "SELECT reply_count_reported, replies_captured, coverage_state, last_reply_ts "
        "FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C0SYNTH1001", root_ts3),
    ).fetchone()
    assert row3 is not None
    assert row3["reply_count_reported"] == 2
    assert row3["replies_captured"] == 2
    assert row3["coverage_state"] == "complete"
    assert row3["last_reply_ts"] == "1794000000.000410"
    repo.close()


def test_copilot_r3_historical_idb_does_not_overwrite_authoritative_directory_or_flags(
    tmp_path: Path,
) -> None:
    from ccl_chromium_reader import ccl_chromium_indexeddb as ccl_idb

    def _varint(n: int) -> bytes:
        out = bytearray()
        while True:
            b = n & 0x7F
            n >>= 7
            if n:
                out.append(b | 0x80)
            else:
                out.append(b)
                break
        return bytes(out)

    def _idb_key(name: str) -> bytes:
        return ccl_idb.IndexedDb.make_prefix(1, 1, 1) + b"\x01" + _varint(len(name)) + name.encode("utf-16-be")

    def _idb_val(state: dict[str, object]) -> bytes:
        return b"\x01" + wrap_idb_snappy(wrap_blink_v21(V8Serializer().dumps(state)))

    # 1. Live .blob holds current directory + flags; historical live/deleted keys in LevelDB hold stale names & inverted flags.
    profile = tmp_path / "profile_hist_guard"
    idb_level = profile / "IndexedDB" / "https_app.slack.com_0.indexeddb.leveldb"
    idb_blob = profile / "IndexedDB" / "https_app.slack.com_0.indexeddb.blob" / "1" / "00"
    idb_level.mkdir(parents=True)
    idb_blob.mkdir(parents=True)
    (idb_level / "CURRENT").write_text("MANIFEST-000001\n", encoding="utf-8")
    (idb_level / "MANIFEST-000001").write_bytes(b"\x00")
    (profile / "local-settings.json").write_text("{}", encoding="utf-8")

    current_blob_state = {
        "bootData": {
            "user_id": "U0HIST1",
            "team_id": "T0HIST1",
        },
        "teams": {
            "T0HIST1": {
                "id": "T0HIST1",
                "name": "CURRENTWS",
                "domain": "currentws",
            }
        },
        "channels": {
            "C0HIST1": {
                "id": "C0HIST1",
                "name": "current-chan",
                "is_channel": True,
                "is_archived": False,
                "is_member": True,
                "is_ext_shared": False,
                "topic": {"value": "Current topic"},
            }
        },
        "members": {
            "U0HIST1": {
                "id": "U0HIST1",
                "team_id": "T0HIST1",
                "name": "curuser",
                "real_name": "Current User",
                "deleted": False,
                "is_restricted": False,
                "profile": {
                    "display_name": "Cur",
                },
            }
        },
        "messages": {
            "C0HIST1": {
                "1794000000.000100": {
                    "ts": "1794000000.000100",
                    "user": "U0HIST1",
                    "text": "hello",
                }
            }
        },
    }
    (idb_blob / "9").write_bytes(wrap_idb_snappy(wrap_blink_v21(V8Serializer().dumps(current_blob_state))))

    stale_deleted_state = {
        "bootData": {"user_id": "U0HIST1", "team_id": "T0HIST1"},
        "teams": {"T0HIST1": {"id": "T0HIST1", "name": "OLDDELETEDWS", "domain": "olddeleted"}},
        "channels": {
            "C0HIST1": {
                "id": "C0HIST1",
                "name": "old-deleted-chan",
                "is_channel": True,
                "is_archived": True,
                "is_member": False,
                "is_ext_shared": True,
                "topic": {"value": "Old topic"},
                "purpose": {"value": "Backfilled purpose"},
            }
        },
        "members": {
            "U0HIST1": {
                "id": "U0HIST1",
                "team_id": "T0HIST1",
                "name": "olddeluser",
                "real_name": "Old Del User",
                "deleted": True,
                "is_restricted": True,
                "profile": {"display_name": "OldDel", "title": "Backfilled Title"},
            }
        },
    }
    stale_live_state = {
        "bootData": {"user_id": "U0HIST1", "team_id": "T0HIST1"},
        "teams": {"T0HIST1": {"id": "T0HIST1", "name": "OLDLIVEWS", "domain": "oldlive"}},
        "channels": {
            "C0HIST1": {
                "id": "C0HIST1",
                "name": "old-live-chan",
                "is_channel": True,
                "is_archived": True,
                "is_member": False,
                "is_ext_shared": True,
                "topic": {"value": "Old live topic"},
            }
        },
        "members": {
            "U0HIST1": {
                "id": "U0HIST1",
                "team_id": "T0HIST1",
                "name": "oldliveuser",
                "real_name": "Old Live User",
                "deleted": True,
                "is_restricted": True,
                "profile": {"display_name": "OldLive"},
            }
        },
    }
    _write_leveldb_log(
        idb_level / "000003.log",
        [
            (1, _idb_key("persist:stale_deleted"), _idb_val(stale_deleted_state)),
            (0, _idb_key("persist:stale_deleted"), b""),
            (1, _idb_key("persist:stale_live"), _idb_val(stale_live_state)),
        ],
    )

    settings = load_settings(data_dir=tmp_path / "data_hist_guard", source=profile)
    run_snapshot_once(settings)

    repo = SqliteRepository(settings.archive_db, read_only=True)
    ws = repo._conn.execute("SELECT name, domain, self_is_guest FROM workspaces WHERE workspace_key='T0HIST1'").fetchone()
    assert ws is not None
    assert ws["name"] == "CURRENTWS"
    assert ws["domain"] == "currentws"
    assert ws["self_is_guest"] == 0

    ch = repo._conn.execute(
        "SELECT name, is_archived, is_member, is_ext_shared, topic, purpose FROM channels WHERE channel_id='C0HIST1'"
    ).fetchone()
    assert ch is not None
    assert ch["name"] == "current-chan"
    assert ch["is_archived"] == 0
    assert ch["is_member"] == 1
    assert ch["is_ext_shared"] == 0
    assert ch["topic"] == "Current topic"
    assert ch["purpose"] == "Backfilled purpose"

    u = repo._conn.execute(
        "SELECT name, real_name, display_name, title, is_deleted, is_restricted FROM users WHERE user_id='U0HIST1'"
    ).fetchone()
    assert u is not None
    assert u["name"] == "curuser"
    assert u["real_name"] == "Current User"
    assert u["display_name"] == "Cur"
    assert u["title"] == "Backfilled Title"
    assert u["is_deleted"] == 0
    assert u["is_restricted"] == 0
    repo.close()

    # 2. Inline-only DB (no live .blob): live state beats deleted even with lower seq,
    #    and higher seq live revision beats lower seq live revision on names & flags.
    profile2 = tmp_path / "profile_hist_rev"
    idb_level2 = profile2 / "IndexedDB" / "https_app.slack.com_0.indexeddb.leveldb"
    idb_level2.mkdir(parents=True)
    (idb_level2 / "CURRENT").write_text("MANIFEST-000001\n", encoding="utf-8")
    (idb_level2 / "MANIFEST-000001").write_bytes(b"\x00")
    (profile2 / "local-settings.json").write_text("{}", encoding="utf-8")

    older_live = {
        "bootData": {"user_id": "U0REV1", "team_id": "T0REV1"},
        "teams": {"T0REV1": {"id": "T0REV1", "name": "OLDREV", "domain": "oldrev"}},
        "channels": {
            "C0REV1": {"id": "C0REV1", "name": "old-rev-chan", "is_channel": True, "is_archived": True, "is_member": False}
        },
        "members": {"U0REV1": {"id": "U0REV1", "team_id": "T0REV1", "name": "oldrev", "deleted": True, "is_restricted": True}},
    }
    newer_live = {
        "bootData": {"user_id": "U0REV1", "team_id": "T0REV1"},
        "teams": {"T0REV1": {"id": "T0REV1", "name": "NEWREV", "domain": "newrev"}},
        "channels": {
            "C0REV1": {"id": "C0REV1", "name": "new-rev-chan", "is_channel": True, "is_archived": False, "is_member": True}
        },
        "members": {"U0REV1": {"id": "U0REV1", "team_id": "T0REV1", "name": "newrev", "deleted": False, "is_restricted": False}},
    }
    higher_seq_deleted = {
        "bootData": {"user_id": "U0REV1", "team_id": "T0REV1"},
        "teams": {"T0REV1": {"id": "T0REV1", "name": "DELREV", "domain": "delrev"}},
        "channels": {
            "C0REV1": {"id": "C0REV1", "name": "del-rev-chan", "is_channel": True, "is_archived": True, "is_member": False}
        },
        "members": {"U0REV1": {"id": "U0REV1", "team_id": "T0REV1", "name": "delrev", "deleted": True, "is_restricted": True}},
    }
    _write_leveldb_log(
        idb_level2 / "000003.log",
        [
            # Put newer_live at seq=2 and older_live at seq=1, then higher_seq_deleted deleted at seq=3-4.
            # Also key ordering tests reverse arrival: "persist:b_older" vs "persist:a_newer".
            (1, _idb_key("persist:b_older"), _idb_val(older_live)),
            (1, _idb_key("persist:a_newer"), _idb_val(newer_live)),
            (1, _idb_key("persist:c_deleted"), _idb_val(higher_seq_deleted)),
            (0, _idb_key("persist:c_deleted"), b""),
        ],
    )

    settings2 = load_settings(data_dir=tmp_path / "data_hist_rev", source=profile2)
    run_snapshot_once(settings2)

    repo2 = SqliteRepository(settings2.archive_db, read_only=True)
    ws2 = repo2._conn.execute("SELECT name, self_is_guest FROM workspaces WHERE workspace_key='T0REV1'").fetchone()
    assert ws2 is not None
    assert ws2["name"] == "NEWREV"
    assert ws2["self_is_guest"] == 0

    ch2 = repo2._conn.execute("SELECT name, is_archived, is_member FROM channels WHERE channel_id='C0REV1'").fetchone()
    assert ch2 is not None
    assert ch2["name"] == "new-rev-chan"
    assert ch2["is_archived"] == 0
    assert ch2["is_member"] == 1

    u2 = repo2._conn.execute("SELECT name, is_deleted FROM users WHERE user_id='U0REV1'").fetchone()
    assert u2 is not None
    assert u2["name"] == "newrev"
    assert u2["is_deleted"] == 0
    repo2.close()

