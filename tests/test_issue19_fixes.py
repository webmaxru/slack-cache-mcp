"""Issue #19 acceptance & regression tests: P2-1, P3-2, P3-3."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from slack_cache_mcp.config import load_settings
from slack_cache_mcp.desktop.slack import redux
from slack_cache_mcp.domain.models import Channel, MessageObservation, Workspace
from slack_cache_mcp.ingest.hashing import content_sha256
from slack_cache_mcp.mcp_server.server import build_server
from slack_cache_mcp.pipeline import run_snapshot_once
from slack_cache_mcp.store.sqlite.repo import SCHEMA_VERSION, SqliteRepository


def _setup(repo: SqliteRepository) -> None:
    repo.upsert_device("dev1", "test")
    repo.upsert_source("src1", "dev1", "desktop", "/tmp/slack", None)
    repo.upsert_workspace(
        Workspace(
            workspace_key="T09J9G50P00",
            team_id="T09J9G50P00",
            enterprise_id=None,
            name="Legora",
            domain="legora",
            self_user_id="U1",
            self_is_guest=False,
            raw={"id": "T09J9G50P00", "name": "Legora"},
        ),
        "1-0-dev1",
        "2026-11-20T00:00:00Z",
        device_id="dev1",
    )
    repo.upsert_channel(
        Channel(
            channel_id="C09J9G50PSQ",
            workspace_key="T09J9G50P00",
            context_team_id=None,
            name="general",
            kind="public",
            is_ext_shared=False,
            is_archived=False,
            is_member=True,
            topic=None,
            purpose=None,
            im_user_id=None,
            raw={"id": "C09J9G50PSQ", "name": "general"},
        ),
        "1-0-dev1",
        "2026-11-20T00:00:00Z",
        device_id="dev1",
    )
    repo.begin_snapshot("snap1", "src1", "test")


def _msg(
    channel_id: str,
    ts: str,
    text: str,
    *,
    thread_ts: str | None = None,
    reply_count: int | None = None,
    latest_reply: str | None = None,
    reply_users: list[str] | None = None,
    source: str = "redux.messages",
) -> MessageObservation:
    raw: dict[str, object] = {"ts": ts, "user": "U1", "text": text, "type": "message"}
    if thread_ts:
        raw["thread_ts"] = thread_ts
    if reply_count is not None:
        raw["reply_count"] = reply_count
    if latest_reply is not None:
        raw["latest_reply"] = latest_reply
    if reply_users is not None:
        raw["reply_users"] = reply_users
    return MessageObservation(
        channel_id=channel_id,
        ts=ts,
        workspace_key="T09J9G50P00",
        user_id="U1",
        thread_ts=thread_ts,
        subtype=None,
        text=text,
        search_text=text,
        content_sha256=content_sha256(raw),
        edited_ts=None,
        is_deletion=False,
        is_partial=False,
        source=source,
        source_rank=80,
        raw=raw,
        reply_count=reply_count,
        latest_reply=latest_reply,
        reply_users=reply_users or [],
        file_ids=[],
    )


def test_p2_1_count_verified_distinguishes_floor_from_observation(tmp_path: Path) -> None:
    """Floor-based complete threads must expose count_verified=False and complete_unverified."""
    repo = SqliteRepository(tmp_path / "p2-1.db")
    _setup(repo)

    # Thread A: verified complete (authoritative observation reply_count=2, 2 replies captured)
    ts_a = "1794838200.000100"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            ts_a,
            "verified root",
            reply_count=2,
            latest_reply="1794838202.000100",
            reply_users=["U1", "U2"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="sa0",
        seen_at="2026-11-20T10:00:00Z",
        hlc="1-0-dev1",
    )
    for i, rts in enumerate(("1794838201.000100", "1794838202.000100"), start=1):
        repo.ingest_observation(
            _msg("C09J9G50PSQ", rts, f"a reply {i}", thread_ts=ts_a),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256=f"sa{i}",
            seen_at="2026-11-20T10:05:00Z",
            hlc=f"{i + 1}-0-dev1",
        )

    # Thread B: floor-based complete (Slack reported reply_count=0 + reply_users, 2 replies captured)
    ts_b = "1794838300.000100"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            ts_b,
            "floor root",
            reply_count=0,
            latest_reply="1794838302.000100",
            reply_users=["U2", "U3"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="sb0",
        seen_at="2026-11-20T11:00:00Z",
        hlc="4-0-dev1",
    )
    for i, rts in enumerate(("1794838301.000100", "1794838302.000100"), start=1):
        repo.ingest_observation(
            _msg("C09J9G50PSQ", rts, f"b reply {i}", thread_ts=ts_b),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256=f"sb{i}",
            seen_at="2026-11-20T11:05:00Z",
            hlc=f"{i + 4}-0-dev1",
        )

    # Thread C: never_opened with reply_count=0 + reply_users (unknown total)
    ts_c = "1794838400.000100"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            ts_c,
            "never opened unknown",
            reply_count=0,
            reply_users=["U4"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="sc0",
        seen_at="2026-11-20T12:00:00Z",
        hlc="7-0-dev1",
    )

    ta = repo.get_thread("C09J9G50PSQ", ts_a)
    tb = repo.get_thread("C09J9G50PSQ", ts_b)
    tc = repo.get_thread("C09J9G50PSQ", ts_c)
    assert ta["coverage_state"] == "complete"
    assert ta["count_source"] == "observation"
    assert ta["count_verified"] is True

    assert tb["coverage_state"] == "complete"
    assert tb["reply_count_reported"] == 2
    assert tb["count_source"] == "captured_floor"
    assert tb["count_verified"] is False

    assert tc["coverage_state"] == "never_opened"
    assert tc["reply_count_reported"] == 0
    assert tc["count_verified"] is False

    listed = {t["thread_ts"]: t for t in repo.list_threads(channel="C09J9G50PSQ")}
    assert listed[ts_a]["count_verified"] is True
    assert listed[ts_b]["count_verified"] is False
    assert listed[ts_c]["count_verified"] is False

    st = repo.stats("legora", detail=True)
    ts_counts = st["threads_started"]
    # 'complete' count stays unchanged (2); 'complete_unverified' reports the floor subset (1)
    assert ts_counts["complete"] == 2
    assert ts_counts["complete_unverified"] == 1
    assert ts_counts["never_opened"] == 1
    assert ts_counts["total"] == 3

    detail_by_ts = {d["thread_ts"]: d for d in st["missing_replies"]["detail"]}
    assert ts_a not in detail_by_ts
    assert detail_by_ts[ts_b]["count_verified"] is False
    assert detail_by_ts[ts_b]["count_source"] == "captured_floor"
    assert detail_by_ts[ts_b]["coverage_state"] == "complete"
    assert detail_by_ts[ts_c]["count_verified"] is False
    assert detail_by_ts[ts_c]["coverage_state"] == "never_opened"

    # Later authoritative observation arrives for Thread B with reply_count=4 -> partial & verified
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            ts_b,
            "floor root",
            reply_count=4,
            latest_reply="1794838304.000100",
            reply_users=["U2", "U3"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="sb_auth",
        seen_at="2026-11-21T08:00:00Z",
        hlc="8-0-dev1",
    )
    tb_after = repo.get_thread("C09J9G50PSQ", ts_b)
    assert tb_after["reply_count_reported"] == 4
    assert tb_after["count_source"] == "observation"
    assert tb_after["coverage_state"] == "partial"
    assert tb_after["count_verified"] is True

    st_after = repo.stats("legora")
    assert st_after["threads_started"]["complete"] == 1
    assert st_after["threads_started"]["complete_unverified"] == 0
    assert st_after["threads_started"]["partial"] == 1

    # Also verify floor -> observation when authoritative count equals captured floor
    ts_d = "1794838500.000100"
    repo.ingest_observation(
        _msg("C09J9G50PSQ", "1794838501.000100", "d reply 1", thread_ts=ts_d),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="sd1",
        seen_at="2026-11-20T13:00:00Z",
        hlc="9-0-dev1",
    )
    assert repo.get_thread("C09J9G50PSQ", ts_d)["count_verified"] is False
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            ts_d,
            "d root",
            reply_count=1,
            latest_reply="1794838501.000100",
            reply_users=["U1"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="sd_auth",
        seen_at="2026-11-21T09:00:00Z",
        hlc="10-0-dev1",
    )
    td_after = repo.get_thread("C09J9G50PSQ", ts_d)
    assert td_after["coverage_state"] == "complete"
    assert td_after["count_source"] == "observation"
    assert td_after["count_verified"] is True
    repo.close()


def test_p3_2_redux_zero_with_users_normalizes_to_none() -> None:
    """observation_from_message treats reply_count=0 with reply evidence as None."""
    msg = {
        "ts": "1794838200.000100",
        "user": "U1",
        "text": "hello",
        "type": "message",
        "reply_count": 0,
        "reply_users": ["U2"],
    }
    obs = redux.observation_from_message(
        msg,
        channel_id="C09J9G50PSQ",
        workspace_key="T09J9G50P00",
        source="redux.messages",
    )
    assert obs is not None
    assert obs.reply_count is None
    assert obs.reply_users == ["U2"]

    msg_zero_only = {
        "ts": "1794838200.000200",
        "user": "U1",
        "text": "no replies",
        "type": "message",
        "reply_count": 0,
    }
    obs2 = redux.observation_from_message(
        msg_zero_only,
        channel_id="C09J9G50PSQ",
        workspace_key="T09J9G50P00",
        source="redux.messages",
    )
    assert obs2 is not None
    assert obs2.reply_count == 0


def test_p3_2_observation_coalescing_and_max_observations(tmp_path: Path) -> None:
    """Identical sightings coalesce with first_seen/last_seen/sightings; max_observations caps output."""
    repo = SqliteRepository(tmp_path / "p3-2.db")
    _setup(repo)
    tts = "1794839000.000100"

    # 5 identical sightings of reply_count=3 -> 1 coalesced row with sightings=5
    for idx in range(5):
        repo.ingest_observation(
            _msg(
                "C09J9G50PSQ",
                tts,
                "root",
                reply_count=3,
                latest_reply="1794839003.000100",
                reply_users=["U1", "U2"],
            ),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s1",
            seen_at=f"2026-11-20T0{idx}:00:00Z",
            hlc=f"{idx + 1}-0-dev1",
        )

    # Distinct change to reply_count=4 -> new row, then 2 more identical sightings -> sightings=3
    for idx in range(5, 8):
        repo.ingest_observation(
            _msg(
                "C09J9G50PSQ",
                tts,
                "root",
                reply_count=4,
                latest_reply="1794839004.000100",
                reply_users=["U1", "U2", "U3"],
            ),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s2",
            seen_at=f"2026-11-20T0{idx}:00:00Z",
            hlc=f"{idx + 1}-0-dev1",
        )

    # Transient drop back to 3 -> distinct transition preserved (not collapsed into first run)
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            tts,
            "root",
            reply_count=3,
            latest_reply="1794839003.000100",
            reply_users=["U1", "U2"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s3",
        seen_at="2026-11-20T08:00:00Z",
        hlc="9-0-dev1",
    )

    thr = repo.get_thread("C09J9G50PSQ", tts)
    obs = thr["observations"]
    assert len(obs) == 3
    # Ordered newest first
    assert obs[0]["reply_count"] == 3
    assert obs[0]["first_seen"] == "2026-11-20T08:00:00.000000Z"
    assert obs[0]["last_seen"] == "2026-11-20T08:00:00.000000Z"
    assert obs[0]["sightings"] == 1

    assert obs[1]["reply_count"] == 4
    assert obs[1]["first_seen"] == "2026-11-20T05:00:00.000000Z"
    assert obs[1]["last_seen"] == "2026-11-20T07:00:00.000000Z"
    assert obs[1]["sightings"] == 3

    assert obs[2]["reply_count"] == 3
    assert obs[2]["first_seen"] == "2026-11-20T00:00:00.000000Z"
    assert obs[2]["last_seen"] == "2026-11-20T04:00:00.000000Z"
    assert obs[2]["sightings"] == 5

    assert thr["reply_count_last_seen"] == "2026-11-20T08:00:00.000000Z"

    # Now test default cap max_observations=20 on a 30-change thread
    tts2 = "1794839100.000100"
    for idx in range(30):
        repo.ingest_observation(
            _msg(
                "C09J9G50PSQ",
                tts2,
                "root2",
                reply_count=idx + 1,
                latest_reply=f"17948391{idx + 1:02d}.000100",
                reply_users=["U1"],
            ),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256=f"m{idx}",
            seen_at=f"2026-11-21T{idx // 60:02d}:{idx % 60:02d}:00Z",
            hlc=f"{20 + idx}-0-dev1",
        )
    thr2_default = repo.get_thread("C09J9G50PSQ", tts2)
    assert len(thr2_default["observations"]) == 20
    assert thr2_default["observations"][0]["reply_count"] == 30
    assert thr2_default["observations"][-1]["reply_count"] == 11

    thr2_all = repo.get_thread("C09J9G50PSQ", tts2, max_observations=50)
    assert len(thr2_all["observations"]) == 30

    listed_capped = repo.list_threads(
        channel="C09J9G50PSQ", include_observations=True, max_observations=5
    )
    by_ts = {t["thread_ts"]: t for t in listed_capped}
    assert len(by_ts[tts2]["observations"]) == 5
    assert by_ts[tts2]["observations"][0]["reply_count"] == 30

    # MCP server registers get_thread / list_threads with max_observations
    repo.close()
    srv_dir = tmp_path / "srv"
    settings = load_settings(data_dir=srv_dir)
    settings.archive_db.parent.mkdir(parents=True, exist_ok=True)
    (tmp_path / "p3-2.db").replace(settings.archive_db)
    mcp = build_server(settings)
    assert callable(mcp.tool)


def test_p3_2_v8_to_v9_migration_coalesces_and_remaps_provenance(tmp_path: Path) -> None:
    """Opening a v8 DB upgrades to v9, coalesces duplicates, clears 0-with-users, and remaps refs."""
    db_path = tmp_path / "v8-legacy.db"
    repo = SqliteRepository(db_path)
    _setup(repo)
    tts = "1794839500.000100"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            tts,
            "root",
            reply_count=3,
            latest_reply="1794839503.000100",
            reply_users=["U1", "U2"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="sv8",
        seen_at="2026-11-20T01:00:00Z",
        hlc="1-0-dev1",
    )
    # Simulate legacy v8 state directly in SQLite: duplicate consecutive rows,
    # a 0-with-users observation, and reply_count_reported_source pointing to the LATER duplicate.
    conn = repo._conn  # noqa: SLF001
    conn.execute("DELETE FROM thread_observations WHERE channel_id=? AND thread_ts=?", ("C09J9G50PSQ", tts))
    for oa in ("2026-11-20T01:00:00Z", "2026-11-20T02:00:00Z", "2026-11-20T03:00:00Z"):
        conn.execute(
            """
            INSERT INTO thread_observations(
              channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
              observed_at, source, first_seen, last_seen, sightings
            ) VALUES (?, ?, 3, '1794839503.000100', '["U1","U2"]', ?, 'redux.messages', '', '', 1)
            """,
            ("C09J9G50PSQ", tts, oa),
        )
    conn.execute(
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES (?, ?, 0, NULL, '["U1","U2"]', '2026-11-20T04:00:00Z', 'redux.messages', '', '', 1)
        """,
        ("C09J9G50PSQ", tts),
    )
    conn.execute(
        """
        UPDATE threads
        SET reply_count_reported=3,
            count_source='observation',
            reply_count_observed_at='2026-11-20T01:00:00Z',
            reply_count_last_seen='2026-11-20T03:00:00Z',
            reply_count_reported_source='{"source":"redux.messages","observed_at":"2026-11-20T03:00:00Z"}'
        WHERE channel_id=? AND thread_ts=?
        """,
        ("C09J9G50PSQ", tts),
    )
    conn.execute("UPDATE meta SET value='8' WHERE key='schema_version'")
    conn.execute("DELETE FROM meta WHERE key='thread_observations_coalesce_v9'")
    conn.commit()
    repo.close()

    # Re-open triggers migration to v9
    migrated = SqliteRepository(db_path)
    assert migrated.get_meta("schema_version") == SCHEMA_VERSION
    assert migrated.get_meta("thread_observations_coalesce_v9") == "1"

    thr = migrated.get_thread("C09J9G50PSQ", tts)
    assert thr["reply_count_reported"] == 3
    assert thr["count_source"] == "observation"
    # Provenance pointer remapped to surviving earliest row of the coalesced run
    src = json.loads(thr["reply_count_reported_source"])
    assert src["source"] == "redux.messages"
    # Provenance may retain a bare or padded observed_at depending on migrate order.
    assert src["observed_at"] in {
        "2026-11-20T01:00:00Z",
        "2026-11-20T01:00:00.000000Z",
    }
    assert len(thr["observations"]) == 2
    newest, oldest = thr["observations"][0], thr["observations"][1]
    assert newest["reply_count"] is None  # zero-with-users cleared to NULL
    assert oldest["reply_count"] == 3
    assert oldest["first_seen"] == "2026-11-20T01:00:00.000000Z"
    assert oldest["last_seen"] == "2026-11-20T03:00:00.000000Z"
    assert oldest["sightings"] == 3
    migrated.close()


def _make_idb_profile_with_historical(root: Path) -> Path:
    """Create a synthetic Slack profile with IndexedDB containing live + historical records."""
    from ccl_chromium_reader import ccl_chromium_indexeddb as ccl_idb

    from tests.fixture_gen.v8_serialize import V8Serializer, wrap_blink_v21, wrap_idb_snappy
    from tests.test_issue17_fixes import _idb_string_key, _varint, _write_leveldb_log

    profile = root / "profile"
    idb_level = profile / "IndexedDB" / "https_app.slack.com_0.indexeddb.leveldb"
    idb_blob = profile / "IndexedDB" / "https_app.slack.com_0.indexeddb.blob"
    idb_level.mkdir(parents=True, exist_ok=True)
    idb_blob.mkdir(parents=True, exist_ok=True)
    (idb_level / "CURRENT").write_text("MANIFEST-000001\n", encoding="utf-8")
    (idb_level / "MANIFEST-000001").write_bytes(b"\x00")
    (profile / "local-settings.json").write_text("{}", encoding="utf-8")

    def _redux_payload(ts: str, text: str) -> dict[str, object]:
        return {
            "bootData": {
                "team_id": "T0SYNTHAAA",
                "user_id": "U0SELF0001",
                "enterprise_id": "E0SYNTHAAA",
            },
            "teams": {
                "T0SYNTHAAA": {
                    "id": "T0SYNTHAAA",
                    "name": "Synth",
                    "domain": "synth",
                    "enterprise_id": "E0SYNTHAAA",
                }
            },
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

    live_blob = wrap_idb_snappy(
        wrap_blink_v21(V8Serializer().dumps(_redux_payload("1763400900.000100", "live idb msg")))
    )
    hist_blob = wrap_idb_snappy(
        wrap_blink_v21(V8Serializer().dumps(_redux_payload("1763400901.000100", "deleted hist msg")))
    )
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
    store_meta_key = (
        ccl_idb.IndexedDb.make_prefix(db_id, 0, 0) + b"\x32" + _varint(store_id) + b"\x00"
    )
    k_hist = ccl_idb.IndexedDb.make_prefix(db_id, store_id, 1) + _idb_string_key("persist:hist")
    entries = [
        (1, global_meta_key, b"\x01"),
        (1, store_meta_key, store_name.encode("utf-16-be")),
        (
            1,
            ccl_idb.IndexedDb.make_prefix(db_id, store_id, 1)
            + _idb_string_key("persist:live"),
            b"\x01" + live_blob,
        ),
        (1, k_hist, b"\x01" + hist_blob),
        (0, k_hist, b""),
    ]
    _write_leveldb_log(idb_level / "000003.log", entries)
    return profile


def test_p3_3_historical_yield_counts_matched_and_last_run_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Historical bucket unifies errors/messages, counts matched records, and splits last-run vs lifetime."""
    profile = _make_idb_profile_with_historical(tmp_path)
    data = tmp_path / "data"
    settings = load_settings(data_dir=data, source=profile)

    # First run harvests IDB records
    res1 = run_snapshot_once(settings)
    sy1 = res1["sources"][0]["source_yield"]
    assert "idb.historical" not in sy1
    assert sy1.get("idb.leveldb.historical", {}).get("messages", 0) >= 1

    # Second run: unchanged IDB -> skipped_unchanged, errors_last_run=0 while lifetime keeps errors
    res2 = run_snapshot_once(settings)
    sy2 = res2["sources"][0]["source_yield"]
    assert "idb.historical" not in sy2
    assert sy2.get("idb.leveldb.historical", {}).get("errors", 0) == 0

    # Force a fresh IDB re-scan on third run (by clearing fp meta) when messages already exist in DB:
    # matched historical messages must STILL count toward messages and messages_matched!
    repo_rw = SqliteRepository(settings.archive_db)
    repo_rw._conn.execute("DELETE FROM meta WHERE key LIKE 'idb_harvest_fp:%'")  # noqa: SLF001
    repo_rw._conn.commit()
    repo_rw.close()

    res3 = run_snapshot_once(settings)
    sy3 = res3["sources"][0]["source_yield"]
    assert sy3.get("idb.leveldb.historical", {}).get("messages", 0) >= 1

    repo = SqliteRepository(settings.archive_db, read_only=True)
    report = {r["source_name"]: r for r in repo.source_yield_report()}
    assert "idb.historical" not in report
    hist = report["idb.leveldb.historical"]
    assert hist["messages"] >= 2
    assert hist["messages_matched"] >= 1
    assert hist["messages_last_run"] >= 1
    assert hist["messages_matched_last_run"] >= 1
    assert hist["messages_new_last_run"] == 0
    assert hist["errors_lifetime"] == hist["errors"]
    assert "errors_last_run" in hist

    status = repo.cache_status()
    assert status["schema_version"] == SCHEMA_VERSION
    assert "historical_error_classes" in status
    assert "historical_error_classes_last_run" in status
    assert "historical_metrics" in status
    hm = status["historical_metrics"]
    # Issue #23: ``messages`` is distinct records; sum-of-runs is separate.
    assert hm["messages"] >= 1
    assert hm.get("messages_sum_of_runs", hm["messages"]) >= 2
    assert hm["messages_matched"] >= 1
    assert hm["messages_matched_last_run"] >= 1
    assert hm["errors_lifetime"] >= hm["errors_last_run"]

    # Also verify legacy idb.historical rows merge cleanly in source_yield_report()
    repo.close()
    repo_w = SqliteRepository(settings.archive_db)
    repo_w.begin_snapshot("snap-legacy", res3["sources"][0]["source_id"], "test")
    repo_w.record_source_yield(
        "snap-legacy",
        "idb.historical",
        messages=0,
        errors=5,
        extras={"error_classes": {"deleted_no_value": 5}, "hard_errors": 0},
    )
    repo_w.finish_snapshot(
        "snap-legacy",
        files_copied=0,
        bytes_copied=0,
        states_decoded=0,
        decode_errors=5,
        stats_json="{}",
    )
    merged_report = {r["source_name"]: r for r in repo_w.source_yield_report()}
    assert "idb.historical" not in merged_report
    assert merged_report["idb.leveldb.historical"]["errors_lifetime"] >= 5
    repo_w.close()
    del monkeypatch


def test_p3_2_raw_sql_insert_without_new_columns_still_works(tmp_path: Path) -> None:
    """Backward compatibility: raw INSERT into thread_observations without first_seen/last_seen/sightings."""
    db_path = tmp_path / "compat.db"
    repo = SqliteRepository(db_path)
    _setup(repo)
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json, observed_at, source
        ) VALUES ('C09J9G50PSQ', '1794840000.000100', 2, '1794840002.000100', '["U1"]', '2026-11-20T00:00:00Z', 'redux.messages')
        """
    )
    repo._conn.commit()  # noqa: SLF001
    thr = repo.get_thread("C09J9G50PSQ", "1794840000.000100")
    assert len(thr["observations"]) == 1
    assert thr["observations"][0]["first_seen"] == "2026-11-20T00:00:00.000000Z"
    assert thr["observations"][0]["last_seen"] == "2026-11-20T00:00:00.000000Z"
    assert thr["observations"][0]["sightings"] == 1
    repo.close()


def test_v8_to_v9_raw_sqlite_table_without_columns_migrates(tmp_path: Path) -> None:
    """Opening an actual v8 SQLite schema (without first_seen/last_seen/sightings) migrates cleanly."""
    db_path = tmp_path / "real-v8.db"
    repo = SqliteRepository(db_path)
    _setup(repo)
    repo.close()

    conn = sqlite3.connect(db_path)
    conn.execute("DROP TABLE thread_observations")
    conn.execute(
        """
        CREATE TABLE thread_observations (
          channel_id TEXT NOT NULL,
          thread_ts TEXT NOT NULL,
          reply_count INTEGER,
          latest_reply TEXT,
          reply_users_json TEXT,
          observed_at TEXT NOT NULL,
          source TEXT NOT NULL,
          PRIMARY KEY (channel_id, thread_ts, observed_at, source)
        ) STRICT
        """
    )
    conn.execute(
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json, observed_at, source
        ) VALUES
          ('C09J9G50PSQ', '1794841000.000100', 2, '1794841002.000100', '["U1"]', '2026-11-20T01:00:00.000000Z', 'redux.messages'),
          ('C09J9G50PSQ', '1794841000.000100', 2, '1794841002.000100', '["U1"]', '2026-11-20T02:00:00.000000Z', 'redux.messages')
        """
    )
    conn.execute("UPDATE meta SET value='8' WHERE key='schema_version'")
    conn.execute("DELETE FROM meta WHERE key='thread_observations_coalesce_v9'")
    conn.commit()
    conn.close()

    reopened = SqliteRepository(db_path)
    assert reopened.get_meta("schema_version") == SCHEMA_VERSION
    thr = reopened.get_thread("C09J9G50PSQ", "1794841000.000100")
    assert len(thr["observations"]) == 1
    assert thr["observations"][0]["sightings"] == 2
    assert thr["observations"][0]["first_seen"] == "2026-11-20T01:00:00.000000Z"
    assert thr["observations"][0]["last_seen"] == "2026-11-20T02:00:00.000000Z"
    reopened.close()


def test_copilot_delayed_observation_splits_coalesced_run(tmp_path: Path) -> None:
    """Delayed out-of-order observations split coalesced runs without losing sightings or overlapping."""
    repo = SqliteRepository(tmp_path / "split.db")
    _setup(repo)
    tts = "1794842000.000100"

    # Run 1: [01:00, 03:00] with reply_count=3, sightings=2
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=3, reply_users=["U1"]),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-11-20T01:00:00Z",
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=3, reply_users=["U1"]),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-11-20T03:00:00Z",
        hlc="2-0-dev1",
    )
    # Delayed observation arrives at exact PK 01:00 with reply_count=2
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=2, reply_users=["U1"]),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s0",
        seen_at="2026-11-20T01:00:00Z",
        hlc="3-0-dev1",
    )

    obs1 = sorted(
        repo.get_thread("C09J9G50PSQ", tts)["observations"],
        key=lambda o: o["first_seen"],
    )
    assert [(o["first_seen"], o["last_seen"], o["reply_count"], o["sightings"]) for o in obs1] == [
        ("2026-11-20T01:00:00.000000Z", "2026-11-20T01:00:00.000000Z", 2, 2),
        ("2026-11-20T03:00:00.000000Z", "2026-11-20T03:00:00.000000Z", 3, 1),
    ]

    # Run 2: [05:00, 07:00] with reply_count=4, sightings=2
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=4, reply_users=["U1"]),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s4",
        seen_at="2026-11-20T05:00:00Z",
        hlc="4-0-dev1",
    )
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=4, reply_users=["U1"]),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s4",
        seen_at="2026-11-20T07:00:00Z",
        hlc="5-0-dev1",
    )
    # Delayed observation arrives strictly inside [05:00, 07:00] at 06:00 with reply_count=5
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=5, reply_users=["U1"]),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s5",
        seen_at="2026-11-20T06:00:00Z",
        hlc="6-0-dev1",
    )

    obs2 = sorted(
        repo.get_thread("C09J9G50PSQ", tts)["observations"],
        key=lambda o: o["first_seen"],
    )
    assert [(o["first_seen"], o["last_seen"], o["reply_count"], o["sightings"]) for o in obs2] == [
        ("2026-11-20T01:00:00.000000Z", "2026-11-20T01:00:00.000000Z", 2, 2),
        ("2026-11-20T03:00:00.000000Z", "2026-11-20T03:00:00.000000Z", 3, 1),
        ("2026-11-20T05:00:00.000000Z", "2026-11-20T05:00:00.000000Z", 4, 1),
        ("2026-11-20T06:00:00.000000Z", "2026-11-20T06:00:00.000000Z", 5, 1),
        ("2026-11-20T07:00:00.000000Z", "2026-11-20T07:00:00.000000Z", 4, 1),
    ]

    # Endpoint case (last_seen): count=3 at 01:00, 02:00, 03:00 followed by count=4 at 03:00
    tts_end = "1794842100.000100"
    for idx, ts_str in enumerate(
        ("2026-11-20T01:00:00.000000Z", "2026-11-20T02:00:00.000000Z", "2026-11-20T03:00:00.000000Z"), start=1
    ):
        repo.ingest_observation(
            _msg("C09J9G50PSQ", tts_end, "end root", reply_count=3, reply_users=["U1"]),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="se1",
            seen_at=ts_str,
            hlc=f"1{idx}-0-dev1",
        )
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts_end, "end root", reply_count=4, reply_users=["U1"]),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="se2",
        seen_at="2026-11-20T03:00:00Z",
        hlc="19-0-dev1",
    )
    obs_end = sorted(
        repo.get_thread("C09J9G50PSQ", tts_end)["observations"],
        key=lambda o: o["first_seen"],
    )
    assert [(o["first_seen"], o["last_seen"], o["reply_count"], o["sightings"]) for o in obs_end] == [
        ("2026-11-20T01:00:00.000000Z", "2026-11-20T02:00:00.000000Z", 3, 2),
        ("2026-11-20T03:00:00.000000Z", "2026-11-20T03:00:00.000000Z", 4, 2),
    ]
    repo.close()


def test_copilot_readonly_unmigrated_v8_db_reads_cleanly(tmp_path: Path) -> None:
    """Read-only server/repository reads unmigrated v8 DBs without failing on missing columns."""
    srv_dir = tmp_path / "srv"
    settings = load_settings(data_dir=srv_dir)
    settings.archive_db.parent.mkdir(parents=True, exist_ok=True)
    repo = SqliteRepository(settings.archive_db)
    _setup(repo)
    tts = "1794843000.000100"
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=1, reply_users=["U1"]),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="sv8ro",
        seen_at="2026-11-20T01:00:00Z",
        hlc="1-0-dev1",
    )
    repo.close()

    conn = sqlite3.connect(settings.archive_db)
    conn.execute("DROP TABLE thread_observations")
    conn.execute(
        """
        CREATE TABLE thread_observations (
          channel_id TEXT NOT NULL,
          thread_ts TEXT NOT NULL,
          reply_count INTEGER,
          latest_reply TEXT,
          reply_users_json TEXT,
          observed_at TEXT NOT NULL,
          source TEXT NOT NULL,
          PRIMARY KEY (channel_id, thread_ts, observed_at, source)
        ) STRICT
        """
    )
    conn.execute(
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json, observed_at, source
        ) VALUES ('C09J9G50PSQ', ?, 1, NULL, '["U1"]', '2026-11-20T01:00:00Z', 'redux.messages')
        """,
        (tts,),
    )
    conn.execute("UPDATE meta SET value='8' WHERE key='schema_version'")
    conn.commit()
    conn.close()

    ro = SqliteRepository(settings.archive_db, read_only=True)
    thr = ro.get_thread("C09J9G50PSQ", tts)
    assert len(thr["observations"]) == 1
    assert thr["observations"][0]["sightings"] == 1
    assert thr["observations"][0]["first_seen"] == "2026-11-20T01:00:00.000000Z"
    listed = ro.list_threads(channel="C09J9G50PSQ", include_observations=True)
    assert len(listed) == 1
    assert len(listed[0]["observations"]) == 1
    ro.close()

    mcp = build_server(settings)
    assert callable(mcp.tool)


def test_copilot_undated_seed_without_count_source_is_unverified(tmp_path: Path) -> None:
    """Threads with reply_count_reported>0 and count_source=None must expose count_verified=False."""
    repo = SqliteRepository(tmp_path / "seed.db")
    _setup(repo)
    tts = "1794844000.000100"
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "seed root"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="ss0",
        seen_at="2026-11-20T00:00:00Z",
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        _msg("C09J9G50PSQ", "1794844001.000100", "reply 1", thread_ts=tts),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="ss1",
        seen_at="2026-11-20T00:05:00Z",
        hlc="2-0-dev1",
    )
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE threads
        SET reply_count_reported=1, count_source=NULL, coverage_state='complete'
        WHERE channel_id=? AND thread_ts=?
        """,
        ("C09J9G50PSQ", tts),
    )
    repo._conn.commit()  # noqa: SLF001

    assert repo.get_thread("C09J9G50PSQ", tts)["count_verified"] is False
    listed = repo.list_threads(channel="C09J9G50PSQ")
    assert listed[0]["count_verified"] is False
    st = repo.stats("legora", detail=True)
    assert st["threads_started"]["complete_unverified"] == 1
    assert st["missing_replies"]["detail"][0]["count_verified"] is False
    repo.close()


def test_copilot_zero_with_users_conflict_merge_normalized(tmp_path: Path) -> None:
    """Merging 0 (no users) with 0+users at same timestamp/source normalizes merged count to None."""
    repo = SqliteRepository(tmp_path / "merge-zero.db")
    _setup(repo)
    for idx, max_merge in enumerate((False, True)):
        tts = f"179484500{idx}.000100"
        repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
            channel_id="C09J9G50PSQ",
            thread_ts=tts,
            reply_count=0,
            latest_reply=None,
            reply_users_json=None,
            observed_at="2026-11-20T01:00:00Z",
            source="redux.messages",
            max_merge_on_conflict=max_merge,
        )
        repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
            channel_id="C09J9G50PSQ",
            thread_ts=tts,
            reply_count=0,
            latest_reply=None,
            reply_users_json='["U2"]',
            observed_at="2026-11-20T01:00:00Z",
            source="redux.messages",
            max_merge_on_conflict=max_merge,
        )
        row = repo._conn.execute(  # noqa: SLF001
            "SELECT reply_count, reply_users_json FROM thread_observations WHERE thread_ts=?",
            (tts,),
        ).fetchone()
        assert row["reply_count"] is None
        assert row["reply_users_json"] == '["U2"]'
    repo.close()


def test_copilot_multi_profile_cycle_aggregates_last_run_and_errors(tmp_path: Path) -> None:
    """Multi-profile snapshot cycles aggregate *_last_run counters and error classes across all profiles."""
    repo = SqliteRepository(tmp_path / "multiprofile.db")
    repo.upsert_device("dev1", "test")
    repo.upsert_source("src-a", "dev1", "desktop", "/tmp/slack-a", None)
    repo.upsert_source("src-b", "dev1", "win-store", "/tmp/slack-b", None)

    cycle_stats = json.dumps({"cycle_id": "cycle-1"})
    repo.begin_snapshot("snap-a", "src-a", "manual")
    repo.record_source_yield(
        "snap-a",
        "idb.leveldb.historical",
        messages=2,
        errors=3,
        extras={
            "messages_new": 1,
            "messages_matched": 1,
            "hard_errors": 1,
            "error_classes": {"deleted_no_value": 2, "corrupt_blob": 1},
        },
    )
    repo.finish_snapshot(
        "snap-a",
        files_copied=1,
        bytes_copied=10,
        states_decoded=1,
        decode_errors=3,
        stats_json=cycle_stats,
    )

    repo.begin_snapshot("snap-b", "src-b", "manual")
    repo.record_source_yield(
        "snap-b",
        "idb.leveldb.historical",
        messages=4,
        errors=5,
        extras={
            "messages_new": 2,
            "messages_matched": 2,
            "hard_errors": 2,
            "error_classes": {"deleted_no_value": 4, "truncated_record": 1},
        },
    )
    repo.finish_snapshot(
        "snap-b",
        files_copied=1,
        bytes_copied=10,
        states_decoded=1,
        decode_errors=5,
        stats_json=cycle_stats,
    )

    report = {r["source_name"]: r for r in repo.source_yield_report()}
    hist = report["idb.leveldb.historical"]
    assert hist["messages_last_run"] == 6
    assert hist["messages_new_last_run"] == 3
    assert hist["messages_matched_last_run"] == 3
    assert hist["errors_last_run"] == 8
    assert hist["hard_errors_last_run"] == 3

    status = repo.cache_status()
    assert status["historical_metrics"]["errors_last_run"] == 8
    assert status["historical_metrics"]["messages_last_run"] == 6
    err_classes = {
        c["class"]: c["count"] for c in status["historical_error_classes_last_run"]
    }
    assert err_classes == {
        "deleted_no_value": 6,
        "corrupt_blob": 1,
        "truncated_record": 1,
    }

    # Mid-cycle: Profile A finishes cycle-2 and Profile B begins cycle-2 (not finished yet).
    # Cycle membership persisted at begin_snapshot ensures Profile A is not dropped.
    repo.begin_snapshot("snap-a2", "src-a", "manual", cycle_id="cycle-2")
    repo.record_source_yield(
        "snap-a2",
        "idb.leveldb.historical",
        messages=3,
        errors=2,
        extras={
            "messages_new": 2,
            "messages_matched": 1,
            "hard_errors": 0,
            "error_classes": {"deleted_no_value": 2},
        },
    )
    repo.finish_snapshot(
        "snap-a2",
        files_copied=1,
        bytes_copied=10,
        states_decoded=1,
        decode_errors=2,
        stats_json=json.dumps({"cycle_id": "cycle-2"}),
    )
    repo.begin_snapshot("snap-b2", "src-b", "manual", cycle_id="cycle-2")

    mid_report = {r["source_name"]: r for r in repo.source_yield_report()}
    assert mid_report["idb.leveldb.historical"]["messages_last_run"] == 3
    assert mid_report["idb.leveldb.historical"]["errors_last_run"] == 2
    mid_status = repo.cache_status()
    assert mid_status["historical_metrics"]["errors_last_run"] == 2
    assert mid_status["historical_error_classes_last_run"] == [
        {"class": "deleted_no_value", "count": 2}
    ]
    repo.close()


def test_copilot_pre_v8_backfill_does_not_double_count_child_sightings(
    tmp_path: Path,
) -> None:
    """Upgrading when thread_observation_sightings already has backfill rows never doubles counts."""
    db_path = tmp_path / "pre-v8-backfill.db"
    repo = SqliteRepository(db_path)
    _setup(repo)
    tts = "1794846000.000100"
    repo._upsert_synthetic_thread_observation(  # noqa: SLF001
        "C09J9G50PSQ",
        tts,
        reply_count=2,
        latest_reply="1794846002.000100",
        reply_users_json='["U1"]',
        observed_at="2026-11-20T01:00:00Z",
        source="recovered_backup",
    )
    repo._upsert_synthetic_thread_observation(  # noqa: SLF001
        "C09J9G50PSQ",
        tts,
        reply_count=2,
        latest_reply="1794846002.000100",
        reply_users_json='["U1"]',
        observed_at="2026-11-20T02:00:00Z",
        source="recovered_backup",
    )
    # Re-run v9 migration (as if an earlier pre-v8 backfill seeded child sightings first)
    repo._conn.execute("DELETE FROM meta WHERE key='thread_observations_coalesce_v9'")  # noqa: SLF001
    repo._conn.commit()  # noqa: SLF001
    repo._migrate_issue19_schema()  # noqa: SLF001

    child_sum = repo._conn.execute(  # noqa: SLF001
        """
        SELECT SUM(sighting_count) AS s
        FROM thread_observation_sightings
        WHERE channel_id='C09J9G50PSQ' AND thread_ts=?
        """,
        (tts,),
    ).fetchone()["s"]
    assert child_sum == 2

    # Splitting at 02:00 with a different count must preserve exact sighting counts (2 + 1 = 3 total)
    repo._upsert_synthetic_thread_observation(  # noqa: SLF001
        "C09J9G50PSQ",
        tts,
        reply_count=3,
        latest_reply="1794846003.000100",
        reply_users_json='["U1","U2"]',
        observed_at="2026-11-20T02:00:00Z",
        source="recovered_backup",
    )
    obs = sorted(
        repo.get_thread("C09J9G50PSQ", tts)["observations"],
        key=lambda o: o["first_seen"],
    )
    assert [(o["first_seen"], o["reply_count"], o["sightings"]) for o in obs] == [
        ("2026-11-20T01:00:00.000000Z", 2, 1),
        ("2026-11-20T02:00:00.000000Z", 3, 2),
    ]
    repo.close()


def test_copilot_split_merges_adjacent_matching_runs_and_remaps_provenance(
    tmp_path: Path,
) -> None:
    """Correcting/splitting a run merges newly matching neighbors and remaps provenance."""
    repo = SqliteRepository(tmp_path / "merge-neighbors.db")
    _setup(repo)
    tts = "1794847000.000100"
    src = "redux.messages"
    repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=3,
        latest_reply=None,
        reply_users_json=None,
        observed_at="2026-11-20T01:00:00Z",
        source=src,
    )
    repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=4,
        latest_reply=None,
        reply_users_json=None,
        observed_at="2026-11-20T02:00:00Z",
        source=src,
    )
    repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=3,
        latest_reply=None,
        reply_users_json=None,
        observed_at="2026-11-20T03:00:00Z",
        source=src,
    )
    # Seed threads row pointing provenance at the 03:00 run (which will merge into 01:00).
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT OR REPLACE INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          updated_hlc, coverage_state, reply_count_reported_source, count_source
        ) VALUES ('C09J9G50PSQ', ?, 3, 0, '1-0-dev1', 'never_opened', ?, 'observation')
        """,
        (tts, json.dumps({"source": src, "observed_at": "2026-11-20T03:00:00.000000Z"}, separators=(",", ":"))),
    )
    repo._conn.commit()  # noqa: SLF001

    # Correct 02:00 to rc=3 -> all 3 runs must merge into one 01:00..03:00 run with 4 sightings.
    keeper_oa = repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=3,
        latest_reply=None,
        reply_users_json=None,
        observed_at="2026-11-20T02:00:00Z",
        source=src,
        max_merge_on_conflict=False,
    )
    assert keeper_oa == "2026-11-20T01:00:00.000000Z"
    obs = repo.get_thread("C09J9G50PSQ", tts)["observations"]
    assert len(obs) == 1
    assert obs[0]["reply_count"] == 3
    assert obs[0]["first_seen"] == "2026-11-20T01:00:00.000000Z"
    assert obs[0]["last_seen"] == "2026-11-20T03:00:00.000000Z"
    assert obs[0]["sightings"] == 4

    prov = repo.get_thread("C09J9G50PSQ", tts)["reply_count_reported_source"]
    assert json.loads(prov) == {"source": src, "observed_at": "2026-11-20T01:00:00.000000Z"}

    # Verify child sightings belong to survivor and sum to 4.
    child_rows = repo._conn.execute(  # noqa: SLF001
        """
        SELECT run_observed_at, SUM(sighting_count) AS total
        FROM thread_observation_sightings
        WHERE channel_id='C09J9G50PSQ' AND thread_ts=?
        GROUP BY run_observed_at
        """,
        (tts,),
    ).fetchall()
    assert [(r["run_observed_at"], r["total"]) for r in child_rows] == [
        ("2026-11-20T01:00:00.000000Z", 4)
    ]

    # Also test splitting tail of a run so the split tail merges with a matching successor.
    tts2 = "1794847001.000100"
    for oa, rc in [
        ("2026-11-20T01:00:00.000000Z", 4),
        ("2026-11-20T02:00:00.000000Z", 4),
        ("2026-11-20T03:00:00.000000Z", 3),
    ]:
        repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
            channel_id="C09J9G50PSQ",
            thread_ts=tts2,
            reply_count=rc,
            latest_reply=None,
            reply_users_json=None,
            observed_at=oa,
            source=src,
        )
    oa2 = repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts2,
        reply_count=3,
        latest_reply=None,
        reply_users_json=None,
        observed_at="2026-11-20T02:00:00Z",
        source=src,
        max_merge_on_conflict=False,
    )
    assert oa2 == "2026-11-20T02:00:00.000000Z"
    obs2 = sorted(
        repo.get_thread("C09J9G50PSQ", tts2)["observations"],
        key=lambda o: o["first_seen"],
    )
    assert [
        (o["first_seen"], o["last_seen"], o["reply_count"], o["sightings"])
        for o in obs2
    ] == [
        ("2026-11-20T01:00:00.000000Z", "2026-11-20T01:00:00.000000Z", 4, 1),
        ("2026-11-20T02:00:00.000000Z", "2026-11-20T03:00:00.000000Z", 3, 3),
    ]
    repo.close()


def test_copilot_readonly_legacy_zero_with_reply_evidence_normalized(
    tmp_path: Path,
) -> None:
    """Read-only open of legacy v8 DB normalizes reply_count=0 with reply evidence to None."""
    db_path = tmp_path / "legacy-v8-zero.db"
    repo = SqliteRepository(db_path)
    _setup(repo)
    tts = "1794848000.000100"
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=1, reply_users=["U1"]),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="sv8zero",
        seen_at="2026-11-20T01:00:00Z",
        hlc="1-0-dev1",
    )
    repo.close()

    conn = sqlite3.connect(db_path)
    conn.execute("DROP TABLE thread_observations")
    conn.execute(
        """
        CREATE TABLE thread_observations (
          channel_id TEXT NOT NULL,
          thread_ts TEXT NOT NULL,
          reply_count INTEGER,
          latest_reply TEXT,
          reply_users_json TEXT,
          observed_at TEXT NOT NULL,
          source TEXT NOT NULL,
          PRIMARY KEY (channel_id, thread_ts, observed_at, source)
        ) STRICT
        """
    )
    conn.execute(
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json, observed_at, source
        ) VALUES ('C09J9G50PSQ', ?, 0, NULL, '["U1"]', '2026-11-20T01:00:00Z', 'redux.messages')
        """,
        (tts,),
    )
    conn.execute(
        """
        UPDATE threads
        SET reply_count_reported=0, count_source=NULL, reply_users_json='["U1"]'
        WHERE channel_id='C09J9G50PSQ' AND thread_ts=?
        """,
        (tts,),
    )
    conn.execute("UPDATE meta SET value='8' WHERE key='schema_version'")
    conn.commit()
    conn.close()

    ro = SqliteRepository(db_path, read_only=True)
    thr = ro.get_thread("C09J9G50PSQ", tts)
    assert thr["count_verified"] is False
    assert len(thr["observations"]) == 1
    assert thr["observations"][0]["reply_count"] is None

    listed = ro.list_threads(channel="C09J9G50PSQ", include_observations=True)
    assert len(listed) == 1
    assert listed[0]["count_verified"] is False
    assert listed[0]["observations"][0]["reply_count"] is None
    ro.close()


def test_copilot_raw_inserted_run_extended_then_split_preserves_initial_sighting(
    tmp_path: Path,
) -> None:
    """Raw-inserted run without child sightings preserves earlier sightings if extended then split."""
    repo = SqliteRepository(tmp_path / "raw-extend-split.db")
    _setup(repo)
    tts = "1794849000.000100"
    src = "redux.messages"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json, observed_at, source
        ) VALUES ('C09J9G50PSQ', ?, 2, NULL, '["U1"]', '2026-11-20T01:00:00Z', ?)
        """,
        (tts, src),
    )
    repo._conn.commit()  # noqa: SLF001

    # Extend at 03:00 with identical signature.
    repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=2,
        latest_reply=None,
        reply_users_json='["U1"]',
        observed_at="2026-11-20T03:00:00Z",
        source=src,
    )
    # Delayed change at 02:00 splits the extended run into 01:00, 02:00, 03:00.
    repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=3,
        latest_reply="1794849003.000100",
        reply_users_json='["U1","U2"]',
        observed_at="2026-11-20T02:00:00Z",
        source=src,
    )
    obs = sorted(
        repo.get_thread("C09J9G50PSQ", tts)["observations"],
        key=lambda o: o["first_seen"],
    )
    assert [(o["first_seen"], o["reply_count"], o["sightings"]) for o in obs] == [
        ("2026-11-20T01:00:00.000000Z", 2, 1),
        ("2026-11-20T02:00:00.000000Z", 3, 1),
        ("2026-11-20T03:00:00.000000Z", 2, 1),
    ]
    repo.close()
