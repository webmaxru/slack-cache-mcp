"""Issue #23 acceptance & regression tests: chimera, known-gen, ingested_at, snapshots."""

from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path

from slack_cache_mcp.domain.models import Channel, MessageObservation, Workspace
from slack_cache_mcp.ingest.hashing import content_sha256
from slack_cache_mcp.pipeline import (
    _hist_dense_rank_plan,
    _ordered_seen_at,
    _utc_now,
)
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


_CHIMERA_SQL = """
SELECT o.channel_id, o.thread_ts, o.reply_count, o.latest_reply, o.source
FROM thread_observations o
WHERE o.source NOT IN ('captured_floor','recovered_backup') AND o.source NOT LIKE 'derived.%'
  AND o.reply_count IS NOT NULL
  AND EXISTS (SELECT 1 FROM thread_observations p
              WHERE p.channel_id=o.channel_id AND p.thread_ts=o.thread_ts
                AND p.source NOT IN ('captured_floor','recovered_backup')
                AND p.source NOT LIKE 'derived.%'
                AND p.reply_count < o.reply_count
                AND CAST(p.latest_reply AS REAL) >= CAST(o.latest_reply AS REAL))
"""

_V5_CHIMERA_SQL = """
SELECT o.* FROM thread_observations o JOIN threads t USING(channel_id, thread_ts)
WHERE o.source NOT IN ('captured_floor','recovered_backup') AND o.source NOT LIKE 'derived.%'
  AND o.reply_count >= t.reply_count_reported
  AND CAST(o.latest_reply AS REAL) < CAST(t.last_reply_ts AS REAL)
"""


def test_schema_version_is_12(tmp_path: Path) -> None:
    """Fresh archive lands on schema v12; prior migration markers still set."""
    repo = SqliteRepository(tmp_path / "v12.db")
    assert SCHEMA_VERSION == "12"
    assert repo.get_meta("schema_version") == "12"
    assert repo.get_meta("issue23_observation_integrity_v10") == "1"
    assert repo.get_meta("issue25_observation_integrity_v11") == "1"
    assert repo.get_meta("issue29_generation_identity_v12") == "1"
    cols = {
        r[1] for r in repo._conn.execute("PRAGMA table_info(messages)").fetchall()  # noqa: SLF001
    }
    assert "ingested_at" in cols
    snap_cols = {
        r[1] for r in repo._conn.execute("PRAGMA table_info(snapshots)").fetchall()  # noqa: SLF001
    }
    assert "status" in snap_cols
    repo.close()


def test_p1_1_reply_does_not_create_raw_parent_chimera(tmp_path: Path) -> None:
    """Reply messages must not frankenstein (parent_rc, reply_ts) under raw sources."""
    repo = SqliteRepository(tmp_path / "chimera.db")
    _setup(repo)
    root = "1794394524.922309"
    true_latest = "1795109289.818659"
    reply_ts = "1794396041.001669"
    seen = "2026-12-03T13:26:17Z"

    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            root,
            "root",
            reply_count=61,
            latest_reply=true_latest,
            reply_users=["U1"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=seen,
        hlc="1000-0-dev1",
    )
    # Same-instant reply ingest previously produced chimera (61, reply_ts).
    repo.ingest_observation(
        _msg("C09J9G50PSQ", reply_ts, "reply", thread_ts=root),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=seen,
        hlc="1000-1-dev1",
    )

    raw_obs = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply, source FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
        """,
        ("C09J9G50PSQ", root),
    ).fetchall()
    pairs = {(r["reply_count"], r["latest_reply"]) for r in raw_obs}
    assert (61, true_latest) in pairs
    assert (61, reply_ts) not in pairs

    derived = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='derived.captured_reply'
        """,
        ("C09J9G50PSQ", root),
    ).fetchall()
    assert any(r["latest_reply"] == reply_ts and r["reply_count"] is None for r in derived)

    assert repo._conn.execute(_CHIMERA_SQL).fetchall() == []  # noqa: SLF001
    thr = repo.get_thread("C09J9G50PSQ", root)
    assert thr is not None
    assert thr["reply_count_reported"] == 61
    repo.close()


def test_p1_1_merge_sigs_non_max_never_frankensteins(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "merge.db")
    _setup(repo)
    tts = "1794478796.142119"
    seen = "2026-12-03T13:26:17Z"
    # Parent observation
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at=seen,
        reply_count=17,
        latest_reply="1796116451.598779",
        reply_users=["U1"],
        source="redux.messages",
        hlc="1000-0-dev1",
    )
    # Same-instant conflicting signature (would have been a reply-ts fill-in)
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at=seen,
        reply_count=None,
        latest_reply="1796048079.298539",
        reply_users=None,
        source="redux.messages",
        hlc="1000-1-dev1",
    )
    rows = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
        """,
        ("C09J9G50PSQ", tts),
    ).fetchall()
    pairs = {(r["reply_count"], r["latest_reply"]) for r in rows}
    # Incomplete same-instant evidence is absorbed as a re-sight of the complete
    # run — never frankensteined into (17, older_reply_ts).
    assert pairs == {(17, "1796116451.598779")}
    assert repo._conn.execute(_CHIMERA_SQL).fetchall() == []  # noqa: SLF001
    repo.close()


def test_p1_2_known_generation_skips_thread_obs_restamp(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "known.db")
    _setup(repo)
    tts = "1790000000.000001"
    first_seen = "2026-11-30T21:11:00Z"
    later = "2026-12-07T20:41:22Z"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            tts,
            "root",
            reply_count=10,
            latest_reply="1794574486.058199",
            source="edge.redux.messages",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="edge-sha",
        seen_at=first_seen,
        hlc="1000-0-dev1",
    )
    before = repo._conn.execute(  # noqa: SLF001
        """
        SELECT last_seen, sightings FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='edge.redux.messages'
        """,
        ("C09J9G50PSQ", tts),
    ).fetchone()
    assert before is not None
    assert before["last_seen"] == "2026-11-30T21:11:00.000000Z"
    sightings_before = int(before["sightings"])

    # Idle re-sight without thread observations (known-generation path).
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            tts,
            "root",
            reply_count=10,
            latest_reply="1794574486.058199",
            source="edge.redux.messages",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="edge-sha",
        seen_at=later,
        hlc="2000-0-dev1",
        record_thread_observations=False,
    )
    after = repo._conn.execute(  # noqa: SLF001
        """
        SELECT last_seen, sightings FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='edge.redux.messages'
        """,
        ("C09J9G50PSQ", tts),
    ).fetchone()
    assert after["last_seen"] == "2026-11-30T21:11:00.000000Z"
    assert int(after["sightings"]) == sightings_before
    repo.close()


def test_p1_3_whats_new_uses_ingested_at_not_first_seen(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "whatsnew.db")
    _setup(repo)
    capture_time = "2026-12-03T09:12:01Z"
    write_time = "2026-12-03T15:41:00Z"
    client_since = "2026-12-03T14:53:56Z"

    repo.ingest_observation(
        _msg("C09J9G50PSQ", "1795443569.208079", "backfilled reply", thread_ts="1792671527.891619"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="vault-old",
        seen_at=capture_time,
        hlc="1000-0-dev1",
        ingested_at=write_time,
    )
    row = repo._conn.execute(  # noqa: SLF001
        "SELECT first_seen, ingested_at FROM messages WHERE ts=?",
        ("1795443569.208079",),
    ).fetchone()
    assert row["first_seen"] == "2026-12-03T09:12:01.000000Z"
    assert row["ingested_at"] == write_time

    # Filtering on first_seen would miss this; ingested_at must surface it.
    result = repo.whats_new(since=client_since, workspace="T09J9G50P00", limit=50)
    ts_set = {m["ts"] for m in result["messages"]}
    assert "1795443569.208079" in ts_set
    assert "cursor" in result
    repo.close()


def test_p1_3_change_log_hlc_strictly_monotonic(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "hlc.db")
    _setup(repo)
    # Insert with a backdated HLC after a newer one — insert_change_log_row must bump.
    repo.append_entity_change(
        hlc="2000-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key="C|1|a",
        payload={"channel_id": "C", "ts": "1", "content_sha256": "a"},
    )
    repo.append_entity_change(
        hlc="1000-0-dev1",  # older than previous
        device_id="dev1",
        entity="message_version",
        entity_key="C|2|b",
        payload={"channel_id": "C", "ts": "2", "content_sha256": "b"},
    )
    bad = repo._conn.execute(  # noqa: SLF001
        """
        SELECT COUNT(*) AS c FROM change_log a
        JOIN change_log b ON b.seq = a.seq + 1
        WHERE b.hlc <= a.hlc
        """
    ).fetchone()["c"]
    assert bad == 0
    repo.close()


def test_p2_1_reader_never_sees_half_applied_state(tmp_path: Path) -> None:
    """Concurrent reader during a commit=False batch only sees before or after."""
    repo = SqliteRepository(tmp_path / "txn.db")
    _setup(repo)
    tts = "1793911596.092969"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            tts,
            "root",
            reply_count=6,
            latest_reply="1795086381.644259",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-03T14:51:46Z",
        hlc="1000-0-dev1",
    )

    seen_states: list[set[tuple[int | None, str | None]]] = []
    stop = threading.Event()

    def reader() -> None:
        # Separate connection (read-only) to observe committed state only.
        ro = sqlite3.connect(f"file:{tmp_path / 'txn.db'}?mode=ro", uri=True)
        ro.row_factory = sqlite3.Row
        while not stop.is_set():
            rows = ro.execute(
                """
                SELECT reply_count, latest_reply FROM thread_observations
                WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
                """,
                ("C09J9G50PSQ", tts),
            ).fetchall()
            seen_states.append({(r["reply_count"], r["latest_reply"]) for r in rows})
            time.sleep(0.001)
        ro.close()

    t = threading.Thread(target=reader, daemon=True)
    t.start()
    # Batch of same-instant writes under one transaction.
    for i, lr in enumerate(["1794916782.292299", "1795086381.644259"]):
        repo.ingest_observation(
            _msg(
                "C09J9G50PSQ",
                tts,
                f"root-{i}",
                reply_count=4 if i == 0 else 6,
                latest_reply=lr,
            ),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256=f"s{i}",
            seen_at="2026-12-03T14:58:01Z",
            hlc=f"1001-{i}-dev1",
            commit=False,
            reproject=False,
        )
    repo._conn.commit()  # noqa: SLF001
    stop.set()
    t.join(timeout=2)

    final = {
        (r["reply_count"], r["latest_reply"])
        for r in repo._conn.execute(  # noqa: SLF001
            """
            SELECT reply_count, latest_reply FROM thread_observations
            WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
            """,
            ("C09J9G50PSQ", tts),
        ).fetchall()
    }
    # Every observed committed snapshot must be a subset of the final set
    # or the pre-batch singleton — never a transient mid-merge chimera alone.
    for snap in seen_states:
        assert snap <= final or snap == {(6, "1795086381.644259")} or snap == set()
    repo.close()


def test_p2_2_ordered_seen_at_preserves_seq_order() -> None:
    base = "2026-12-03T13:26:17Z"
    a = _ordered_seen_at(base, 12)
    b = _ordered_seen_at(base, 14)
    c = _ordered_seen_at(base, 17)
    assert a < b < c
    # Always-padded ISO-8601 (no #seq: suffix) for get_thread clients.
    assert a == "2026-12-03T13:26:17.000012Z"
    assert _ordered_seen_at(base, 0) == "2026-12-03T13:26:17.000000Z"
    assert "T" in a and a.endswith("Z") and "#" not in a
    # Lexical order at the whole-second boundary (bare …:18Z would sort wrong).
    assert _ordered_seen_at(base, 999_999) < _ordered_seen_at(base, 1_000_000)
    assert _ordered_seen_at(base, 1_000_000) < _ordered_seen_at(base, 1_000_001)
    assert _ordered_seen_at(base, 1_000_000) == "2026-12-03T13:26:18.000000Z"
    assert _ordered_seen_at(base, 1_000_001) == "2026-12-03T13:26:18.000001Z"
    # Dense ranks stay near the capture second (not raw LevelDB seq as elapsed time).
    assert _ordered_seen_at(base, 5_000).startswith("2026-12-03T13:26:17.")
    assert len({_ordered_seen_at(base, s) for s in (0, 1, 999_999, 1_000_000)}) == 4
    # Ordinary cycle stamps use the same padded form, so lexical order is consistent.
    assert _utc_now().endswith(".000000Z")
    assert _ordered_seen_at(base, 0) < _ordered_seen_at(base, 1)
    assert _ordered_seen_at("2026-12-03T13:26:17.000000Z", 1) < "2026-12-03T13:26:18.000000Z"


def test_p2_2_hist_dense_rank_plan_merges_state_and_message() -> None:
    """Harvest must rank state + standalone message in one global IDB-seq stream."""
    plan = _hist_dense_rank_plan([(100, "state"), (1, "message"), (50, "state")])
    assert plan == [
        (1, "message", 0),
        (50, "state", 1),
        (100, "state", 2),
    ]
    base = "2026-12-03T13:26:17.000000Z"
    stamps = [_ordered_seen_at(base, rank) for _seq, _kind, rank in plan]
    assert stamps == [
        "2026-12-03T13:26:17.000000Z",
        "2026-12-03T13:26:17.000001Z",
        "2026-12-03T13:26:17.000002Z",
    ]
    assert stamps[0] < stamps[1] < stamps[2]


def test_p1_1_merge_sigs_rejects_partial_cross_fill(tmp_path: Path) -> None:
    """(rc=17, lr=None) + (rc=None, lr=reply) must not become (17, reply)."""
    repo = SqliteRepository(tmp_path / "partial.db")
    _setup(repo)
    tts = "1794478796.142119"
    seen = "2026-12-03T13:26:17Z"
    repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=17,
        latest_reply=None,
        reply_users_json=None,
        observed_at=seen,
        source="redux.messages",
        max_merge_on_conflict=False,
    )
    repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=None,
        latest_reply="1796048079.298539",
        reply_users_json=None,
        observed_at=seen,
        source="redux.messages",
        max_merge_on_conflict=False,
    )
    pairs = {
        (r["reply_count"], r["latest_reply"])
        for r in repo._conn.execute(  # noqa: SLF001
            """
            SELECT reply_count, latest_reply FROM thread_observations
            WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
            """,
            ("C09J9G50PSQ", tts),
        ).fetchall()
    }
    assert (17, "1796048079.298539") not in pairs
    assert (17, None) in pairs
    repo.close()


def test_p2_3_keeps_older_pair_despite_newer_higher_count(tmp_path: Path) -> None:
    """Older (rc, tip) with rc==captured is history, not floor leakage (issue #25 R7)."""
    repo = SqliteRepository(tmp_path / "p23.db")
    _setup(repo)
    tts = "1795715125.355459"
    # True decoded observation
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            tts,
            "root",
            reply_count=10,
            latest_reply="1796276429.705339",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-06T17:00:00Z",
        hlc="1000-0-dev1",
    )
    # Simulate captured replies so replies_captured == 5
    for i in range(5):
        rts = f"179606000{i}.000001"
        repo.ingest_observation(
            _msg("C09J9G50PSQ", rts, f"r{i}", thread_ts=tts),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s1",
            seen_at="2026-12-06T17:01:00Z",
            hlc=f"1000-{i + 1}-dev1",
        )
    # Older pair with rc==captured must be kept even when a higher newer tip exists.
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-06T17:02:41Z",
        reply_count=5,
        latest_reply="1796060188.235409",
        reply_users=None,
        source="redux.messages",
        hlc="2000-0-dev1",
    )
    kept = repo._conn.execute(  # noqa: SLF001
        """
        SELECT 1 FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
          AND reply_count=5 AND latest_reply='1796060188.235409'
        """,
        ("C09J9G50PSQ", tts),
    ).fetchone()
    assert kept is not None
    repo.close()


def test_p2_4_abort_unfinished_and_snapshot_required(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "snap.db")
    _setup(repo)
    # Leave an unfinished snapshot.
    repo.begin_snapshot("snap_open", "src1", "poll")
    open_row = repo._conn.execute(  # noqa: SLF001
        "SELECT finished_at, status FROM snapshots WHERE snapshot_id='snap_open'"
    ).fetchone()
    assert open_row["finished_at"] is None

    # Next begin must abort the open one.
    repo.begin_snapshot("snap_next", "src1", "poll")
    aborted = repo._conn.execute(  # noqa: SLF001
        "SELECT finished_at, status FROM snapshots WHERE snapshot_id='snap_open'"
    ).fetchone()
    assert aborted["finished_at"] is not None
    assert aborted["status"] == "aborted"

    # Missing snapshot ids are auto-created so sightings never dangle.
    repo.ingest_observation(
        _msg("C09J9G50PSQ", "1790000001.000001", "x"),
        device_id="dev1",
        snapshot_id="missing-snap",
        state_sha256="s",
        seen_at="2026-12-03T12:00:00Z",
        hlc="1000-0-dev1",
    )
    assert (
        repo._conn.execute(  # noqa: SLF001
            "SELECT 1 FROM snapshots WHERE snapshot_id='missing-snap'"
        ).fetchone()
        is not None
    )
    repo.close()


def test_p3_count_messages_excludes_edit_artifacts(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "count.db")
    _setup(repo)
    repo.ingest_observation(
        _msg("C09J9G50PSQ", "1790000001.000001", "real"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-12-01T12:00:00Z",
        hlc="1000-0-dev1",
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO messages(
          channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
          thread_ts, is_reply, subtype, text, search_text, current_sha256,
          version_count, edited_ts, deleted_state, reply_count, latest_reply,
          reply_users_json, has_files, has_links, content_kind, file_ids_json,
          is_edit_artifact, first_seen, last_seen, ingested_at
        ) VALUES (
          'C09J9G50PSQ', '1790000002.000001', 1790000002.000001, 'T09J9G50P00',
          'U1', NULL, NULL, NULL, 0, NULL, '', '', 'deadbeef',
          1, NULL, 'none', NULL, NULL, NULL, 0, 0, NULL, NULL,
          1, '2026-12-01T12:00:00Z', '2026-12-01T12:00:00Z', '2026-12-01T12:00:00Z'
        )
        """
    )
    repo._conn.commit()  # noqa: SLF001
    assert repo.count_messages("C09J9G50PSQ") == 1
    status = repo.cache_status(workspace="T09J9G50P00")
    assert "last_new_generation_at" in status
    assert "last_new_generation_by_workspace" in status
    repo.close()


def test_v10_migration_deletes_chimera_rows(tmp_path: Path) -> None:
    """Opening a DB with planted chimera rows repairs them on migrate."""
    db = tmp_path / "planted.db"
    repo = SqliteRepository(db)
    _setup(repo)
    tts = "1794394524.922309"
    # Plant a true pair and a chimera under raw source by writing SQL directly.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 61, 61, '1795109289.818659', '1-0-dev1', 'complete')
        """,
        ("C09J9G50PSQ", tts),
    )
    for rc, lr, oa in (
        (61, "1795109289.818659", "2026-12-01T00:00:00Z"),
        (61, "1794396041.001669", "2026-12-03T13:26:17Z"),  # chimera
    ):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO thread_observations(
              channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
              observed_at, source, first_seen, last_seen, sightings
            ) VALUES (?, ?, ?, ?, NULL, ?, 'redux.messages', ?, ?, 1)
            """,
            ("C09J9G50PSQ", tts, rc, lr, oa, oa, oa),
        )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue23_observation_integrity_v10'"
    )
    repo._conn.commit()  # noqa: SLF001
    before = len(repo._conn.execute(_V5_CHIMERA_SQL).fetchall())  # noqa: SLF001
    assert before >= 1
    repo.close()

    # Re-open triggers migration.
    migrated = SqliteRepository(db)
    assert migrated.get_meta("issue23_observation_integrity_v10") == "1"
    deleted = int(migrated.get_meta("issue23_v10_chimeras_deleted") or "0")
    assert deleted >= 1
    assert migrated._conn.execute(_V5_CHIMERA_SQL).fetchall() == []  # noqa: SLF001
    assert migrated._conn.execute(_CHIMERA_SQL).fetchall() == []  # noqa: SLF001
    migrated.close()


def test_v10_migration_normalizes_bare_iso_timestamps(tmp_path: Path) -> None:
    """Legacy …:SSZ stamps become …:SS.000000Z so they sort before padded peers."""
    db = tmp_path / "bare_iso.db"
    repo = SqliteRepository(db)
    _setup(repo)
    tts = "1794478796.142119"
    for key in (
        "issue23_normalize_iso_frac_v10",
        "issue23_normalize_iso_frac_v10_safe",
        "issue23_normalize_iso_frac_v10_safe2",
        "issue23_normalize_iso_frac_v10_safe3",
        "issue23_normalize_iso_frac_v10_safe4",
        "issue23_normalize_iso_frac_v10_safe5",
    ):
        repo._conn.execute("DELETE FROM meta WHERE key=?", (key,))  # noqa: SLF001
    # Bare row + already-padded collision on the same PK stem, plus a snapshot.
    # Bare first_seen would lexically beat padded .000001 if compared unpadded.
    # Bare has concrete (rc,lr); padded has NULL rc — merge must keep bare evidence.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES
          (?, ?, 12, '1795444241.229239', NULL,
           '2026-12-03T13:26:17Z', 'redux.messages',
           '2026-12-03T13:26:17Z', '2026-12-03T13:26:17Z', 2),
          (?, ?, NULL, NULL, NULL,
           '2026-12-03T13:26:17.000000Z', 'redux.messages',
           '2026-12-03T13:26:17.000001Z', '2026-12-03T13:26:18.000000Z', 3)
        """,
        ("C09J9G50PSQ", tts, "C09J9G50PSQ", tts),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observation_sightings(
          channel_id, thread_ts, source, run_observed_at, sighting_at, sighting_count
        ) VALUES
          (?, ?, 'redux.messages', '2026-12-03T13:26:17Z', '2026-12-03T13:26:17Z', 4),
          (?, ?, 'redux.messages', '2026-12-03T13:26:17.000000Z',
           '2026-12-03T13:26:17.000000Z', 5)
        """,
        ("C09J9G50PSQ", tts, "C09J9G50PSQ", tts),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE snapshots SET started_at='2026-12-03T12:00:00Z',
                             finished_at='2026-12-03T12:01:00Z'
        WHERE snapshot_id='snap1'
        """
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()

    migrated = SqliteRepository(db)
    assert migrated.get_meta("issue23_normalize_iso_frac_v10_safe5") == "1"
    rows = migrated._conn.execute(  # noqa: SLF001
        """
        SELECT observed_at, first_seen, last_seen, sightings, reply_count, latest_reply
        FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
        """,
        ("C09J9G50PSQ", tts),
    ).fetchall()
    assert len(rows) == 1
    row = rows[0]
    assert row["observed_at"] == "2026-12-03T13:26:17.000000Z"
    # Padded before min: bare …:17Z must not win over …:17.000001Z.
    assert row["first_seen"] == "2026-12-03T13:26:17.000000Z"
    assert row["last_seen"] == "2026-12-03T13:26:18.000000Z"
    assert int(row["sightings"]) >= 5
    assert int(row["reply_count"]) == 12
    assert row["latest_reply"] == "1795444241.229239"
    assert row["observed_at"] < "2026-12-03T13:26:17.000001Z"
    kids = migrated._conn.execute(  # noqa: SLF001
        """
        SELECT run_observed_at, sighting_at, sighting_count
        FROM thread_observation_sightings
        WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
        """,
        ("C09J9G50PSQ", tts),
    ).fetchall()
    assert kids[0]["run_observed_at"] == "2026-12-03T13:26:17.000000Z"
    child_sum = sum(int(k["sighting_count"]) for k in kids)
    # Both sides had children; remapped totals may exceed the merged parent
    # aggregate. Reconcile only tops up when children under-count.
    assert child_sum >= int(row["sightings"])
    snap = migrated._conn.execute(  # noqa: SLF001
        "SELECT started_at, finished_at FROM snapshots WHERE snapshot_id='snap1'"
    ).fetchone()
    assert snap["started_at"] == "2026-12-03T12:00:00.000000Z"
    assert snap["finished_at"] == "2026-12-03T12:01:00.000000Z"
    migrated.close()

    # Bare children + padded aggregate-only must still reconcile child mass.
    db2 = tmp_path / "bare_iso_mass.db"
    repo2 = SqliteRepository(db2)
    _setup(repo2)
    for key in (
        "issue23_normalize_iso_frac_v10",
        "issue23_normalize_iso_frac_v10_safe",
        "issue23_normalize_iso_frac_v10_safe2",
        "issue23_normalize_iso_frac_v10_safe3",
        "issue23_normalize_iso_frac_v10_safe4",
        "issue23_normalize_iso_frac_v10_safe5",
    ):
        repo2._conn.execute("DELETE FROM meta WHERE key=?", (key,))  # noqa: SLF001
    tts2 = "1794478796.999999"
    repo2._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES
          (?, ?, 2, '1795444241.229239', NULL,
           '2026-12-03T13:26:17Z', 'redux.messages',
           '2026-12-03T13:26:17Z', '2026-12-03T13:26:17Z', 2),
          (?, ?, 2, '1795444241.229239', NULL,
           '2026-12-03T13:26:17.000000Z', 'redux.messages',
           '2026-12-03T13:26:17.000000Z', '2026-12-03T13:26:17.000000Z', 3)
        """,
        ("C09J9G50PSQ", tts2, "C09J9G50PSQ", tts2),
    )
    repo2._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observation_sightings(
          channel_id, thread_ts, source, run_observed_at, sighting_at, sighting_count
        ) VALUES (?, ?, 'redux.messages', '2026-12-03T13:26:17Z', '2026-12-03T13:26:17Z', 2)
        """,
        ("C09J9G50PSQ", tts2),
    )
    repo2._conn.commit()  # noqa: SLF001
    repo2.close()
    migrated2 = SqliteRepository(db2)
    parent = migrated2._conn.execute(  # noqa: SLF001
        """
        SELECT sightings FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
        """,
        ("C09J9G50PSQ", tts2),
    ).fetchone()
    child_sum2 = migrated2._conn.execute(  # noqa: SLF001
        """
        SELECT COALESCE(SUM(sighting_count), 0) AS total
        FROM thread_observation_sightings
        WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
        """,
        ("C09J9G50PSQ", tts2),
    ).fetchone()["total"]
    assert int(parent["sightings"]) == 5
    assert int(child_sum2) == 5
    migrated2.close()
