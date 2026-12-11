"""Issue #25 acceptance & regression tests: chimera/lag, change_log, restamp, ingested_at."""

from __future__ import annotations

from pathlib import Path

from slack_cache_mcp.domain.models import Channel, MessageObservation, Workspace
from slack_cache_mcp.ingest.hashing import content_sha256
from slack_cache_mcp.store.sqlite.repo import SCHEMA_VERSION, SqliteRepository
from slack_cache_mcp.sync.apply import apply_change_row
from slack_cache_mcp.sync.outbox import canonical_payload_identity, payload_sha256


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
    raw_extra: dict[str, object] | None = None,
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
    if raw_extra:
        raw.update(raw_extra)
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


_NEW_CHIMERA_SQL = """
SELECT o.channel_id, o.thread_ts, o.reply_count, o.latest_reply, o.source
FROM thread_observations o
JOIN threads t ON t.channel_id=o.channel_id AND t.thread_ts=o.thread_ts
WHERE t.coverage_state='complete'
  AND o.source NOT IN ('captured_floor','recovered_backup') AND o.source NOT LIKE 'derived.%'
  AND o.reply_count IS NOT NULL AND o.latest_reply IS NOT NULL
  AND o.reply_count > (SELECT COUNT(*) FROM messages m
                       WHERE m.channel_id=o.channel_id AND m.thread_ts=o.thread_ts
                         AND m.is_reply=1 AND COALESCE(m.is_edit_artifact,0)=0
                         AND m.deleted_state='none'
                         AND m.ts_num <= CAST(o.latest_reply AS REAL))
"""

_LAG_SQL = """
SELECT o.channel_id, o.thread_ts, o.reply_count, o.latest_reply, o.source
FROM thread_observations o
JOIN threads t ON t.channel_id=o.channel_id AND t.thread_ts=o.thread_ts
WHERE t.coverage_state='complete'
  AND o.source NOT IN ('captured_floor','recovered_backup') AND o.source NOT LIKE 'derived.%'
  AND o.reply_count IS NOT NULL AND o.latest_reply IS NOT NULL
  AND o.reply_count != (SELECT COUNT(*) FROM messages m
                        WHERE m.channel_id=o.channel_id AND m.thread_ts=o.thread_ts
                          AND m.is_reply=1 AND COALESCE(m.is_edit_artifact,0)=0
                          AND m.deleted_state='none'
                          AND m.ts_num <= CAST(o.latest_reply AS REAL))
"""


def test_schema_version_is_12(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "v12.db")
    assert SCHEMA_VERSION == "12"
    assert repo.get_meta("schema_version") == "12"
    assert repo.get_meta("issue25_observation_integrity_v11") == "1"
    assert repo.get_meta("issue29_generation_identity_v12") == "1"
    repo.close()


def test_p1_1_same_rc_wrong_latest_reply_rejected(tmp_path: Path) -> None:
    """rc=12 with latest_reply that only covers 11 replies must not be stored."""
    repo = SqliteRepository(tmp_path / "same_rc.db")
    _setup(repo)
    tts = "1792671527.891619"
    true_lr = "1795444241.229239"
    wrong_lr = "1795443569.208079"
    # Root + 12 replies; wrong_lr is the 11th reply ts.
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=12, latest_reply=true_lr),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-03T09:00:00Z",
        hlc="1000-0-dev1",
    )
    reply_ts_list = [f"179544350{i}.000001" for i in range(10)]
    reply_ts_list.append(wrong_lr)
    reply_ts_list.append(true_lr)
    for i, rts in enumerate(reply_ts_list):
        repo.ingest_observation(
            _msg("C09J9G50PSQ", rts, f"r{i}", thread_ts=tts),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s1",
            seen_at="2026-12-03T09:01:00Z",
            hlc=f"1000-{i + 1}-dev1",
        )
    # Attempt chimera write after replies exist.
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-03T10:00:00Z",
        reply_count=12,
        latest_reply=wrong_lr,
        reply_users=["U1"],
        source="redux.messages",
        hlc="2000-0-dev1",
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
    assert (12, wrong_lr) not in pairs
    assert (12, true_lr) in pairs
    assert repo._conn.execute(_NEW_CHIMERA_SQL).fetchall() == []  # noqa: SLF001
    repo.close()


def test_p1_1_lag_rows_deleted_by_migration(tmp_path: Path) -> None:
    """rc lags captured_le_lr (artefact) — v11 migration deletes them."""
    db = tmp_path / "lag.db"
    repo = SqliteRepository(db)
    _setup(repo)
    tts = "1792577991.986489"
    lr = "1795532997.450469"
    # Plant complete thread with 30 replies ≤ lr but lag observation rc=29.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 30, 30, ?, '1-0-dev1', 'complete')
        """,
        ("C09J9G50PSQ", tts, lr),
    )
    for i in range(30):
        rts = f"17955329{i:02d}.000001" if i < 29 else lr
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO messages(
              channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
              thread_ts, is_reply, subtype, text, search_text, current_sha256,
              version_count, edited_ts, deleted_state, reply_count, latest_reply,
              reply_users_json, has_files, has_links, content_kind, file_ids_json,
              is_edit_artifact, first_seen, last_seen, ingested_at
            ) VALUES (
              'C09J9G50PSQ', ?, ?, 'T09J9G50P00', 'U1', NULL, NULL, ?, 1, NULL,
              'r', 'r', 'sha', 1, NULL, 'none', NULL, NULL, NULL, 0, 0, NULL, NULL,
              0, '2026-12-04T22:16:42Z', '2026-12-04T22:16:42Z', '2026-12-04T22:16:42Z'
            )
            """,
            (rts, float(rts), tts),
        )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES
          (?, ?, 29, ?, NULL, '2026-12-04T22:16:42.000000Z', 'idb.leveldb.historical',
           '2026-12-04T22:16:42.000000Z', '2026-12-04T22:16:42.000000Z', 1),
          (?, ?, 30, ?, NULL, '2026-12-04T22:17:00.000000Z', 'idb.leveldb.historical',
           '2026-12-04T22:17:00.000000Z', '2026-12-04T22:17:00.000000Z', 1)
        """,
        ("C09J9G50PSQ", tts, lr, "C09J9G50PSQ", tts, lr),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    before = len(repo._conn.execute(_LAG_SQL).fetchall())  # noqa: SLF001
    assert before >= 1
    repo.close()

    migrated = SqliteRepository(db)
    assert migrated.get_meta("issue25_observation_integrity_v11") == "1"
    deleted = int(migrated.get_meta("issue25_chimeras_deleted") or "0")
    assert deleted >= 1
    assert migrated._conn.execute(_LAG_SQL).fetchall() == []  # noqa: SLF001
    pairs = {
        (r["reply_count"], r["latest_reply"])
        for r in migrated._conn.execute(  # noqa: SLF001
            """
            SELECT reply_count, latest_reply FROM thread_observations
            WHERE channel_id=? AND thread_ts=? AND source='idb.leveldb.historical'
            """,
            ("C09J9G50PSQ", tts),
        ).fetchall()
    }
    assert (29, lr) not in pairs
    assert (30, lr) in pairs
    migrated.close()


def test_p1_2_idle_reingest_no_change_log_churn(tmp_path: Path) -> None:
    """Solo idle reingest must not grow change_log even when seen_at advances (R8 #2)."""
    repo = SqliteRepository(tmp_path / "churn.db")
    _setup(repo)
    obs = _msg("C09J9G50PSQ", "1794928809.000001", "hello")
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="state-a",
        seen_at="2026-12-07T17:15:15Z",
        hlc="1000-0-dev1",
    )
    before = repo.change_log_count()
    repo.begin_snapshot("snap2", "src1", "test")
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap2",
        state_sha256="state-b",
        seen_at="2026-12-08T21:00:00Z",
        hlc="2000-0-dev1",
    )
    after = repo.change_log_count()
    assert after == before
    repo.close()


def test_p1_2_meta_and_source_flip_do_not_create_version(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "meta.db")
    _setup(repo)
    base = _msg(
        "C09J9G50PSQ",
        "1794928809.111111",
        "stable",
        raw_extra={"__meta__": {"lastUpdatedTs": 100}, "version": "1"},
    )
    repo.ingest_observation(
        base,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-07T17:15:15Z",
        hlc="1000-0-dev1",
    )
    flipped = _msg(
        "C09J9G50PSQ",
        "1794928809.111111",
        "stable",
        source="idb.leveldb.historical",
        raw_extra={"__meta__": {"lastUpdatedTs": 999}, "version": "2"},
    )
    # Same canonical content hash despite __meta__/version/source flip.
    assert flipped.content_sha256 == base.content_sha256
    inserted = repo.ingest_observation(
        flipped,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-12-08T17:15:15Z",
        hlc="2000-0-dev1",
    )
    assert inserted is False
    n_versions = repo._conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS c FROM message_versions WHERE ts=?",
        ("1794928809.111111",),
    ).fetchone()["c"]
    assert n_versions == 1
    # Canonical payload identity ignores volatiles.
    a = {
        "channel_id": "C",
        "ts": "1",
        "content_sha256": "x",
        "text": "hi",
        "source": "redux.messages",
        "first_seen": "a",
        "raw": {"text": "hi", "__meta__": {"t": 1}, "version": "1"},
    }
    b = {
        "channel_id": "C",
        "ts": "1",
        "content_sha256": "x",
        "text": "hi",
        "source": "idb.leveldb",
        "first_seen": "b",
        "raw": {"text": "hi", "__meta__": {"t": 2}, "version": "9"},
    }
    assert payload_sha256(a) == payload_sha256(b)
    assert "source" not in canonical_payload_identity(a)
    assert "__meta__" not in canonical_payload_identity(a)["raw"]
    repo.close()


def test_p1_2_peer_replay_skips_unchanged_and_registers_source(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "peer.db")
    _setup(repo)
    obs = _msg("C09J9G50PSQ", "1794928809.222222", "peer-body")
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-07T17:15:15Z",
        hlc="1000-0-dev1",
    )
    peer = "01M8H2C5M5H22G3RHCCM1BR98V"
    payload = {
        "channel_id": obs.channel_id,
        "ts": obs.ts,
        "workspace_key": obs.workspace_key,
        "content_sha256": obs.content_sha256,
        "edited_ts": None,
        "is_deletion": False,
        "is_partial": False,
        "source_rank": 80,
        "user_id": "U1",
        "thread_ts": None,
        "subtype": None,
        "text": obs.text,
        "search_text": obs.text,
        "raw": obs.raw,
        "source": "redux.messages",
        "reply_count": None,
        "latest_reply": None,
        "reply_users": [],
        "first_seen": "2026-12-07T17:15:15Z",
        "last_seen": "2026-12-08T21:00:00Z",
    }
    row = {
        "device_id": peer,
        "entity": "message_version",
        "entity_key": f"{obs.channel_id}|{obs.ts}|{obs.content_sha256}",
        "op": "upsert",
        "hlc": "3000-0-" + peer,
        "payload_json": payload,
        "payload_sha256": payload_sha256(payload),
    }
    # Extending last_seen must merge+reproject (issue #25 Copilot R5), not skip.
    ok1, _ = apply_change_row(repo, row)
    assert ok1 is True
    ls = repo._conn.execute(  # noqa: SLF001
        "SELECT last_seen FROM message_versions WHERE ts=? AND content_sha256=?",
        (obs.ts, obs.content_sha256),
    ).fetchone()["last_seen"]
    assert str(ls).startswith("2026-12-08")
    src = repo._conn.execute(  # noqa: SLF001
        "SELECT 1 FROM sources WHERE device_id=?", (peer,)
    ).fetchone()
    assert src is not None
    # Identical second replay adds 0 rows.
    before = repo.change_log_count()
    ok2, _ = apply_change_row(repo, row)
    assert ok2 is False
    assert repo.change_log_count() == before
    repo.close()


def test_p1_3_replay_known_pair_merges_run(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "restamp.db")
    _setup(repo)
    tts = "1794478796.142119"
    pair_lr = "1794574486.058199"
    first = "2026-11-30T21:11:00Z"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            tts,
            "root",
            reply_count=10,
            latest_reply=pair_lr,
            source="idb.leveldb.historical",
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="hist-sha",
        seen_at=first,
        hlc="1000-0-dev1",
    )
    runs_before = repo._conn.execute(  # noqa: SLF001
        """
        SELECT COUNT(*) AS c FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='idb.leveldb.historical'
          AND reply_count=10 AND latest_reply=?
        """,
        ("C09J9G50PSQ", tts, pair_lr),
    ).fetchone()["c"]
    assert runs_before == 1
    # Fabricated µs historical replay stamps must merge, not open new runs.
    for i, stamp in enumerate(
        (
            "2026-12-08T16:28:46.000001Z",
            "2026-12-08T16:53:32.000050Z",
            "2026-12-08T20:46:21.000116Z",
        )
    ):
        repo._upsert_thread_reply_observation(  # noqa: SLF001
            channel_id="C09J9G50PSQ",
            thread_ts=tts,
            seen_at=stamp,
            reply_count=10,
            latest_reply=pair_lr,
            reply_users=None,
            source="idb.leveldb.historical",
            hlc=f"2000-{i}-dev1",
        )
    runs_after = repo._conn.execute(  # noqa: SLF001
        """
        SELECT observed_at, last_seen, sightings FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='idb.leveldb.historical'
          AND reply_count=10 AND latest_reply=?
        """,
        ("C09J9G50PSQ", tts, pair_lr),
    ).fetchall()
    assert len(runs_after) == 1
    assert runs_after[0]["last_seen"] == "2026-11-30T21:11:00.000000Z"
    assert int(runs_after[0]["sightings"]) > 1
    repo.close()


def test_p1_4_ingested_at_keeps_earliest_across_versions(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "ingest.db")
    _setup(repo)
    ts = "1795443569.208079"
    early = "2026-11-27T12:00:00Z"
    late = "2026-12-08T17:01:00Z"
    # HLC wall times aligned with early/late so MIN backfill stays realistic.
    early_hlc = "1795773600000-0-dev1"  # ~2026-11-27T12:00:00Z
    late_hlc = "1796746860000-0-dev1"  # ~2026-12-08T17:01:00Z
    v1 = _msg("C09J9G50PSQ", ts, "first")
    repo.ingest_observation(
        v1,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=early,
        hlc=early_hlc,
        ingested_at=early,
    )
    v2 = _msg("C09J9G50PSQ", ts, "edited later")
    assert v2.content_sha256 != v1.content_sha256
    repo.ingest_observation(
        v2,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=late,
        hlc=late_hlc,
        ingested_at=late,
    )
    row = repo._conn.execute(  # noqa: SLF001
        "SELECT ingested_at FROM messages WHERE ts=?", (ts,)
    ).fetchone()
    assert row["ingested_at"] == early
    # Simulate bad MAX backfill then re-open for v11 MIN repair.
    repo._conn.execute(  # noqa: SLF001
        "UPDATE messages SET ingested_at=? WHERE ts=?",
        (late, ts),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    db = tmp_path / "ingest.db"
    repo.close()
    migrated = SqliteRepository(db)
    fixed = migrated._conn.execute(  # noqa: SLF001
        "SELECT ingested_at FROM messages WHERE ts=?", (ts,)
    ).fetchone()
    assert fixed["ingested_at"] <= early or fixed["ingested_at"].startswith("2026-11-27")
    # whats_new since after first_seen must not treat early-first messages as new
    # when ingested_at was repaired back to the early HLC/first_seen.
    result = migrated.whats_new(since="2026-12-07T20:44:00Z", workspace="T09J9G50P00", limit=50)
    assert ts not in {m["ts"] for m in result["messages"]}
    migrated.close()


def test_p2_orphan_snapshot_refs_repaired(tmp_path: Path) -> None:
    db = tmp_path / "orphan.db"
    repo = SqliteRepository(db)
    _setup(repo)
    repo.ingest_observation(
        _msg("C09J9G50PSQ", "1790000001.000001", "x"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s",
        seen_at="2026-12-03T12:00:00Z",
        hlc="1000-0-dev1",
    )
    # Plant an orphan snapshot id on the sighting.
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE message_sightings
        SET last_snapshot_id='01M9BT57EEWY9NGFKZMEAF731R'
        WHERE channel_id='C09J9G50PSQ' AND ts='1790000001.000001'
        """
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    migrated = SqliteRepository(db)
    assert (
        migrated._conn.execute(  # noqa: SLF001
            "SELECT 1 FROM snapshots WHERE snapshot_id='01M9BT57EEWY9NGFKZMEAF731R'"
        ).fetchone()
        is not None
    )
    migrated.close()


def test_p2_hlc_monotonic_per_device(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "hlc.db")
    _setup(repo)
    repo.append_entity_change(
        hlc="2000-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key="C|1|a",
        payload={"channel_id": "C", "ts": "1", "content_sha256": "a", "text": "a"},
    )
    repo.append_entity_change(
        hlc="1000-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key="C|2|b",
        payload={"channel_id": "C", "ts": "2", "content_sha256": "b", "text": "b"},
    )
    # Peer device with an older wall clock must not be forced past local seq HLC
    # globally — only within its own device stream.
    repo.append_entity_change(
        hlc="500-0-peer",
        device_id="peer",
        entity="message_version",
        entity_key="C|3|c",
        payload={"channel_id": "C", "ts": "3", "content_sha256": "c", "text": "c"},
    )
    bad = repo._conn.execute(  # noqa: SLF001
        """
        SELECT COUNT(*) AS c FROM change_log a
        JOIN change_log b
          ON b.device_id=a.device_id AND b.seq > a.seq
        WHERE NOT EXISTS (
          SELECT 1 FROM change_log m
          WHERE m.device_id=a.device_id AND m.seq > a.seq AND m.seq < b.seq
        ) AND b.hlc <= a.hlc
        """
    ).fetchone()["c"]
    assert bad == 0
    peer_hlc = repo._conn.execute(  # noqa: SLF001
        "SELECT hlc FROM change_log WHERE device_id='peer'"
    ).fetchone()["hlc"]
    assert peer_hlc.startswith("500-")
    repo.close()


def test_copilot_r1_open_since_missing_max_uses_zero_baseline(tmp_path: Path) -> None:
    """Open ``since`` must not treat the all-time max observation as a baseline."""
    repo = SqliteRepository(tmp_path / "bounds.db")
    _setup(repo)
    tts = "1794478796.142119"
    # Root + 1 captured reply; reported 15 via observation pair before until.
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=15, latest_reply="1796048079.000001"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-11-28T12:00:00Z",
        hlc="1000-0-dev1",
    )
    repo.ingest_observation(
        _msg("C09J9G50PSQ", "1796048079.000001", "r1", thread_ts=tts),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-11-28T12:01:00Z",
        hlc="1000-1-dev1",
    )
    # until=Dec 1; since omitted → baseline 0, so obs growth stays positive.
    stats = repo.stats("legora", until="2026-12-01T00:00:00Z")
    assert int(stats["missing_replies"]["max"]) >= 1
    repo.close()


def test_copilot_r1_peer_apply_merges_null_local_reply_meta(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "peer-meta.db")
    _setup(repo)
    ts = "1795443569.208079"
    sha = content_sha256({"text": "body", "user": "U1", "ts": ts})
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO message_versions(
          channel_id, ts, content_sha256, edited_ts, is_deletion, is_partial,
          source_rank, user_id, thread_ts, subtype, text, search_text, raw_json,
          reply_count, latest_reply, first_seen, last_seen, ingested_at
        ) VALUES (
          'C09J9G50PSQ', ?, ?, NULL, 0, 0, 1, 'U1', NULL, NULL, 'body', 'body',
          '{}', NULL, NULL, '2026-12-01T00:00:00.000000Z', '2026-12-01T00:00:00.000000Z',
          '2026-12-01T00:00:00.000000Z'
        )
        """,
        (ts, sha),
    )
    repo._conn.commit()  # noqa: SLF001
    applied, _ = apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "3000-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha,
                "text": "body",
                "raw": {"text": "body", "user": "U1", "ts": ts},
                "reply_count": 5,
                "latest_reply": "1795444000.000001",
            },
        },
        record_outbox=True,
    )
    assert applied is True
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply FROM message_versions
        WHERE channel_id='C09J9G50PSQ' AND ts=? AND content_sha256=?
        """,
        (ts, sha),
    ).fetchone()
    assert int(row["reply_count"]) == 5
    assert row["latest_reply"] == "1795444000.000001"
    repo.close()


def test_copilot_r1_change_log_rehash_on_v11(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "rehash.db")
    _setup(repo)
    payload = {
        "channel_id": "C09J9G50PSQ",
        "ts": "1790000001.000001",
        "content_sha256": "abc",
        "text": "x",
        "first_seen": "a",
        "last_seen": "b",
        "raw": {"text": "x", "__meta__": {"lastUpdatedTs": 1}, "version": 9},
    }
    legacy_blob = __import__("json").dumps(payload, sort_keys=True, separators=(",", ":"))
    legacy_sha = __import__("hashlib").sha256(legacy_blob.encode()).hexdigest()
    canonical = payload_sha256(payload)
    assert legacy_sha != canonical
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO change_log(
          hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
        ) VALUES ('1-0-dev1', 'dev1', 'message_version', 'C09J9G50PSQ|1790000001.000001|abc',
                  'upsert', ?, ?)
        """,
        (__import__("json").dumps(payload), legacy_sha),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    db = tmp_path / "rehash.db"
    repo.close()
    migrated = SqliteRepository(db)
    row = migrated._conn.execute(  # noqa: SLF001
        """
        SELECT payload_sha256 FROM change_log
        WHERE entity_key='C09J9G50PSQ|1790000001.000001|abc'
        """
    ).fetchone()
    assert row["payload_sha256"] == canonical
    assert migrated.get_meta("issue25_change_log_rehashed") is not None
    migrated.close()


def test_copilot_r1_auto_sighting_not_latest_cycle(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "auto-snap.db")
    _setup(repo)
    repo._conn.execute("DELETE FROM snapshots")  # noqa: SLF001
    # Real capture cycle must outrank any later auto_sighting placeholder.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO snapshots(
          snapshot_id, source_id, started_at, finished_at, trigger, stats_json, status
        ) VALUES (
          'real-cycle', 'src1', '2026-12-08T10:00:00.000000Z', '2026-12-08T10:01:00.000000Z',
          'scheduled', '{"cycle_id":"c1"}', 'ok'
        )
        """
    )
    repo._conn.commit()  # noqa: SLF001
    repo._ensure_snapshot_for_sighting("orphan-peer-snap", "peer1")  # noqa: SLF001
    # Even if a placeholder is stamped "now", it must not win latest-cycle selection.
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE snapshots
        SET started_at='2099-01-01T00:00:00.000000Z',
            finished_at='2099-01-01T00:00:00.000000Z'
        WHERE snapshot_id='orphan-peer-snap'
        """
    )
    repo._conn.commit()  # noqa: SLF001
    latest = repo._latest_cycle_snapshot_ids()  # noqa: SLF001
    assert latest == {"real-cycle"}
    started = repo._conn.execute(  # noqa: SLF001
        "SELECT trigger FROM snapshots WHERE snapshot_id='orphan-peer-snap'"
    ).fetchone()
    assert started["trigger"] == "auto_sighting"
    repo.close()


def test_copilot_r2_v6_equal_tip_keeps_higher_rc_on_partial(tmp_path: Path) -> None:
    """Equal-tip lag leftover must not delete the genuine higher-rc row."""
    db = tmp_path / "partial-lag.db"
    repo = SqliteRepository(db)
    _setup(repo)
    tts = "1792577991.986489"
    lr = "1795532997.450469"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 30, 20, ?, '1-0-dev1', 'partial')
        """,
        ("C09J9G50PSQ", tts, lr),
    )
    for i in range(20):
        rts = f"17955329{i:02d}.000001" if i < 19 else lr
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO messages(
              channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
              thread_ts, is_reply, subtype, text, search_text, current_sha256,
              version_count, edited_ts, deleted_state, reply_count, latest_reply,
              reply_users_json, has_files, has_links, content_kind, file_ids_json,
              is_edit_artifact, first_seen, last_seen, ingested_at
            ) VALUES (
              'C09J9G50PSQ', ?, ?, 'T09J9G50P00', 'U1', NULL, NULL, ?, 1, NULL,
              'r', 'r', 'sha', 1, NULL, 'none', NULL, NULL, NULL, 0, 0, NULL, NULL,
              0, '2026-12-04T22:16:42Z', '2026-12-04T22:16:42Z', '2026-12-04T22:16:42Z'
            )
            """,
            (rts, float(rts), tts),
        )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES
          (?, ?, 29, ?, NULL, '2026-12-04T22:16:42.000000Z', 'redux.messages',
           '2026-12-04T22:16:42.000000Z', '2026-12-04T22:16:42.000000Z', 1),
          (?, ?, 30, ?, NULL, '2026-12-04T22:17:00.000000Z', 'redux.messages',
           '2026-12-04T22:17:00.000000Z', '2026-12-04T22:17:00.000000Z', 1)
        """,
        ("C09J9G50PSQ", tts, lr, "C09J9G50PSQ", tts, lr),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    migrated = SqliteRepository(db)
    pairs = {
        (r["reply_count"], r["latest_reply"])
        for r in migrated._conn.execute(  # noqa: SLF001
            """
            SELECT reply_count, latest_reply FROM thread_observations
            WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
            """,
            ("C09J9G50PSQ", tts),
        ).fetchall()
    }
    assert (30, lr) in pairs
    migrated.close()


def test_copilot_r16_ingested_at_ignores_kind_peer_hlc(tmp_path: Path) -> None:
    """Labeled kind='peer' change_log HLCs must not win the v11 MIN walk (R16)."""
    db = tmp_path / "peer-kind-hlc.db"
    repo = SqliteRepository(db)
    _setup(repo)
    ts = "1795443569.208079"
    local_iso = "2026-12-08T17:01:00.000000Z"
    local_hlc = "1796746860000-0-dev1"
    peer = "01PEERDEVICE00000000000002"
    repo._conn.execute(  # noqa: SLF001
        "INSERT INTO devices(device_id, label, created_at) VALUES (?, 'peer', ?)",
        (peer, local_iso),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO sources(source_id, device_id, kind, path_hint, slack_version,
                            first_seen, last_seen)
        VALUES ('peer-kind-src', ?, 'peer', 'peer-sync', NULL, ?, ?)
        """,
        (peer, local_iso, local_iso),
    )
    obs = _msg("C09J9G50PSQ", ts, "body")
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=local_iso,
        hlc=local_hlc,
        ingested_at=local_iso,
    )
    early_peer_hlc = "1795773600000-0-" + peer  # ~2026-11-27
    late_peer_hlc = "1797000000000-0-" + peer  # after local
    import json

    payload = json.dumps(
        {
            "channel_id": "C09J9G50PSQ",
            "ts": ts,
            "content_sha256": obs.content_sha256,
            "text": "body",
        }
    )
    for hlc in (early_peer_hlc, late_peer_hlc):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO change_log(
              hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
            ) VALUES (?, ?, 'message_version', ?, 'upsert', ?, ?)
            """,
            (
                hlc,
                peer,
                f"C09J9G50PSQ|{ts}|{obs.content_sha256}",
                payload,
                f"peer-{hlc}",
            ),
        )
    repo._conn.execute(  # noqa: SLF001
        "UPDATE messages SET ingested_at=? WHERE ts=?",
        (local_iso, ts),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    migrated = SqliteRepository(db)
    fixed = migrated._conn.execute(  # noqa: SLF001
        "SELECT ingested_at FROM messages WHERE ts=?", (ts,)
    ).fetchone()
    assert str(fixed["ingested_at"]).startswith("2026-12-08")
    assert not str(fixed["ingested_at"]).startswith("2026-11-27")
    migrated.close()


def test_copilot_r2_ingested_at_ignores_unlabeled_peer_hlc(tmp_path: Path) -> None:
    """Peer devices without kind='peer' must not backdate local ingested_at."""
    db = tmp_path / "peer-hlc.db"
    repo = SqliteRepository(db)
    _setup(repo)
    ts = "1795443569.208079"
    local_iso = "2026-12-08T17:01:00Z"
    local_hlc = "1796746860000-0-dev1"
    peer = "01PEERDEVICE00000000000001"
    # Peer has a custom label and no kind='peer' source — old negative filters miss it.
    repo._conn.execute(  # noqa: SLF001
        "INSERT INTO devices(device_id, label, created_at) VALUES (?, 'URN4', ?)",
        (peer, local_iso),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO sources(source_id, device_id, kind, path_hint, slack_version,
                            first_seen, last_seen)
        VALUES ('peer-src', ?, 'sync', 'bundle', NULL, ?, ?)
        """,
        (peer, local_iso, local_iso),
    )
    obs = _msg("C09J9G50PSQ", ts, "body")
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=local_iso,
        hlc=local_hlc,
        ingested_at=local_iso,
    )
    early_peer_hlc = "1795773600000-0-" + peer  # ~2026-11-27
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO change_log(
          hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
        ) VALUES (?, ?, 'message_version', ?, 'upsert', ?, 'peer-sha')
        """,
        (
            early_peer_hlc,
            peer,
            f"C09J9G50PSQ|{ts}|{obs.content_sha256}",
            __import__("json").dumps(
                {
                    "channel_id": "C09J9G50PSQ",
                    "ts": ts,
                    "content_sha256": obs.content_sha256,
                    "text": "body",
                }
            ),
        ),
    )
    repo._conn.execute(  # noqa: SLF001
        "UPDATE messages SET ingested_at=? WHERE ts=?",
        (local_iso, ts),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    migrated = SqliteRepository(db)
    fixed = migrated._conn.execute(  # noqa: SLF001
        "SELECT ingested_at FROM messages WHERE ts=?", (ts,)
    ).fetchone()
    assert not str(fixed["ingested_at"]).startswith("2026-11-27")
    migrated.close()


def test_copilot_r2_deletion_aware_lag_reject(tmp_path: Path) -> None:
    """Deleted archived replies must not inflate captured_le_lr lag rejection."""
    repo = SqliteRepository(tmp_path / "del-lag.db")
    _setup(repo)
    tts = "1792671527.891619"
    lr = "1795444241.229239"
    # Two live replies ≤ lr + one deleted → live count 2; Slack rc=2 is valid.
    for rts, deleted in (
        ("1795443500.000001", "none"),
        ("1795443600.000001", "deleted"),
        (lr, "none"),
    ):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO messages(
              channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
              thread_ts, is_reply, subtype, text, search_text, current_sha256,
              version_count, edited_ts, deleted_state, reply_count, latest_reply,
              reply_users_json, has_files, has_links, content_kind, file_ids_json,
              is_edit_artifact, first_seen, last_seen, ingested_at
            ) VALUES (
              'C09J9G50PSQ', ?, ?, 'T09J9G50P00', 'U1', NULL, NULL, ?, 1, NULL,
              'r', 'r', 'sha', 1, NULL, ?, NULL, NULL, NULL, 0, 0, NULL, NULL,
              0, '2026-12-03T09:00:00Z', '2026-12-03T09:00:00Z', '2026-12-03T09:00:00Z'
            )
            """,
            (rts, float(rts), tts, deleted),
        )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 2, 3, ?, '1-0-dev1', 'partial')
        """,
        ("C09J9G50PSQ", tts, lr),
    )
    repo._conn.commit()  # noqa: SLF001
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-03T10:00:00Z",
        reply_count=2,
        latest_reply=lr,
        reply_users=["U1"],
        source="redux.messages",
        hlc="2000-0-dev1",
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
    assert (2, lr) in pairs
    repo.close()


def test_copilot_r2_missing_max_skips_tip_before_window(tmp_path: Path) -> None:
    """Until-edge tip before since must not zero out conservative missing_max."""
    repo = SqliteRepository(tmp_path / "bounds2.db")
    _setup(repo)
    tts = "1794478796.142119"
    # Reported 6 via tip after window; older tip (2,90) is before since.
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=2, latest_reply="90.000001"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-11-01T12:00:00Z",
        hlc="1000-0-dev1",
    )
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-11-20T12:00:00Z",
        reply_count=6,
        latest_reply="250.000001",
        reply_users=None,
        source="redux.messages",
        hlc="1001-0-dev1",
    )
    for rts in ("80.000001", "90.000001", "110.000001"):
        repo.ingest_observation(
            _msg("C09J9G50PSQ", rts, "r", thread_ts=tts),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256="s1",
            seen_at="2026-11-15T12:00:00Z",
            hlc="1002-0-dev1",
        )
    # Force reported=6 with only 3 captured → miss >= 3; tip-before-window must
    # not clamp max to 0.
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE threads SET reply_count_reported=6, replies_captured=3,
               coverage_state='partial', last_reply_ts='250.000001'
        WHERE channel_id=? AND thread_ts=?
        """,
        ("C09J9G50PSQ", tts),
    )
    repo._conn.commit()  # noqa: SLF001
    stats = repo.stats(
        "legora",
        since="2026-01-01T00:00:00Z",
        until="2026-12-01T00:00:00Z",
    )
    # Window uses Slack ts epochs as floats for latest_reply edges in helpers;
    # ensure we did not collapse max to 0 via the pre-window tip.
    assert int(stats["missing_replies"]["max"]) >= 1
    repo.close()


def test_copilot_r2_source_rank_in_identity_and_aba_outbox(tmp_path: Path) -> None:
    """Rank upgrades change identity; A→B→A reply-meta emits a unique final row."""
    low = {
        "channel_id": "C",
        "ts": "1",
        "content_sha256": "x",
        "text": "hi",
        "source_rank": 20,
        "reply_count": 3,
        "latest_reply": "10.0",
    }
    high = {**low, "source_rank": 80}
    assert payload_sha256(low) != payload_sha256(high)
    assert "source_rank" in canonical_payload_identity(low)

    repo = SqliteRepository(tmp_path / "aba.db")
    _setup(repo)
    key = "C09J9G50PSQ|1794928809.000001|sha-aba"
    payload_a = {
        "channel_id": "C09J9G50PSQ",
        "ts": "1794928809.000001",
        "content_sha256": "sha-aba",
        "text": "hi",
        "source_rank": 80,
        "reply_count": 3,
        "latest_reply": "10.0",
    }
    payload_b = {**payload_a, "reply_count": 4, "latest_reply": "20.0"}
    assert repo.append_entity_change(
        hlc="1000-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=payload_a,
    )
    assert repo.append_entity_change(
        hlc="2000-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=payload_b,
    )
    assert repo.append_entity_change(
        hlc="3000-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=payload_a,
    )
    rows = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_sha256 FROM change_log
        WHERE entity_key=? ORDER BY seq
        """,
        (key,),
    ).fetchall()
    assert len(rows) == 3
    assert rows[0]["payload_sha256"] != rows[2]["payload_sha256"]
    # Same-second A→B→A→B is a genuine transition (R22 #1); tip-matching idle
    # restamps stay suppressed.
    assert repo.append_entity_change(
        hlc="4000-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=payload_b,
    )
    assert (
        repo.append_entity_change(
            hlc="4001-0-dev1",
            device_id="dev1",
            entity="message_version",
            entity_key=key,
            payload=payload_b,
        )
        is False
    )
    assert (
        repo._conn.execute(  # noqa: SLF001
            "SELECT COUNT(*) AS c FROM change_log WHERE entity_key=?", (key,)
        ).fetchone()["c"]
        == 4
    )
    repo.close()


def test_copilot_r2_peer_apply_merges_partial_and_rank(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "peer-rank.db")
    _setup(repo)
    ts = "1795443569.208079"
    sha = content_sha256({"text": "body", "user": "U1", "ts": ts})
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO message_versions(
          channel_id, ts, content_sha256, edited_ts, is_deletion, is_partial,
          source_rank, user_id, thread_ts, subtype, text, search_text, raw_json,
          reply_count, latest_reply, first_seen, last_seen, ingested_at
        ) VALUES (
          'C09J9G50PSQ', ?, ?, NULL, 0, 1, 20, 'U1', NULL, NULL, 'body', 'body',
          '{}', 2, '1795444000.000001', '2026-12-01T00:00:00.000000Z',
          '2026-12-01T00:00:00.000000Z', '2026-12-01T00:00:00.000000Z'
        )
        """,
        (ts, sha),
    )
    repo._conn.commit()  # noqa: SLF001
    applied, _ = apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "3000-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha,
                "text": "body",
                "raw": {"text": "body", "user": "U1", "ts": ts},
                "is_partial": False,
                "source_rank": 80,
                "reply_count": 2,
                "latest_reply": "1795444000.000001",
                "reply_users": ["U2"],
            },
        },
        record_outbox=True,
    )
    assert applied is True
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT is_partial, source_rank FROM message_versions
        WHERE channel_id='C09J9G50PSQ' AND ts=? AND content_sha256=?
        """,
        (ts, sha),
    ).fetchone()
    assert int(row["is_partial"]) == 0
    assert int(row["source_rank"]) >= 80
    repo.close()


def test_copilot_r3_win_store_kind_counts_as_local_capture(tmp_path: Path) -> None:
    """win-store (and friends) must contribute to ingested_at MIN repair."""
    db = tmp_path / "winstore.db"
    repo = SqliteRepository(db)
    _setup(repo)
    # Retarget local source kind to the real Windows Store profile kind.
    repo._conn.execute(  # noqa: SLF001
        "UPDATE sources SET kind='win-store' WHERE source_id='src1'"
    )
    ts = "1795443569.208079"
    local_iso = "2026-12-08T17:01:00Z"
    local_hlc = "1796746860000-0-dev1"
    obs = _msg("C09J9G50PSQ", ts, "body")
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=local_iso,
        hlc=local_hlc,
        ingested_at="2099-01-01T00:00:00Z",
    )
    repo._conn.execute(  # noqa: SLF001
        "UPDATE messages SET ingested_at=? WHERE ts=?",
        ("2099-01-01T00:00:00Z", ts),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    migrated = SqliteRepository(db)
    fixed = migrated._conn.execute(  # noqa: SLF001
        "SELECT ingested_at FROM messages WHERE ts=?", (ts,)
    ).fetchone()
    assert str(fixed["ingested_at"]) < "2099-01-01"
    migrated.close()


def test_copilot_r3_migration_keeps_predeletion_observation(tmp_path: Path) -> None:
    """Complete-thread migration must not delete a valid pre-deletion (rc, tip)."""
    db = tmp_path / "predel.db"
    repo = SqliteRepository(db)
    _setup(repo)
    tts = "1792671527.891619"
    lr = "1795444241.229239"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 3, 3, ?, '1-0-dev1', 'complete')
        """,
        ("C09J9G50PSQ", tts, lr),
    )
    for rts, deleted in (
        ("1795443500.000001", "none"),
        ("1795443600.000001", "deleted"),
        (lr, "none"),
    ):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO messages(
              channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
              thread_ts, is_reply, subtype, text, search_text, current_sha256,
              version_count, edited_ts, deleted_state, reply_count, latest_reply,
              reply_users_json, has_files, has_links, content_kind, file_ids_json,
              is_edit_artifact, first_seen, last_seen, ingested_at
            ) VALUES (
              'C09J9G50PSQ', ?, ?, 'T09J9G50P00', 'U1', NULL, NULL, ?, 1, NULL,
              'r', 'r', 'sha', 1, NULL, ?, NULL, NULL, NULL, 0, 0, NULL, NULL,
              0, '2026-12-03T09:00:00Z', '2026-12-03T09:00:00Z', '2026-12-03T09:00:00Z'
            )
            """,
            (rts, float(rts), tts, deleted),
        )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES (?, ?, 3, ?, NULL, '2026-12-03T10:00:00.000000Z', 'redux.messages',
                  '2026-12-03T10:00:00.000000Z', '2026-12-03T10:00:00.000000Z', 1)
        """,
        ("C09J9G50PSQ", tts, lr),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    migrated = SqliteRepository(db)
    pairs = {
        (r["reply_count"], r["latest_reply"])
        for r in migrated._conn.execute(  # noqa: SLF001
            """
            SELECT reply_count, latest_reply FROM thread_observations
            WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
            """,
            ("C09J9G50PSQ", tts),
        ).fetchall()
    }
    assert (3, lr) in pairs
    migrated.close()


def test_copilot_r3_rehash_preserves_aba_return(tmp_path: Path) -> None:
    db = tmp_path / "rehash-aba.db"
    repo = SqliteRepository(db)
    _setup(repo)
    key = "C09J9G50PSQ|1|sha"
    payload_a = {
        "channel_id": "C09J9G50PSQ",
        "ts": "1",
        "content_sha256": "sha",
        "text": "hi",
        "source_rank": 80,
        "reply_count": 3,
        "latest_reply": "10.0",
        "first_seen": "a",
        "last_seen": "a",
    }
    payload_b = {**payload_a, "reply_count": 4, "latest_reply": "20.0", "last_seen": "b"}
    # Plant legacy full-payload hashes for A, B, A (same canonical for both A's).
    import hashlib
    import json as _json

    def _legacy(p: dict) -> str:
        blob = _json.dumps(p, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(blob.encode()).hexdigest()

    for hlc, payload in (
        ("1000-0-dev1", payload_a),
        ("2000-0-dev1", payload_b),
        ("3000-0-dev1", {**payload_a, "last_seen": "c"}),
    ):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO change_log(
              hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
            ) VALUES (?, 'dev1', 'message_version', ?, 'upsert', ?, ?)
            """,
            (hlc, key, _json.dumps(payload), _legacy(payload)),
        )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    migrated = SqliteRepository(db)
    rows = migrated._conn.execute(  # noqa: SLF001
        "SELECT payload_sha256 FROM change_log WHERE entity_key=? ORDER BY seq",
        (key,),
    ).fetchall()
    assert len(rows) == 3
    assert rows[0]["payload_sha256"] != rows[2]["payload_sha256"]
    migrated.close()


def test_copilot_r3_emit_reply_pair_as_unit(tmp_path: Path) -> None:
    """Incoming (6, None) must not export as (6, stored_tip)."""
    repo = SqliteRepository(tmp_path / "pair-unit.db")
    _setup(repo)
    ts = "1794928809.000001"
    first = _msg(
        "C09J9G50PSQ",
        ts,
        "root",
        reply_count=5,
        latest_reply="100.000001",
    )
    repo.ingest_observation(
        first,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T00:00:00Z",
        hlc="1000-0-dev1",
    )
    before = {
        r["payload_sha256"]
        for r in repo._conn.execute(  # noqa: SLF001
            "SELECT payload_sha256 FROM change_log WHERE entity='message_version'"
        ).fetchall()
    }
    second = _msg("C09J9G50PSQ", ts, "root", reply_count=6, latest_reply=None)
    assert second.content_sha256 == first.content_sha256
    repo.ingest_observation(
        second,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-12-02T00:00:00Z",
        hlc="2000-0-dev1",
    )
    rows = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity='message_version' AND payload_sha256 NOT IN ({})
        """.format(",".join("?" for _ in before) or "NULL"),
        tuple(before) if before else (),
    ).fetchall()
    assert rows, "expected a new version outbox row for reply_count upgrade"
    import json as _json

    payload = _json.loads(rows[-1]["payload_json"])
    assert payload.get("reply_count") == 6
    assert payload.get("latest_reply") in (None, "")
    repo.close()


def test_copilot_r3_peer_apply_preserves_transition_sha(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "peer-aba.db")
    _setup(repo)
    ts = "1795443569.208079"
    sha = content_sha256({"text": "body", "user": "U1", "ts": ts})
    peer = "peerABA000000000000000001"
    payload_a = {
        "channel_id": "C09J9G50PSQ",
        "ts": ts,
        "content_sha256": sha,
        "text": "body",
        "raw": {"text": "body", "user": "U1", "ts": ts},
        "reply_count": 3,
        "latest_reply": "10.0",
        "source_rank": 80,
        "is_partial": False,
        "first_seen": "2026-12-01T00:00:00Z",
        "last_seen": "2026-12-01T00:00:00Z",
    }
    payload_b = {
        **payload_a,
        "reply_count": 4,
        "latest_reply": "20.0",
        "last_seen": "2026-12-02T00:00:00Z",
    }
    sha_a = payload_sha256(payload_a)
    sha_b = payload_sha256(payload_b)
    sha_a2 = __import__("hashlib").sha256(f"{sha_a}|3000-0-{peer}".encode()).hexdigest()
    for hlc, payload, psha in (
        (f"1000-0-{peer}", payload_a, sha_a),
        (f"2000-0-{peer}", payload_b, sha_b),
        (f"3000-0-{peer}", payload_a, sha_a2),
    ):
        ok, _ = apply_change_row(
            repo,
            {
                "device_id": peer,
                "entity": "message_version",
                "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
                "op": "upsert",
                "hlc": hlc,
                "payload": payload,
                "payload_sha256": psha,
            },
            record_outbox=True,
        )
        assert ok is True
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply FROM message_versions
        WHERE channel_id='C09J9G50PSQ' AND ts=? AND content_sha256=?
        """,
        (ts, sha),
    ).fetchone()
    assert int(row["reply_count"]) == 3
    assert row["latest_reply"] == "10.0"
    repo.close()


def test_copilot_r3_peer_apply_merges_deletion(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "peer-del.db")
    _setup(repo)
    ts = "1795443569.208079"
    sha = content_sha256({"text": "body", "user": "U1", "ts": ts})
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO message_versions(
          channel_id, ts, content_sha256, edited_ts, is_deletion, is_partial,
          source_rank, user_id, thread_ts, subtype, text, search_text, raw_json,
          reply_count, latest_reply, first_seen, last_seen, ingested_at
        ) VALUES (
          'C09J9G50PSQ', ?, ?, NULL, 0, 0, 80, 'U1', NULL, NULL, 'body', 'body',
          '{}', NULL, NULL, '2026-12-01T00:00:00.000000Z',
          '2026-12-01T00:00:00.000000Z', '2026-12-01T00:00:00.000000Z'
        )
        """,
        (ts, sha),
    )
    repo._conn.commit()  # noqa: SLF001
    applied, _ = apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "3000-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha,
                "text": "body",
                "raw": {"text": "body", "user": "U1", "ts": ts, "hidden": True},
                "is_deletion": True,
                "source_rank": 80,
            },
        },
        record_outbox=True,
    )
    assert applied is True
    row = repo._conn.execute(  # noqa: SLF001
        "SELECT is_deletion FROM message_versions WHERE ts=? AND content_sha256=?",
        (ts, sha),
    ).fetchone()
    assert int(row["is_deletion"]) == 1
    repo.close()


def test_copilot_r4_v10_equal_tip_survives_until_v11(tmp_path: Path) -> None:
    """v10 cleanup must use strict tip > so equal-tip higher-rc reaches v11."""
    db = tmp_path / "v10-equal.db"
    repo = SqliteRepository(db)
    _setup(repo)
    tts = "1792577991.986489"
    lr = "1795532997.450469"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 30, 20, ?, '1-0-dev1', 'partial')
        """,
        ("C09J9G50PSQ", tts, lr),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES
          (?, ?, 29, ?, NULL, '2026-12-04T22:16:42.000000Z', 'redux.messages',
           '2026-12-04T22:16:42.000000Z', '2026-12-04T22:16:42.000000Z', 1),
          (?, ?, 30, ?, NULL, '2026-12-04T22:17:00.000000Z', 'redux.messages',
           '2026-12-04T22:17:00.000000Z', '2026-12-04T22:17:00.000000Z', 1)
        """,
        ("C09J9G50PSQ", tts, lr, "C09J9G50PSQ", tts, lr),
    )
    # Simulate pre-v10 archive: clear both completion markers.
    repo._conn.execute("DELETE FROM meta WHERE key LIKE 'issue23%'")  # noqa: SLF001
    repo._conn.execute("DELETE FROM meta WHERE key LIKE 'issue25%'")  # noqa: SLF001
    repo._conn.commit()  # noqa: SLF001
    # Run v10 cleanup alone (as upgrade path before v11).
    deleted = repo._delete_chimera_thread_observations_v10()  # noqa: SLF001
    assert deleted == 0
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
    assert (30, lr) in pairs
    assert (29, lr) in pairs
    repo.close()


def test_copilot_r4_keeps_lower_rc_newer_tip_history(tmp_path: Path) -> None:
    """(5,100) then (4,200) must both survive — deletions can lower reported counts."""
    db = tmp_path / "lower-newer.db"
    repo = SqliteRepository(db)
    _setup(repo)
    tts = "100.000001"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 4, 2, '200.000001', '1-0-dev1', 'partial')
        """,
        ("C09J9G50PSQ", tts),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES
          (?, ?, 5, '100.000001', NULL, '2026-12-01T00:00:00.000000Z', 'redux.messages',
           '2026-12-01T00:00:00.000000Z', '2026-12-01T00:00:00.000000Z', 1),
          (?, ?, 4, '200.000001', NULL, '2026-12-02T00:00:00.000000Z', 'redux.messages',
           '2026-12-02T00:00:00.000000Z', '2026-12-02T00:00:00.000000Z', 1)
        """,
        ("C09J9G50PSQ", tts, "C09J9G50PSQ", tts),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    migrated = SqliteRepository(db)
    pairs = {
        (int(r["reply_count"]), r["latest_reply"])
        for r in migrated._conn.execute(  # noqa: SLF001
            """
            SELECT reply_count, latest_reply FROM thread_observations
            WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
            """,
            ("C09J9G50PSQ", tts),
        ).fetchall()
    }
    assert (5, "100.000001") in pairs
    assert (4, "200.000001") in pairs
    migrated.close()


def test_copilot_r4_rehash_alias_keeps_peer_replay_idempotent(tmp_path: Path) -> None:
    """Pre-v11 payload hashes remain seen after canonical rehash."""
    db = tmp_path / "rehash-alias.db"
    repo = SqliteRepository(db)
    _setup(repo)
    ts = "1795443569.208079"
    sha = content_sha256({"text": "body", "user": "U1", "ts": ts})
    payload = {
        "channel_id": "C09J9G50PSQ",
        "ts": ts,
        "content_sha256": sha,
        "text": "body",
        "raw": {"text": "body", "user": "U1", "ts": ts},
        "source_rank": 80,
        "first_seen": "2026-12-01T00:00:00.000000Z",
        "last_seen": "2026-12-01T00:00:00.000000Z",
        "source": "redux.messages",
    }
    legacy_sha = "deadbeef" * 8
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO change_log(
          hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
        ) VALUES (?, 'dev1', 'message_version', ?, 'upsert', ?, ?)
        """,
        (
            "1000-0-dev1",
            f"C09J9G50PSQ|{ts}|{sha}",
            __import__("json").dumps(payload),
            legacy_sha,
        ),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    migrated = SqliteRepository(db)
    assert migrated.has_change_log(
        device_id="dev1",
        entity="message_version",
        entity_key=f"C09J9G50PSQ|{ts}|{sha}",
        payload_sha256=legacy_sha,
    )
    # Peer replay with the original transport hash must not re-apply.
    applied, _ = apply_change_row(
        migrated,
        {
            "device_id": "dev1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "1000-0-dev1",
            "payload_sha256": legacy_sha,
            "payload": payload,
        },
        record_outbox=True,
    )
    assert applied is False
    migrated.close()


def test_copilot_r4_aba_b_second_return_salts_for_live(tmp_path: Path) -> None:
    """Live A→B→A→B with a newer last_seen must still emit the final B."""
    repo = SqliteRepository(tmp_path / "abab.db")
    _setup(repo)
    key = "C09J9G50PSQ|1.0|sha"
    base = {
        "channel_id": "C09J9G50PSQ",
        "ts": "1.0",
        "content_sha256": "sha",
        "text": "x",
        "raw": {"text": "x"},
        "source_rank": 80,
        "source": "redux.messages",
        "first_seen": "2026-12-01T00:00:00.000000Z",
    }
    a1 = {
        **base,
        "reply_count": 3,
        "latest_reply": "10.0",
        "last_seen": "2026-12-01T01:00:00.000000Z",
    }
    b1 = {
        **base,
        "reply_count": 4,
        "latest_reply": "20.0",
        "last_seen": "2026-12-01T02:00:00.000000Z",
    }
    a2 = {**a1, "last_seen": "2026-12-01T03:00:00.000000Z"}
    b2 = {**b1, "last_seen": "2026-12-01T04:00:00.000000Z"}
    assert repo.append_entity_change(
        hlc="1-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=a1,
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="2-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=b1,
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="3-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=a2,
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="4-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=b2,
        commit=True,
    )
    n = repo._conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS c FROM change_log WHERE entity_key=?", (key,)
    ).fetchone()["c"]
    assert int(n) == 4
    repo.close()


def test_copilot_r4_atomic_reply_pair_clears_stale_tip(tmp_path: Path) -> None:
    """Incoming (6, None) must not leave stored tip from (5, tip_A)."""
    repo = SqliteRepository(tmp_path / "atomic.db")
    _setup(repo)
    tts = "1795443569.208079"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            tts,
            "root",
            reply_count=5,
            latest_reply="100.0",
            reply_users=["U1"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T00:00:00Z",
        hlc="1000-0-dev1",
    )
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            tts,
            "root",
            reply_count=6,
            latest_reply=None,
            reply_users=["U1"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T01:00:00Z",
        hlc="1001-0-dev1",
    )
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply FROM message_versions
        WHERE channel_id=? AND ts=?
        """,
        ("C09J9G50PSQ", tts),
    ).fetchone()
    assert int(row["reply_count"]) == 6
    assert row["latest_reply"] is None
    repo.close()


def test_copilot_r4_rejected_tip_does_not_advance_last_reply(tmp_path: Path) -> None:
    """Lag rejection must not MAX-merge threads.last_reply_ts."""
    repo = SqliteRepository(tmp_path / "tip-reject.db")
    _setup(repo)
    tts = "100.000001"
    # Complete thread with 2 live replies; tip 200 with rc=1 is lag.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 2, 2, '150.000001', '1-0-dev1', 'complete')
        """,
        ("C09J9G50PSQ", tts),
    )
    for rts in ("120.000001", "150.000001"):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO messages(
              channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
              thread_ts, is_reply, subtype, text, search_text, current_sha256,
              version_count, edited_ts, deleted_state, reply_count, latest_reply,
              reply_users_json, has_files, has_links, content_kind, file_ids_json,
              is_edit_artifact, first_seen, last_seen, ingested_at
            ) VALUES (
              'C09J9G50PSQ', ?, ?, 'T09J9G50P00', 'U1', NULL, NULL, ?, 1, NULL,
              'r', 'r', 'sha', 1, NULL, 'none', NULL, NULL, NULL, 0, 0, NULL, NULL,
              0, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
            )
            """,
            (rts, float(rts), tts),
        )
    repo._conn.commit()  # noqa: SLF001
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-02T00:00:00.000000Z",
        reply_count=1,
        latest_reply="200.000001",
        reply_users=None,
        source="redux.messages",
        hlc="2-0-dev1",
    )
    tip = repo._conn.execute(  # noqa: SLF001
        "SELECT last_reply_ts FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", tts),
    ).fetchone()["last_reply_ts"]
    assert tip == "150.000001"
    repo.close()


def test_copilot_r4_peer_apply_merges_epoch_bounds(tmp_path: Path) -> None:
    """Matching content with epoch local bounds must still merge real last_seen."""
    repo = SqliteRepository(tmp_path / "epoch-bounds.db")
    _setup(repo)
    ts = "1795443569.208079"
    sha = content_sha256({"text": "body", "user": "U1", "ts": ts})
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO message_versions(
          channel_id, ts, content_sha256, edited_ts, is_deletion, is_partial,
          source_rank, user_id, thread_ts, subtype, text, search_text, raw_json,
          reply_count, latest_reply, first_seen, last_seen, ingested_at
        ) VALUES (
          'C09J9G50PSQ', ?, ?, NULL, 0, 0, 80, 'U1', NULL, NULL, 'body', 'body',
          '{}', NULL, NULL, '1970-01-01T00:00:00.000000Z',
          '1970-01-01T00:00:00.000000Z', '2026-12-01T00:00:00.000000Z'
        )
        """,
        (ts, sha),
    )
    repo._conn.commit()  # noqa: SLF001
    applied, _ = apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "3000-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha,
                "text": "body",
                "raw": {"text": "body", "user": "U1", "ts": ts},
                "source_rank": 80,
                "first_seen": "2026-12-01T00:00:00.000000Z",
                "last_seen": "2026-12-02T00:00:00.000000Z",
            },
        },
        record_outbox=True,
    )
    assert applied is True
    row = repo._conn.execute(  # noqa: SLF001
        "SELECT last_seen FROM message_versions WHERE ts=? AND content_sha256=?",
        (ts, sha),
    ).fetchone()
    assert str(row["last_seen"]).startswith("2026-12-02")
    repo.close()


def test_copilot_r4_v11_records_backup_meta(tmp_path: Path) -> None:
    """v11 migration records a best-effort backup path in meta."""
    db = tmp_path / "backup-meta.db"
    repo = SqliteRepository(db)
    _setup(repo)
    # Force re-run of v11.
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    migrated = SqliteRepository(db)
    path = migrated.get_meta("issue25_v11_backup_path")
    assert path is not None
    migrated.close()


def test_copilot_r5_v10_keeps_lower_rc_newer_tip_history(tmp_path: Path) -> None:
    """v10 cleanup must not delete (5,150)/(4,200) deletion history before v11."""
    db = tmp_path / "v10-hist.db"
    repo = SqliteRepository(db)
    _setup(repo)
    tts = "100.000001"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 4, 2, '200.000001', '1-0-dev1', 'partial')
        """,
        ("C09J9G50PSQ", tts),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES
          (?, ?, 5, '150.000001', NULL, '2026-12-01T00:00:00.000000Z', 'redux.messages',
           '2026-12-01T00:00:00.000000Z', '2026-12-01T00:00:00.000000Z', 1),
          (?, ?, 4, '200.000001', NULL, '2026-12-02T00:00:00.000000Z', 'redux.messages',
           '2026-12-02T00:00:00.000000Z', '2026-12-02T00:00:00.000000Z', 1)
        """,
        ("C09J9G50PSQ", tts, "C09J9G50PSQ", tts),
    )
    repo._conn.commit()  # noqa: SLF001
    deleted = repo._delete_chimera_thread_observations_v10()  # noqa: SLF001
    assert deleted == 0
    pairs = {
        (int(r["reply_count"]), r["latest_reply"])
        for r in repo._conn.execute(  # noqa: SLF001
            """
            SELECT reply_count, latest_reply FROM thread_observations
            WHERE channel_id=? AND thread_ts=? AND source='redux.messages'
            """,
            ("C09J9G50PSQ", tts),
        ).fetchall()
    }
    assert (5, "150.000001") in pairs
    assert (4, "200.000001") in pairs
    repo.close()


def test_copilot_r5_v11_backup_uses_distinct_label(tmp_path: Path) -> None:
    """v11 backup filename embeds a v11 label so it cannot clobber a v10 snapshot."""
    db = tmp_path / "backup-label.db"
    repo = SqliteRepository(db)
    _setup(repo)
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    migrated = SqliteRepository(db)
    path = migrated.get_meta("issue25_v11_backup_path") or ""
    assert "v11" in Path(path).name
    migrated.close()


def test_copilot_r5_directory_aba_rehash_preserves_return(tmp_path: Path) -> None:
    """Directory A→B→A collision must salt the return instead of deleting it."""
    import json as _json

    from slack_cache_mcp.sync.outbox import payload_sha256 as _psha

    db = tmp_path / "dir-aba.db"
    repo = SqliteRepository(db)
    _setup(repo)
    # Use a distinct key so setup's channel outbox row is not mixed in.
    key = "C09DIRABA000"
    base = {
        "channel_id": key,
        "name": "sandbox",
        "kind": "public",
        "is_archived": False,
        "is_member": True,
    }
    a = {**base, "topic": "A"}
    b = {**base, "topic": "B"}
    b_sha = _psha(b)
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM change_log WHERE entity='channel' AND entity_key=?",
        (key,),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO change_log(
          hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
        ) VALUES
          ('1-0-dev1', 'dev1', 'channel', ?, 'upsert', ?, 'legacy-a1'),
          ('2-0-dev1', 'dev1', 'channel', ?, 'upsert', ?, ?),
          ('3-0-dev1', 'dev1', 'channel', ?, 'upsert', ?, 'legacy-a2')
        """,
        (
            key,
            _json.dumps(a),
            key,
            _json.dumps(b),
            b_sha,
            key,
            _json.dumps(a),
        ),
    )
    repo._conn.commit()  # noqa: SLF001
    n = repo._rehash_change_log_canonical_identity_v11()  # noqa: SLF001
    assert n >= 1
    rows = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_sha256, payload_json FROM change_log
        WHERE entity='channel' AND entity_key=?
        ORDER BY seq ASC
        """,
        (key,),
    ).fetchall()
    assert len(rows) == 3
    topics = [_json.loads(r["payload_json"]).get("topic") for r in rows]
    assert topics == ["A", "B", "A"]
    assert repo.has_change_log(
        device_id="dev1",
        entity="channel",
        entity_key=key,
        payload_sha256="legacy-a2",
    )
    repo.close()


def test_copilot_r5_genuine_decrease_with_newer_tip_not_skipped(
    tmp_path: Path,
) -> None:
    """(4, newer_tip) after historical rc=5 must not be rejected as floor leakage."""
    repo = SqliteRepository(tmp_path / "genuine-dec.db")
    _setup(repo)
    tts = "100.000001"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 5, 4, '200.000001', '1-0-dev1', 'partial')
        """,
        ("C09J9G50PSQ", tts),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES (?, ?, 5, '100.000001', NULL, '2026-12-01T00:00:00.000000Z',
                  'redux.messages', '2026-12-01T00:00:00.000000Z',
                  '2026-12-01T00:00:00.000000Z', 1)
        """,
        ("C09J9G50PSQ", tts),
    )
    for rts in ("110.000001", "120.000001", "150.000001", "200.000001"):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO messages(
              channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
              thread_ts, is_reply, subtype, text, search_text, current_sha256,
              version_count, edited_ts, deleted_state, reply_count, latest_reply,
              reply_users_json, has_files, has_links, content_kind, file_ids_json,
              is_edit_artifact, first_seen, last_seen, ingested_at
            ) VALUES (
              'C09J9G50PSQ', ?, ?, 'T09J9G50P00', 'U1', NULL, NULL, ?, 1, NULL,
              'r', 'r', 'sha', 1, NULL, 'none', NULL, NULL, NULL, 0, 0, NULL, NULL,
              0, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
            )
            """,
            (rts, float(rts), tts),
        )
    repo._conn.commit()  # noqa: SLF001
    assert (
        repo._should_skip_raw_reply_observation(  # noqa: SLF001
            channel_id="C09J9G50PSQ",
            thread_ts=tts,
            reply_count=4,
            latest_reply="200.000001",
            source="redux.messages",
        )
        is False
    )
    repo.close()


def test_copilot_r5_reresolve_rebuilds_tip_after_lag_delete(tmp_path: Path) -> None:
    """Deleting a lag tip observation must rebuild threads.last_reply_ts downward."""
    repo = SqliteRepository(tmp_path / "tip-rebuild.db")
    _setup(repo)
    tts = "100.000001"
    # Two live replies through tip 200 → obs (1, 200) is lag (rc < captured_le_lr).
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 2, 2, '200.000001', '1-0-dev1', 'complete')
        """,
        ("C09J9G50PSQ", tts),
    )
    for rts in ("120.000001", "150.000001"):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO messages(
              channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
              thread_ts, is_reply, subtype, text, search_text, current_sha256,
              version_count, edited_ts, deleted_state, reply_count, latest_reply,
              reply_users_json, has_files, has_links, content_kind, file_ids_json,
              is_edit_artifact, first_seen, last_seen, ingested_at
            ) VALUES (
              'C09J9G50PSQ', ?, ?, 'T09J9G50P00', 'U1', NULL, NULL, ?, 1, NULL,
              'r', 'r', 'sha', 1, NULL, 'none', NULL, NULL, NULL, 0, 0, NULL, NULL,
              0, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
            )
            """,
            (rts, float(rts), tts),
        )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES
          (?, ?, 2, '150.000001', NULL, '2026-12-01T00:00:00.000000Z', 'redux.messages',
           '2026-12-01T00:00:00.000000Z', '2026-12-01T00:00:00.000000Z', 1),
          (?, ?, 1, '200.000001', NULL, '2026-12-02T00:00:00.000000Z', 'redux.messages',
           '2026-12-02T00:00:00.000000Z', '2026-12-02T00:00:00.000000Z', 1)
        """,
        ("C09J9G50PSQ", tts, "C09J9G50PSQ", tts),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key='issue25_observation_integrity_v11'"
    )
    repo._conn.commit()  # noqa: SLF001
    repo.close()
    migrated = SqliteRepository(tmp_path / "tip-rebuild.db")
    tip = migrated._conn.execute(  # noqa: SLF001
        "SELECT last_reply_ts FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", tts),
    ).fetchone()["last_reply_ts"]
    assert tip == "150.000001"
    lag_left = migrated._conn.execute(  # noqa: SLF001
        """
        SELECT COUNT(*) AS c FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND latest_reply='200.000001'
        """,
        ("C09J9G50PSQ", tts),
    ).fetchone()["c"]
    assert int(lag_left) == 0
    migrated.close()


def test_copilot_r5_users_only_preserves_reply_pair(tmp_path: Path) -> None:
    """Users-only observation must not erase a previously stored (rc, tip)."""
    repo = SqliteRepository(tmp_path / "users-only.db")
    _setup(repo)
    tts = "1795443569.208079"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            tts,
            "root",
            reply_count=5,
            latest_reply="100.0",
            reply_users=["U1"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T00:00:00Z",
        hlc="1000-0-dev1",
    )
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            tts,
            "root",
            reply_count=None,
            latest_reply=None,
            reply_users=["U1", "U2"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T01:00:00Z",
        hlc="1001-0-dev1",
    )
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply, raw_json FROM message_versions
        WHERE channel_id=? AND ts=?
        """,
        ("C09J9G50PSQ", tts),
    ).fetchone()
    assert int(row["reply_count"]) == 5
    assert row["latest_reply"] == "100.0"
    repo.close()


def test_copilot_r5_peer_clears_stale_tip_on_null_member(tmp_path: Path) -> None:
    """Peer (6, None) must not short-circuit against local (6, tip)."""
    repo = SqliteRepository(tmp_path / "peer-clear-tip.db")
    _setup(repo)
    ts = "1795443569.208079"
    sha = content_sha256({"text": "body", "user": "U1", "ts": ts})
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO message_versions(
          channel_id, ts, content_sha256, edited_ts, is_deletion, is_partial,
          source_rank, user_id, thread_ts, subtype, text, search_text, raw_json,
          reply_count, latest_reply, first_seen, last_seen, ingested_at
        ) VALUES (
          'C09J9G50PSQ', ?, ?, NULL, 0, 0, 80, 'U1', NULL, NULL, 'body', 'body',
          '{}', 6, '100.0', '2026-12-01T00:00:00.000000Z',
          '2026-12-01T00:00:00.000000Z', '2026-12-01T00:00:00.000000Z'
        )
        """,
        (ts, sha),
    )
    repo._conn.commit()  # noqa: SLF001
    applied, _ = apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "3000-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha,
                "text": "body",
                "raw": {"text": "body", "user": "U1", "ts": ts},
                "source_rank": 80,
                "reply_count": 6,
                "latest_reply": None,
                "first_seen": "2026-12-01T00:00:00.000000Z",
                "last_seen": "2026-12-01T00:00:00.000000Z",
            },
        },
        record_outbox=True,
    )
    assert applied is True
    row = repo._conn.execute(  # noqa: SLF001
        "SELECT reply_count, latest_reply FROM message_versions WHERE ts=?",
        (ts,),
    ).fetchone()
    assert int(row["reply_count"]) == 6
    assert row["latest_reply"] is None
    repo.close()


def test_copilot_r5_historical_aba_replay_does_not_resalt(tmp_path: Path) -> None:
    """Historical A→B→A replay with a newer harvest stamp must not mint salts."""
    repo = SqliteRepository(tmp_path / "hist-aba.db")
    _setup(repo)
    key = "C09J9G50PSQ|1.0|sha"
    base = {
        "channel_id": "C09J9G50PSQ",
        "ts": "1.0",
        "content_sha256": "sha",
        "text": "x",
        "raw": {"text": "x"},
        "source_rank": 80,
        "source": "idb.leveldb.historical",
        "first_seen": "2026-12-01T00:00:00.000000Z",
    }
    a1 = {
        **base,
        "reply_count": 3,
        "latest_reply": "10.0",
        "last_seen": "2026-12-01T01:00:00.000000Z",
    }
    b1 = {
        **base,
        "reply_count": 4,
        "latest_reply": "20.0",
        "last_seen": "2026-12-01T02:00:00.000000Z",
    }
    a2 = {**a1, "last_seen": "2026-12-01T03:00:00.000000Z"}
    assert repo.append_entity_change(
        hlc="1-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=a1,
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="2-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=b1,
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="3-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=a2,
        commit=True,
    )
    # Fresh harvest stamp on already-returned A must suppress.
    a_replay = {**a1, "last_seen": "2026-12-08T16:28:46.000001Z"}
    assert (
        repo.append_entity_change(
            hlc="4-0-dev1",
            device_id="dev1",
            entity="message_version",
            entity_key=key,
            payload=a_replay,
            commit=True,
        )
        is False
    )
    n = repo._conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS c FROM change_log WHERE entity_key=?", (key,)
    ).fetchone()["c"]
    assert int(n) == 3
    repo.close()


def test_copilot_r6_historical_aba_observations_stay_distinct(tmp_path: Path) -> None:
    """Within one historical harvest, A→B→A must keep three observation runs."""
    repo = SqliteRepository(tmp_path / "hist-obs-aba.db")
    _setup(repo)
    tts = "100.000001"
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-01T01:00:00.000000Z",
        reply_count=3,
        latest_reply="10.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="1-0-dev1",
    )
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-01T02:00:00.000000Z",
        reply_count=4,
        latest_reply="20.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="2-0-dev1",
    )
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-01T03:00:00.000000Z",
        reply_count=3,
        latest_reply="10.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="3-0-dev1",
    )
    runs = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply, observed_at FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='idb.leveldb.historical'
        ORDER BY observed_at ASC
        """,
        ("C09J9G50PSQ", tts),
    ).fetchall()
    assert len(runs) == 3
    assert int(runs[0]["reply_count"]) == 3
    assert int(runs[1]["reply_count"]) == 4
    assert int(runs[2]["reply_count"]) == 3
    repo.close()


def test_copilot_r6_selection_salt_when_already_current(tmp_path: Path) -> None:
    """Solo live last_seen advance must not salt; historical restamp neither (R8 #2)."""
    import json

    repo = SqliteRepository(tmp_path / "sel-current.db")
    _setup(repo)
    ts = "1795443569.208079"
    early = "2026-12-01T01:00:00.000000Z"
    late = "2026-12-01T03:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    sha_a = obs_a.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=early,
        hlc="1-0-dev1",
    )
    tip_a = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity='message_version' AND entity_key=?
        ORDER BY seq DESC LIMIT 1
        """,
        (f"C09J9G50PSQ|{ts}|{sha_a}",),
    ).fetchone()
    payload_live = json.loads(tip_a["payload_json"])
    payload_live["last_seen"] = late
    payload_live["source"] = "redux.messages"
    assert (
        repo.append_entity_change(
            hlc="2-0-dev1",
            device_id="dev1",
            entity="message_version",
            entity_key=f"C09J9G50PSQ|{ts}|{sha_a}",
            payload=payload_live,
            commit=True,
        )
        is False
    )
    payload_hist = json.loads(tip_a["payload_json"])
    payload_hist["last_seen"] = "2026-12-08T16:28:46.000001Z"
    payload_hist["source"] = "idb.leveldb.historical"
    assert (
        repo.append_entity_change(
            hlc="3-0-dev1",
            device_id="dev1",
            entity="message_version",
            entity_key=f"C09J9G50PSQ|{ts}|{sha_a}",
            payload=payload_hist,
            commit=True,
        )
        is False
    )
    repo.close()


def test_copilot_r6_reresolve_preserves_provisional_tip(tmp_path: Path) -> None:
    """Undated peer tip must survive normal reresolve; keep max vs older dated tip."""
    repo = SqliteRepository(tmp_path / "prov-tip.db")
    _setup(repo)
    tts = "100.000001"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 2, 0, '300.000001', '1-0-dev1', 'partial')
        """,
        ("C09J9G50PSQ", tts),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES (?, ?, 1, '200.000001', NULL, '2026-12-01T00:00:00.000000Z',
                  'redux.messages', '2026-12-01T00:00:00.000000Z',
                  '2026-12-01T00:00:00.000000Z', 1)
        """,
        ("C09J9G50PSQ", tts),
    )
    repo._conn.commit()  # noqa: SLF001
    repo._reresolve_thread_reply_meta("C09J9G50PSQ", tts)  # noqa: SLF001
    tip = repo._conn.execute(  # noqa: SLF001
        "SELECT last_reply_ts FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", tts),
    ).fetchone()["last_reply_ts"]
    assert tip == "300.000001"
    repo.close()


def test_copilot_r6_same_tip_decrease_not_skipped(tmp_path: Path) -> None:
    """(4, same_tip) after (5, tip) with captured=4 must not be rejected as floor."""
    repo = SqliteRepository(tmp_path / "same-tip-dec.db")
    _setup(repo)
    tts = "100.000001"
    tip = "200.000001"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 5, 4, ?, '1-0-dev1', 'partial')
        """,
        ("C09J9G50PSQ", tts, tip),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES (?, ?, 5, ?, NULL, '2026-12-01T00:00:00.000000Z',
                  'redux.messages', '2026-12-01T00:00:00.000000Z',
                  '2026-12-01T00:00:00.000000Z', 1)
        """,
        ("C09J9G50PSQ", tts, tip),
    )
    for rts in ("110.000001", "120.000001", "150.000001", tip):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO messages(
              channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
              thread_ts, is_reply, subtype, text, search_text, current_sha256,
              version_count, edited_ts, deleted_state, reply_count, latest_reply,
              reply_users_json, has_files, has_links, content_kind, file_ids_json,
              is_edit_artifact, first_seen, last_seen, ingested_at
            ) VALUES (
              'C09J9G50PSQ', ?, ?, 'T09J9G50P00', 'U1', NULL, NULL, ?, 1, NULL,
              'r', 'r', 'sha', 1, NULL, 'none', NULL, NULL, NULL, 0, 0, NULL, NULL,
              0, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
            )
            """,
            (rts, float(rts), tts),
        )
    repo._conn.commit()  # noqa: SLF001
    assert (
        repo._should_skip_raw_reply_observation(  # noqa: SLF001
            channel_id="C09J9G50PSQ",
            thread_ts=tts,
            reply_count=4,
            latest_reply=tip,
            source="redux.messages",
        )
        is False
    )
    repo.close()


def test_copilot_r6_pad_iso_in_local_version_matches(tmp_path: Path) -> None:
    """Bare and padded equivalent last_seen must match; earlier bare first_seen must not."""
    from slack_cache_mcp.sync.apply import _local_version_matches

    repo = SqliteRepository(tmp_path / "pad-iso.db")
    _setup(repo)
    ts = "1795443569.208079"
    obs = _msg("C09J9G50PSQ", ts, "hello")
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T00:00:00.000000Z",
        hlc="1-0-dev1",
    )
    # Equivalent padded vs bare last_seen → match (no forced re-apply).
    assert (
        _local_version_matches(
            repo,
            {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": obs.content_sha256,
                "first_seen": "2026-12-01T00:00:00Z",
                "last_seen": "2026-12-01T00:00:00Z",
            },
        )
        is True
    )
    # Genuinely earlier first_seen (bare sorts after padded µs without pad) → force apply.
    assert (
        _local_version_matches(
            repo,
            {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": obs.content_sha256,
                "first_seen": "2026-12-01T00:00:00Z",
                "last_seen": "2026-12-01T00:00:00.000000Z",
            },
        )
        is True
    )
    # Force when incoming first_seen is earlier after padding.
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE message_versions
        SET first_seen='2026-12-01T00:00:00.000001Z'
        WHERE channel_id=? AND ts=?
        """,
        ("C09J9G50PSQ", ts),
    )
    repo._conn.commit()  # noqa: SLF001
    assert (
        _local_version_matches(
            repo,
            {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": obs.content_sha256,
                "first_seen": "2026-12-01T00:00:00Z",
                "last_seen": "2026-12-01T00:00:00.000001Z",
            },
        )
        is False
    )
    repo.close()


def test_copilot_r6_change_log_device_seq_index(tmp_path: Path) -> None:
    """Schema setup must create change_log(device_id, seq) for outbox lookups."""
    repo = SqliteRepository(tmp_path / "cl-idx.db")
    _setup(repo)
    rows = repo._conn.execute(  # noqa: SLF001
        "SELECT name FROM sqlite_master WHERE type='index' AND name='change_log_device_seq'"
    ).fetchall()
    assert len(rows) == 1
    repo.close()


def test_copilot_r6_emit_raw_copies_subscribed(tmp_path: Path) -> None:
    """Re-observing a root with subscribed=True must export the flag in outbox raw."""
    import json

    repo = SqliteRepository(tmp_path / "sub-emit.db")
    _setup(repo)
    tts = "1795443569.208079"
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=1, latest_reply="100.0"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T00:00:00Z",
        hlc="1-0-dev1",
    )
    # Reply-meta advance forces a new outbox row; subscribed must ride along.
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            tts,
            "root",
            reply_count=2,
            latest_reply="110.0",
            raw_extra={"subscribed": True},
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-12-01T01:00:00Z",
        hlc="2-0-dev1",
    )
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity='message_version'
        ORDER BY seq DESC LIMIT 1
        """
    ).fetchone()
    payload = json.loads(row["payload_json"])
    assert payload["raw"].get("subscribed") is True
    thr = repo._conn.execute(  # noqa: SLF001
        "SELECT subscribed FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", tts),
    ).fetchone()
    assert int(thr["subscribed"] or 0) == 1
    repo.close()


def test_copilot_r6_recovered_orphan_excluded_from_latest_cycle(tmp_path: Path) -> None:
    """recovered_orphan placeholders must not win latest-cycle selection."""
    repo = SqliteRepository(tmp_path / "orphan-cycle.db")
    _setup(repo)
    # Real capture cycle (older).
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE snapshots SET started_at='2026-12-01T00:00:00.000000Z',
          finished_at='2026-12-01T00:01:00.000000Z', trigger='scheduled',
          stats_json=?
        WHERE snapshot_id='snap1'
        """,
        (
            __import__("json").dumps(
                {"cycle_id": "cycle-real", "status": "ok"}, separators=(",", ":")
            ),
        ),
    )
    # Newer recovered_orphan placeholder.
    src = repo._conn.execute(  # noqa: SLF001
        "SELECT source_id FROM sources LIMIT 1"
    ).fetchone()["source_id"]
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO snapshots(
          snapshot_id, source_id, started_at, finished_at, trigger, stats_json, status
        ) VALUES (?, ?, '2026-12-09T12:00:00.000000Z', '2026-12-09T12:00:00.000000Z',
                  'recovered_orphan', ?, 'aborted')
        """,
        (
            "orphan-snap",
            src,
            __import__("json").dumps(
                {"abort_reason": "orphan_sighting_ref"}, separators=(",", ":")
            ),
        ),
    )
    repo._conn.commit()  # noqa: SLF001
    ids = repo._latest_cycle_snapshot_ids()  # noqa: SLF001
    assert "snap1" in ids
    assert "orphan-snap" not in ids
    repo.close()


def test_copilot_r6_fast_path_checks_subscribed(tmp_path: Path) -> None:
    """Peer root with raw.subscribed=True must not fast-skip when thread is unsubscribed."""
    from slack_cache_mcp.sync.apply import _local_version_matches

    repo = SqliteRepository(tmp_path / "sub-fast.db")
    _setup(repo)
    tts = "1795443569.208079"
    # reply_count ensures a threads row exists for the root.
    obs = _msg("C09J9G50PSQ", tts, "root", reply_count=1, latest_reply="100.0")
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T00:00:00.000000Z",
        hlc="1-0-dev1",
    )
    thr = repo._conn.execute(  # noqa: SLF001
        "SELECT subscribed FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", tts),
    ).fetchone()
    assert thr is not None
    assert not int(thr["subscribed"] or 0)
    payload = {
        "channel_id": "C09J9G50PSQ",
        "ts": tts,
        "thread_ts": tts,
        "content_sha256": obs.content_sha256,
        "reply_count": 1,
        "latest_reply": "100.0",
        "first_seen": "2026-12-01T00:00:00.000000Z",
        "last_seen": "2026-12-01T00:00:00.000000Z",
        "raw": {"subscribed": True},
    }
    assert _local_version_matches(repo, payload) is False
    repo._conn.execute(  # noqa: SLF001
        "UPDATE threads SET subscribed=1 WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", tts),
    )
    repo._conn.commit()  # noqa: SLF001
    assert _local_version_matches(repo, payload) is True
    repo.close()


def test_copilot_r7_idle_edit_winner_does_not_resalt(tmp_path: Path) -> None:
    """Same tip watermark with rivals must not salt; advances still salt (R7/R13)."""
    import json

    repo = SqliteRepository(tmp_path / "idle-edit.db")
    _setup(repo)
    ts = "1795443569.208079"
    early = "2026-12-01T01:00:00.000000Z"
    mid = "2026-12-01T02:00:00.000000Z"
    late = "2026-12-01T03:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_b = obs_b.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=early,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=mid,
        hlc="2-0-dev1",
    )
    tip_b = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity='message_version' AND entity_key=?
        ORDER BY seq DESC LIMIT 1
        """,
        (f"C09J9G50PSQ|{ts}|{sha_b}",),
    ).fetchone()
    payload_b = json.loads(tip_b["payload_json"])
    payload_b["source"] = "redux.messages"
    # True idle: same last_seen as tip — do not salt (R7 #7).
    assert (
        repo.append_entity_change(
            hlc="3-0-dev1",
            device_id="dev1",
            entity="message_version",
            entity_key=f"C09J9G50PSQ|{ts}|{sha_b}",
            payload=payload_b,
            commit=True,
        )
        is False
    )
    # Watermark advance with rivals must still export for receivers (R13 #3).
    payload_b = dict(payload_b)
    payload_b["last_seen"] = late
    assert (
        repo.append_entity_change(
            hlc="4-0-dev1",
            device_id="dev1",
            entity="message_version",
            entity_key=f"C09J9G50PSQ|{ts}|{sha_b}",
            payload=payload_b,
            commit=True,
        )
        is True
    )
    repo.close()


def test_copilot_r7_historical_undercount_not_skipped_when_complete(
    tmp_path: Path,
) -> None:
    """Historical (2,150) must not be rejected just because coverage is complete."""
    repo = SqliteRepository(tmp_path / "hist-under.db")
    _setup(repo)
    tts = "100.000001"
    tip = "150.000001"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 2, 2, '200.000001', '1-0-dev1', 'complete')
        """,
        ("C09J9G50PSQ", tts),
    )
    for rts in ("150.000001", "200.000001"):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO messages(
              channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
              thread_ts, is_reply, subtype, text, search_text, current_sha256,
              version_count, edited_ts, deleted_state, reply_count, latest_reply,
              reply_users_json, has_files, has_links, content_kind, file_ids_json,
              is_edit_artifact, first_seen, last_seen, ingested_at
            ) VALUES (
              'C09J9G50PSQ', ?, ?, 'T09J9G50P00', 'U1', NULL, NULL, ?, 1, NULL,
              'r', 'r', 'sha', 1, NULL, 'none', NULL, NULL, NULL, 0, 0, NULL, NULL,
              0, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
            )
            """,
            (rts, float(rts), tts),
        )
    repo._conn.commit()  # noqa: SLF001
    assert (
        repo._should_skip_raw_reply_observation(  # noqa: SLF001
            channel_id="C09J9G50PSQ",
            thread_ts=tts,
            reply_count=2,
            latest_reply=tip,
            source="idb.leveldb.historical",
        )
        is False
    )
    repo.close()


def test_copilot_r7_pad_seen_in_dated_obs_coverage(tmp_path: Path) -> None:
    """Bare peer seen_at must match padded observation bounds for fast path."""
    from slack_cache_mcp.sync.apply import _needs_dated_thread_observation

    repo = SqliteRepository(tmp_path / "pad-seen.db")
    _setup(repo)
    tts = "1795443569.208079"
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "root", reply_count=1, latest_reply="100.0"),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T00:00:00.000000Z",
        hlc="1-0-dev1",
    )
    # Bare Z must not report missing coverage against padded first/last_seen.
    assert (
        _needs_dated_thread_observation(
            repo,
            {
                "channel_id": "C09J9G50PSQ",
                "ts": tts,
                "thread_ts": tts,
                "reply_count": 1,
                "latest_reply": "100.0",
                "source": "redux.messages",
                "last_seen": "2026-12-01T00:00:00Z",
            },
        )
        is False
    )
    repo.close()


def test_copilot_r8_winner_flip_uses_exported_watermark(tmp_path: Path) -> None:
    """Re-observing A after B must salt using tip last_seen, not updated MV row."""
    import json

    repo = SqliteRepository(tmp_path / "r8-flip.db")
    _setup(repo)
    ts = "1795443569.208079"
    t_a = "2026-12-01T01:00:00.000000Z"
    t_b = "2026-12-01T02:00:00.000000Z"
    t_a2 = "2026-12-01T03:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_a = obs_a.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t_a,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t_b,
        hlc="2-0-dev1",
    )
    # Simulate ingest already advancing message_versions.last_seen for A.
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE message_versions SET last_seen=?
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        (t_a2, "C09J9G50PSQ", ts, sha_a),
    )
    tip_a = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity='message_version' AND entity_key=?
        ORDER BY seq DESC LIMIT 1
        """,
        (f"C09J9G50PSQ|{ts}|{sha_a}",),
    ).fetchone()
    payload_a = json.loads(tip_a["payload_json"])
    payload_a["last_seen"] = t_a2
    payload_a["source"] = "redux.messages"
    assert repo.append_entity_change(
        hlc="3-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=f"C09J9G50PSQ|{ts}|{sha_a}",
        payload=payload_a,
        commit=True,
    )
    repo.close()


def test_copilot_r8_cleanup_keeps_peer_tip_not_deleted(tmp_path: Path) -> None:
    """cleanup=True must keep undated peer tip unless it matches a cleared tip."""
    repo = SqliteRepository(tmp_path / "r8-tip.db")
    _setup(repo)
    tts = "100.000001"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 1, 0, '300.000001', '1-0-dev1', 'partial')
        """,
        ("C09J9G50PSQ", tts),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES (?, ?, 1, '200.000001', NULL, '2026-12-01T00:00:00.000000Z',
                  'redux.messages', '2026-12-01T00:00:00.000000Z',
                  '2026-12-01T00:00:00.000000Z', 1)
        """,
        ("C09J9G50PSQ", tts),
    )
    repo._conn.commit()  # noqa: SLF001
    # Delete lag obs tip 200, cleanup with cleared_tips={200}; peer tip 300 stays.
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM thread_observations WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", tts),
    )
    repo._conn.commit()  # noqa: SLF001
    repo._reresolve_thread_reply_meta(  # noqa: SLF001
        "C09J9G50PSQ",
        tts,
        cleanup=True,
        cleared_tips={"200.000001"},
    )
    tip = repo._conn.execute(  # noqa: SLF001
        "SELECT last_reply_ts FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", tts),
    ).fetchone()["last_reply_ts"]
    assert tip == "300.000001"
    # Clearing the peer tip itself must drop it when attributable.
    repo._conn.execute(  # noqa: SLF001
        "UPDATE threads SET last_reply_ts='200.000001' WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", tts),
    )
    repo._conn.commit()  # noqa: SLF001
    repo._reresolve_thread_reply_meta(  # noqa: SLF001
        "C09J9G50PSQ",
        tts,
        cleanup=True,
        cleared_tips={"200.000001"},
    )
    tip2 = repo._conn.execute(  # noqa: SLF001
        "SELECT last_reply_ts FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", tts),
    ).fetchone()["last_reply_ts"]
    assert tip2 is None or tip2 == "" or tip2 != "200.000001"
    repo.close()


def test_copilot_r9_historical_undercount_survives_migration(tmp_path: Path) -> None:
    """Complete-thread under-cover cleanup must keep historical (2,150)."""
    repo = SqliteRepository(tmp_path / "r9-hist-mig.db")
    _setup(repo)
    tts = "100.000001"
    tip_early = "150.000001"
    tip_late = "200.000001"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 2, 2, ?, '1-0-dev1', 'complete')
        """,
        ("C09J9G50PSQ", tts, tip_late),
    )
    for rts in (tip_early, tip_late):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO messages(
              channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
              thread_ts, is_reply, subtype, text, search_text, current_sha256,
              version_count, edited_ts, deleted_state, reply_count, latest_reply,
              reply_users_json, has_files, has_links, content_kind, file_ids_json,
              is_edit_artifact, first_seen, last_seen, ingested_at
            ) VALUES (
              'C09J9G50PSQ', ?, ?, 'T09J9G50P00', 'U1', NULL, NULL, ?, 1, NULL,
              'r', 'r', 'sha', 1, NULL, 'none', NULL, NULL, NULL, 0, 0, NULL, NULL,
              0, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
            )
            """,
            (rts, float(rts), tts),
        )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES (?, ?, 2, ?, NULL, '2026-12-01T00:00:00.000000Z',
                  'idb.leveldb.historical', '2026-12-01T00:00:00.000000Z',
                  '2026-12-01T00:00:00.000000Z', 1)
        """,
        ("C09J9G50PSQ", tts, tip_early),
    )
    repo._conn.commit()  # noqa: SLF001
    deleted = repo._delete_chimera_and_lag_observations_v11()  # noqa: SLF001
    assert deleted == 0
    remaining = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='idb.leveldb.historical'
        """,
        ("C09J9G50PSQ", tts),
    ).fetchall()
    assert len(remaining) == 1
    assert int(remaining[0]["reply_count"]) == 2
    assert remaining[0]["latest_reply"] == tip_early
    repo.close()


def test_copilot_r9_rival_arrival_exports_suppressed_watermark(
    tmp_path: Path,
) -> None:
    """Solo A@t3 stays unsalted until rival B arrives, then A@t3 is exported."""
    import json

    repo = SqliteRepository(tmp_path / "r9-rival.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_a = obs_a.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    # Solo restamp advances MV + is suppressed in outbox (R8).
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1b",
        seen_at=t3,
        hlc="2-0-dev1",
    )
    tip_before = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity='message_version' AND entity_key=?
        ORDER BY seq DESC LIMIT 1
        """,
        (f"C09J9G50PSQ|{ts}|{sha_a}",),
    ).fetchone()
    assert json.loads(tip_before["payload_json"])["last_seen"] == t1
    # Rival arrival must export the suppressed A@t3 watermark (R9 #2).
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="3-0-dev1",
    )
    tip_after = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity='message_version' AND entity_key=?
        ORDER BY seq DESC LIMIT 1
        """,
        (f"C09J9G50PSQ|{ts}|{sha_a}",),
    ).fetchone()
    assert json.loads(tip_after["payload_json"])["last_seen"] == t3
    repo.close()


def test_copilot_r9_pair_without_users_omits_stale_raw_users(
    tmp_path: Path,
) -> None:
    """(7,120) without users must not re-export stale U1 from raw_json."""
    import json

    repo = SqliteRepository(tmp_path / "r9-users.db")
    _setup(repo)
    ts = "1795443569.208079"
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            ts,
            "root",
            reply_count=5,
            latest_reply="100.0",
            reply_users=["U1"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T01:00:00.000000Z",
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            ts,
            "root",
            reply_count=6,
            latest_reply="110.0",
            reply_users=["U2"],
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at="2026-12-01T02:00:00.000000Z",
        hlc="2-0-dev1",
    )
    repo.ingest_observation(
        _msg(
            "C09J9G50PSQ",
            ts,
            "root",
            reply_count=7,
            latest_reply="120.0",
            reply_users=None,
        ),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s3",
        seen_at="2026-12-01T03:00:00.000000Z",
        hlc="3-0-dev1",
    )
    tip = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity='message_version'
        ORDER BY seq DESC LIMIT 1
        """
    ).fetchone()
    payload = json.loads(tip["payload_json"])
    assert payload["reply_count"] == 7
    assert payload["latest_reply"] == "120.0"
    assert payload.get("reply_users") in ([], None)
    raw = payload.get("raw") or {}
    assert isinstance(raw, dict)
    assert raw.get("reply_users") in ([], None)
    repo.close()


def test_copilot_r9_subscribed_or_with_false_underscore(tmp_path: Path) -> None:
    """`_subscribed=False` plus `subscribed=True` must still force apply."""
    from slack_cache_mcp.sync.apply import _local_version_matches

    repo = SqliteRepository(tmp_path / "r9-sub.db")
    _setup(repo)
    ts = "1795443569.208079"
    repo.ingest_observation(
        _msg("C09J9G50PSQ", ts, "root", thread_ts=ts),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at="2026-12-01T00:00:00.000000Z",
        hlc="1-0-dev1",
    )
    # Local thread unsubscribed.
    repo._conn.execute(  # noqa: SLF001
        "UPDATE threads SET subscribed=0 WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", ts),
    )
    repo._conn.commit()  # noqa: SLF001
    sha = _msg("C09J9G50PSQ", ts, "root", thread_ts=ts).content_sha256
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT * FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, sha),
    ).fetchone()
    payload = {
        "channel_id": "C09J9G50PSQ",
        "ts": ts,
        "thread_ts": ts,
        "content_sha256": sha,
        "edited_ts": row["edited_ts"],
        "is_deletion": bool(row["is_deletion"]),
        "is_partial": bool(row["is_partial"]),
        "source_rank": int(row["source_rank"] or 0),
        "first_seen": row["first_seen"],
        "last_seen": row["last_seen"],
        "raw": {"_subscribed": False, "subscribed": True},
    }
    assert _local_version_matches(repo, payload) is False
    repo.close()


def test_copilot_r10_corrective_uses_live_watermark_provenance(
    tmp_path: Path,
) -> None:
    """Historical-first tip then live restamp must export corrective as live."""
    import json

    repo = SqliteRepository(tmp_path / "r10-live-prov.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    obs_a = _msg(
        "C09J9G50PSQ", ts, "A", source="idb.leveldb.historical"
    )
    obs_a_live = _msg("C09J9G50PSQ", ts, "A", source="redux.messages")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_a = obs_a.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    tip0 = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=?
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha_a}",),
        ).fetchone()["payload_json"]
    )
    assert "historical" in tip0["source"]
    # Live restamp advances MV.last_seen; solo salt suppressed.
    repo.ingest_observation(
        obs_a_live,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1b",
        seen_at=t3,
        hlc="2-0-dev1",
    )
    tip_before = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=?
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha_a}",),
        ).fetchone()["payload_json"]
    )
    assert tip_before["last_seen"] == t1
    assert "historical" in tip_before["source"]
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="3-0-dev1",
    )
    tip_after = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=?
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha_a}",),
        ).fetchone()["payload_json"]
    )
    assert tip_after["last_seen"] == t3
    assert "historical" not in tip_after["source"]
    repo.close()


def test_copilot_r10_corrective_skips_historical_harvest_watermark(
    tmp_path: Path,
) -> None:
    """Live tip then historical restamp must not export fabricated harvest time."""
    import json

    repo = SqliteRepository(tmp_path / "r10-hist-wm.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t_hist = "2026-12-08T16:28:46.000001Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A", source="redux.messages")
    obs_a_hist = _msg(
        "C09J9G50PSQ", ts, "A", source="idb.leveldb.historical"
    )
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_a = obs_a.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_a_hist,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1h",
        seen_at=t_hist,
        hlc="2-0-dev1",
    )
    mv_ls = repo._conn.execute(  # noqa: SLF001
        """
        SELECT last_seen FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, sha_a),
    ).fetchone()["last_seen"]
    # Historical harvest must not inflate the selection watermark (R11 #2).
    assert mv_ls == t1
    tip_before = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=?
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha_a}",),
        ).fetchone()["payload_json"]
    )
    assert tip_before["last_seen"] == t1
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="3-0-dev1",
    )
    tip_after = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=?
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha_a}",),
        ).fetchone()["payload_json"]
    )
    # Must not promote fabricated historical harvest time as a live watermark.
    assert tip_after["last_seen"] == t1
    assert "historical" not in tip_after["source"]
    repo.close()


def test_copilot_r11_directory_aba_salts_is_deleted_return(
    tmp_path: Path,
) -> None:
    """User is_deleted false→true→false must salt the returning false tip."""
    repo = SqliteRepository(tmp_path / "r11-dir-aba.db")
    _setup(repo)
    key = "U_SPARSE"
    alive = {
        "user_id": key,
        "name": "sparse",
        "is_deleted": False,
        "last_seen": "2026-12-01T01:00:00.000000Z",
    }
    deleted = {
        **alive,
        "is_deleted": True,
        "last_seen": "2026-12-01T02:00:00.000000Z",
    }
    revived = {
        **alive,
        "is_deleted": False,
        "last_seen": "2026-12-01T03:00:00.000000Z",
    }
    assert repo.append_entity_change(
        hlc="1-0-dev1",
        device_id="dev1",
        entity="user",
        entity_key=key,
        payload=alive,
    )
    assert repo.append_entity_change(
        hlc="2-0-dev1",
        device_id="dev1",
        entity="user",
        entity_key=key,
        payload=deleted,
    )
    assert repo.append_entity_change(
        hlc="3-0-dev1",
        device_id="dev1",
        entity="user",
        entity_key=key,
        payload=revived,
    )
    rows = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_sha256 FROM change_log
        WHERE entity='user' AND entity_key=? ORDER BY seq
        """,
        (key,),
    ).fetchall()
    assert len(rows) == 3
    assert rows[0]["payload_sha256"] != rows[2]["payload_sha256"]
    # Idle restamp of the revived identity must not churn (incl. last_seen bump).
    assert (
        repo.append_entity_change(
            hlc="4-0-dev1",
            device_id="dev1",
            entity="user",
            entity_key=key,
            payload={**revived, "last_seen": "2026-12-01T04:00:00.000000Z"},
        )
        is False
    )
    assert (
        repo._conn.execute(  # noqa: SLF001
            "SELECT COUNT(*) AS c FROM change_log WHERE entity='user' AND entity_key=?",
            (key,),
        ).fetchone()["c"]
        == 3
    )
    repo.close()


def test_copilot_r11_live_selection_watermark_ignores_historical(
    tmp_path: Path,
) -> None:
    """Projection must prefer live last_seen over a historical harvest max."""
    repo = SqliteRepository(tmp_path / "r11-live-wm.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t_hist = "2026-12-08T16:28:46.000001Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A", source="redux.messages")
    obs_a_hist = _msg(
        "C09J9G50PSQ", ts, "A", source="idb.leveldb.historical"
    )
    obs_b = _msg("C09J9G50PSQ", ts, "B", source="redux.messages")
    sha_a = obs_a.content_sha256
    sha_b = obs_b.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    # Historical restamp of A must not flip local winner back to A.
    repo.ingest_observation(
        obs_a_hist,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1h",
        seen_at=t_hist,
        hlc="3-0-dev1",
    )
    assert repo.live_selection_last_seen("C09J9G50PSQ", ts, sha_a) == t1
    cur = repo._conn.execute(  # noqa: SLF001
        "SELECT current_sha256 FROM messages WHERE channel_id=? AND ts=?",
        ("C09J9G50PSQ", ts),
    ).fetchone()
    assert cur["current_sha256"] == sha_b
    mv_a = repo._conn.execute(  # noqa: SLF001
        """
        SELECT last_seen FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, sha_a),
    ).fetchone()["last_seen"]
    assert mv_a == t1
    repo.close()


def test_copilot_r11_peer_rival_triggers_local_corrective(
    tmp_path: Path,
) -> None:
    """Peer B arrival must export suppressed local A@t3 watermark (R11 #3)."""
    import json

    repo = SqliteRepository(tmp_path / "r11-peer-corr.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_a = obs_a.content_sha256
    sha_b = obs_b.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    # Solo restamp advances live sighting but stays unsalted in outbox.
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1b",
        seen_at=t3,
        hlc="2-0-dev1",
    )
    tip_solo = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha_a}",),
        ).fetchone()["payload_json"]
    )
    assert tip_solo["last_seen"] == t1
    raw_b = dict(obs_b.raw)
    applied, _ = apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha_b}",
            "op": "upsert",
            "hlc": "3-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "workspace_key": "T09J9G50P00",
                "content_sha256": sha_b,
                "text": "B",
                "search_text": "B",
                "raw": raw_b,
                "source": "redux.messages",
                "source_rank": 80,
                "is_partial": False,
                "is_deletion": False,
                "user_id": "U1",
                "first_seen": t2,
                "last_seen": t2,
            },
        },
        record_outbox=True,
    )
    assert applied is True
    tip_after = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha_a}",),
        ).fetchone()["payload_json"]
    )
    assert tip_after["last_seen"] == t3
    assert "historical" not in tip_after["source"]
    repo.close()


def test_copilot_r12_corrective_skips_sibling_without_local_tip(
    tmp_path: Path,
) -> None:
    """Corrective must not mint a tip for a peer-only sibling (R12 #3)."""
    import json

    repo = SqliteRepository(tmp_path / "r12-no-tip.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_a = obs_a.content_sha256
    sha_b = obs_b.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    applied, _ = apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha_b}",
            "op": "upsert",
            "hlc": "2-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "workspace_key": "T09J9G50P00",
                "content_sha256": sha_b,
                "text": "B",
                "search_text": "B",
                "raw": dict(obs_b.raw),
                "source": "redux.messages",
                "source_rank": 80,
                "is_partial": False,
                "is_deletion": False,
                "user_id": "U1",
                "first_seen": t2,
                "last_seen": t2,
            },
        },
        record_outbox=True,
    )
    assert applied is True
    local_b = repo._conn.execute(  # noqa: SLF001
        """
        SELECT COUNT(*) AS c FROM change_log
        WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
        """,
        (f"C09J9G50PSQ|{ts}|{sha_b}",),
    ).fetchone()["c"]
    assert int(local_b) == 0
    tip_a = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha_a}",),
        ).fetchone()["payload_json"]
    )
    assert tip_a["last_seen"] == t1
    repo.close()


def test_copilot_r12_directory_repeated_aba_with_watermark(
    tmp_path: Path,
) -> None:
    """false→true→false→true must salt the second deletion when last_seen advances."""
    repo = SqliteRepository(tmp_path / "r12-dir-aba2.db")
    _setup(repo)
    key = "U_SPARSE2"

    def _payload(deleted: bool, ls: str) -> dict[str, object]:
        return {
            "user_id": key,
            "name": "sparse",
            "is_deleted": deleted,
            "last_seen": ls,
        }

    assert repo.append_entity_change(
        hlc="1-0-dev1",
        device_id="dev1",
        entity="user",
        entity_key=key,
        payload=_payload(False, "2026-12-01T01:00:00.000000Z"),
    )
    assert repo.append_entity_change(
        hlc="2-0-dev1",
        device_id="dev1",
        entity="user",
        entity_key=key,
        payload=_payload(True, "2026-12-01T02:00:00.000000Z"),
    )
    assert repo.append_entity_change(
        hlc="3-0-dev1",
        device_id="dev1",
        entity="user",
        entity_key=key,
        payload=_payload(False, "2026-12-01T03:00:00.000000Z"),
    )
    assert repo.append_entity_change(
        hlc="4-0-dev1",
        device_id="dev1",
        entity="user",
        entity_key=key,
        payload=_payload(True, "2026-12-01T04:00:00.000000Z"),
    )
    n = repo._conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS c FROM change_log WHERE entity='user' AND entity_key=?",
        (key,),
    ).fetchone()["c"]
    assert int(n) == 4
    repo.close()


def test_copilot_r12_historical_reharvest_does_not_flip_winner(
    tmp_path: Path,
) -> None:
    """Historical-only A must not beat live B after a later harvest restamp."""
    repo = SqliteRepository(tmp_path / "r12-hist-stable.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t_hist = "2026-12-08T16:28:46.000001Z"
    obs_a = _msg(
        "C09J9G50PSQ", ts, "A", source="idb.leveldb.historical"
    )
    obs_b = _msg("C09J9G50PSQ", ts, "B", source="redux.messages")
    sha_a = obs_a.content_sha256
    sha_b = obs_b.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1h",
        seen_at=t_hist,
        hlc="3-0-dev1",
    )
    assert repo.live_selection_last_seen("C09J9G50PSQ", ts, sha_a) == t1
    cur = repo._conn.execute(  # noqa: SLF001
        "SELECT current_sha256 FROM messages WHERE channel_id=? AND ts=?",
        ("C09J9G50PSQ", ts),
    ).fetchone()
    assert cur["current_sha256"] == sha_b
    repo.close()


def test_copilot_r12_body_only_keeps_updated_reply_users(
    tmp_path: Path,
) -> None:
    """Body-only restamp must export the persisted reply_users, not stale raw."""
    import json

    repo = SqliteRepository(tmp_path / "r12-users.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    lr1 = "1795444000.000001"
    lr2 = "1795444100.000001"
    obs1 = _msg(
        "C09J9G50PSQ",
        ts,
        "body",
        reply_count=5,
        latest_reply=lr1,
        reply_users=["U1"],
    )
    obs2 = _msg(
        "C09J9G50PSQ",
        ts,
        "body",
        reply_count=6,
        latest_reply=lr2,
        reply_users=["U2"],
    )
    obs3 = _msg("C09J9G50PSQ", ts, "body")
    sha = obs1.content_sha256
    assert obs2.content_sha256 == sha
    assert obs3.content_sha256 == sha
    repo.ingest_observation(
        obs1,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs2,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    repo.ingest_observation(
        obs3,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s3",
        seen_at=t3,
        hlc="3-0-dev1",
    )
    tip = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=?
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha}",),
        ).fetchone()["payload_json"]
    )
    assert tip["reply_count"] == 6
    assert tip["latest_reply"] == lr2
    assert tip["reply_users"] == ["U2"]
    assert tip["raw"]["reply_users"] == ["U2"]
    repo.close()


def test_copilot_r12_peer_watermark_ranks_in_selection(
    tmp_path: Path,
) -> None:
    """Peer-advanced MV.last_seen without a sighting must win selection (R12 #7)."""
    repo = SqliteRepository(tmp_path / "r12-peer-wm.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_a = obs_a.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    applied, _ = apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha_a}",
            "op": "upsert",
            "hlc": "3-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "workspace_key": "T09J9G50P00",
                "content_sha256": sha_a,
                "text": "A",
                "search_text": "A",
                "raw": dict(obs_a.raw),
                "source": "redux.messages",
                "source_rank": 80,
                "is_partial": False,
                "is_deletion": False,
                "user_id": "U1",
                "first_seen": t1,
                "last_seen": t3,
            },
        },
        record_outbox=True,
    )
    assert applied is True
    assert repo.live_selection_last_seen("C09J9G50PSQ", ts, sha_a) == t3
    repo.reproject_message("C09J9G50PSQ", ts)
    cur = repo._conn.execute(  # noqa: SLF001
        "SELECT current_sha256 FROM messages WHERE channel_id=? AND ts=?",
        ("C09J9G50PSQ", ts),
    ).fetchone()
    assert cur["current_sha256"] == sha_a
    repo.close()


def test_copilot_r13_corrective_prefers_persisted_reply_users(
    tmp_path: Path,
) -> None:
    """Corrective sibling export must use raw_json users, not a stale tip list."""
    import json

    repo = SqliteRepository(tmp_path / "r13-corr-users.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    lr = "1795444000.000001"
    obs_a = _msg(
        "C09J9G50PSQ",
        ts,
        "A",
        reply_count=1,
        latest_reply=lr,
        reply_users=["U_OLD"],
    )
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_a = obs_a.content_sha256
    sha_b = obs_b.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    # Peer updates reply users on A without a new local tip for users.
    repo._persist_version_reply_users_in_raw(  # noqa: SLF001
        "C09J9G50PSQ", ts, sha_a, ["U_NEW"]
    )
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE message_versions
        SET reply_count=2, latest_reply=?, last_seen=?
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        (lr, t2, "C09J9G50PSQ", ts, sha_a),
    )
    repo._conn.commit()  # noqa: SLF001
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t3,
        hlc="2-0-dev1",
    )
    tip_a = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha_a}",),
        ).fetchone()["payload_json"]
    )
    assert tip_a["reply_users"] == ["U_NEW"]
    assert tip_a["raw"]["reply_users"] == ["U_NEW"]
    assert sha_b  # silence unused if corrective path short-circuits
    repo.close()


def test_copilot_r13_directory_same_identity_coalesces_last_seen(
    tmp_path: Path,
) -> None:
    """Identical directory tip must drop watermark-only restamps (R14 #7 coalesce)."""
    repo = SqliteRepository(tmp_path / "r13-dir-clock.db")
    _setup(repo)
    key = "U_SPARSE_CLOCK"

    def _payload(deleted: bool, ls: str) -> dict[str, object]:
        return {
            "user_id": key,
            "name": "sparse",
            "is_deleted": deleted,
            "last_seen": ls,
        }

    assert repo.append_entity_change(
        hlc="1-0-dev1",
        device_id="dev1",
        entity="user",
        entity_key=key,
        payload=_payload(False, "2026-12-01T01:00:00.000000Z"),
    )
    # Idle same watermark: drop.
    assert not repo.append_entity_change(
        hlc="2-0-dev1",
        device_id="dev1",
        entity="user",
        entity_key=key,
        payload=_payload(False, "2026-12-01T01:00:00.000000Z"),
    )
    # Newer last_seen with identical identity: still drop (capture-cycle churn).
    assert not repo.append_entity_change(
        hlc="3-0-dev1",
        device_id="dev1",
        entity="user",
        entity_key=key,
        payload=_payload(False, "2026-12-01T03:00:00.000000Z"),
    )
    n = repo._conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS c FROM change_log WHERE entity='user' AND entity_key=?",
        (key,),
    ).fetchone()["c"]
    assert int(n) == 1
    repo.close()


def test_copilot_r13_watermark_advance_exports_even_if_sender_still_wins(
    tmp_path: Path,
) -> None:
    """Rival watermark advance must salt even when sender already selects this SHA."""
    import json

    repo = SqliteRepository(tmp_path / "r13-wm-recv.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_a = obs_a.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    # Advance A's live watermark past the tip while A still loses locally to B
    # at t2 — then advance further so A wins and tip must salt for receivers.
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s3",
        seen_at=t3,
        hlc="3-0-dev1",
    )
    tip = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=?
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha_a}",),
        ).fetchone()["payload_json"]
    )
    assert tip["last_seen"] == t3
    n = repo._conn.execute(  # noqa: SLF001
        """
        SELECT COUNT(*) AS c FROM change_log
        WHERE entity='message_version' AND entity_key=?
        """,
        (f"C09J9G50PSQ|{ts}|{sha_a}",),
    ).fetchone()["c"]
    assert int(n) >= 2
    repo.close()


def test_copilot_r13_cleanup_does_not_recreate_recovered_backup(
    tmp_path: Path,
) -> None:
    """cleanup after deleting the only obs must not mint recovered_backup."""
    import json

    repo = SqliteRepository(tmp_path / "r13-cleanup-bak.db")
    _setup(repo)
    tts = "100.000001"
    obs_at = "2026-12-01T00:00:00.000000Z"
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, reply_count_observed_at, count_source,
          reply_count_reported_source, updated_hlc, coverage_state
        ) VALUES (?, ?, 5, 0, '200.000001', ?, 'observation', ?, '1-0-dev1', 'partial')
        """,
        (
            "C09J9G50PSQ",
            tts,
            obs_at,
            json.dumps({"source": "redux.messages", "observed_at": obs_at}),
        ),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO thread_observations(
          channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
          observed_at, source, first_seen, last_seen, sightings
        ) VALUES (?, ?, 5, '200.000001', NULL, ?, 'redux.messages', ?, ?, 1)
        """,
        ("C09J9G50PSQ", tts, obs_at, obs_at, obs_at),
    )
    repo._conn.commit()  # noqa: SLF001
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM thread_observations WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", tts),
    )
    repo._conn.commit()  # noqa: SLF001
    repo._reresolve_thread_reply_meta(  # noqa: SLF001
        "C09J9G50PSQ",
        tts,
        cleanup=True,
        cleared_tips={"200.000001"},
    )
    bak = repo._conn.execute(  # noqa: SLF001
        """
        SELECT COUNT(*) AS c FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='recovered_backup'
        """,
        ("C09J9G50PSQ", tts),
    ).fetchone()["c"]
    assert int(bak) == 0
    repo.close()


def test_copilot_r13_zero_count_with_tip_not_lag_rejected(
    tmp_path: Path,
) -> None:
    """(0, later_tip) must reach the version/outbox after unknown-count normalize."""
    import json

    repo = SqliteRepository(tmp_path / "r13-zero-tip.db")
    _setup(repo)
    ts = "100.000001"
    tip = "200.000001"
    t1 = "2026-12-01T01:00:00.000000Z"
    # Seed a complete thread with a live reply so naive (0, tip) looks like lag.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 1, 1, ?, '1-0-dev1', 'complete')
        """,
        ("C09J9G50PSQ", ts, tip),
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
          'C09J9G50PSQ', ?, ?, 'T09J9G50P00', 'U1', NULL, NULL, ?, 1, NULL,
          'r', 'r', 'sha', 1, NULL, 'none', NULL, NULL, NULL, 0, 0, NULL, NULL,
          0, ?, ?, ?
        )
        """,
        (tip, float(tip), ts, t1, t1, t1),
    )
    repo._conn.commit()  # noqa: SLF001
    obs = _msg(
        "C09J9G50PSQ",
        ts,
        "parent",
        thread_ts=ts,
        reply_count=0,
        latest_reply=tip,
        reply_users=["U1"],
    )
    sha = obs.content_sha256
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="2-0-dev1",
    )
    tip_row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity='message_version' AND entity_key=?
        ORDER BY seq DESC LIMIT 1
        """,
        (f"C09J9G50PSQ|{ts}|{sha}",),
    ).fetchone()
    assert tip_row is not None
    payload = json.loads(tip_row["payload_json"])
    assert payload["latest_reply"] == tip
    repo.close()


def test_copilot_r13_historical_reply_meta_exports_stable_watermark(
    tmp_path: Path,
) -> None:
    """Historical reply-meta restamp must export the stable selection watermark."""
    import json

    repo = SqliteRepository(tmp_path / "r13-hist-export.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t_hist = "2026-12-08T16:28:46.000001Z"
    lr1 = "1795444000.000001"
    lr2 = "1795444100.000001"
    obs1 = _msg(
        "C09J9G50PSQ",
        ts,
        "body",
        reply_count=1,
        latest_reply=lr1,
        source="idb.leveldb.historical",
    )
    obs2 = _msg(
        "C09J9G50PSQ",
        ts,
        "body",
        reply_count=2,
        latest_reply=lr2,
        source="idb.leveldb.historical",
    )
    sha = obs1.content_sha256
    assert obs2.content_sha256 == sha
    repo.ingest_observation(
        obs1,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs2,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t_hist,
        hlc="2-0-dev1",
    )
    tip = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=?
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha}",),
        ).fetchone()["payload_json"]
    )
    assert tip["reply_count"] == 2
    assert tip["latest_reply"] == lr2
    assert tip["last_seen"] == t1
    assert tip["last_seen"] != t_hist
    assert tip["reply_observed_at"] == t_hist
    repo.close()


def test_copilot_r13_empty_reply_users_clears_on_apply(
    tmp_path: Path,
) -> None:
    """Peer reply pair with reply_users=[] must clear stale stored users."""
    import json

    from slack_cache_mcp.sync.apply import _local_version_matches

    repo = SqliteRepository(tmp_path / "r13-empty-users.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    lr = "1795444000.000001"
    obs = _msg(
        "C09J9G50PSQ",
        ts,
        "body",
        reply_count=2,
        latest_reply=lr,
        reply_users=["U1"],
    )
    sha = obs.content_sha256
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    payload = {
        "channel_id": "C09J9G50PSQ",
        "ts": ts,
        "content_sha256": sha,
        "reply_count": 2,
        "latest_reply": lr,
        "reply_users": [],
        "first_seen": t1,
        "last_seen": t2,
        "is_deletion": False,
        "is_partial": False,
        "source_rank": 80,
    }
    assert _local_version_matches(repo, payload) is False
    applied, _ = apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "2-0-peer1",
            "payload": {
                **payload,
                "workspace_key": "T09J9G50P00",
                "text": "body",
                "search_text": "body",
                "raw": {"ts": ts, "user": "U1", "text": "body", "type": "message",
                        "reply_users": []},
                "source": "redux.messages",
                "user_id": "U1",
            },
        },
        record_outbox=False,
    )
    assert applied is True
    raw = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT raw_json FROM message_versions
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            ("C09J9G50PSQ", ts, sha),
        ).fetchone()["raw_json"]
    )
    assert raw.get("reply_users") == []
    repo.close()


def test_copilot_r14_loser_watermark_still_exports(tmp_path: Path) -> None:
    """Advancing last_seen must salt even when this SHA loses locally (R14 #3)."""
    import json

    repo = SqliteRepository(tmp_path / "r14-loser-wm.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_a = obs_a.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    # Advance A's tip watermark while B still wins locally.
    tip_a = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=?
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha_a}",),
        ).fetchone()["payload_json"]
    )
    tip_a["last_seen"] = "2026-12-01T01:30:00.000000Z"
    tip_a["source"] = "redux.messages"
    assert (
        repo.append_entity_change(
            hlc="3-0-dev1",
            device_id="dev1",
            entity="message_version",
            entity_key=f"C09J9G50PSQ|{ts}|{sha_a}",
            payload=tip_a,
            commit=True,
        )
        is True
    )
    n = repo._conn.execute(  # noqa: SLF001
        """
        SELECT COUNT(*) AS c FROM change_log
        WHERE entity='message_version' AND entity_key=?
        """,
        (f"C09J9G50PSQ|{ts}|{sha_a}",),
    ).fetchone()["c"]
    assert int(n) >= 2
    repo.close()


def test_copilot_r14_reply_observed_at_keeps_distinct_pairs(
    tmp_path: Path,
) -> None:
    """Peer apply must key thread observations by reply_observed_at, not selection wm."""
    repo = SqliteRepository(tmp_path / "r14-reply-obs.db")
    _setup(repo)
    ts = "100.000001"
    t_sel = "2026-12-01T01:00:00.000000Z"
    t_obs1 = "2026-12-01T02:00:00.000000Z"
    t_obs2 = "2026-12-01T03:00:00.000000Z"
    lr1 = "150.000001"
    lr2 = "200.000001"
    obs = _msg("C09J9G50PSQ", ts, "parent", thread_ts=ts, reply_count=1, latest_reply=lr1)
    sha = obs.content_sha256
    base = {
        "channel_id": "C09J9G50PSQ",
        "ts": ts,
        "workspace_key": "T09J9G50P00",
        "content_sha256": sha,
        "text": "parent",
        "search_text": "parent",
        "raw": dict(obs.raw),
        "source": "idb.leveldb.historical",
        "source_rank": 80,
        "is_partial": False,
        "is_deletion": False,
        "user_id": "U1",
        "thread_ts": ts,
        "first_seen": t_sel,
        "last_seen": t_sel,
    }
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "1-0-peer1",
            "payload": {
                **base,
                "reply_count": 1,
                "latest_reply": lr1,
                "reply_users": ["U1"],
                "reply_observed_at": t_obs1,
            },
        },
        record_outbox=False,
    )
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "2-0-peer1",
            "payload": {
                **base,
                "reply_count": 2,
                "latest_reply": lr2,
                "reply_users": ["U1", "U2"],
                "reply_observed_at": t_obs2,
            },
        },
        record_outbox=False,
    )
    rows = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply, observed_at FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source LIKE '%historical%'
        ORDER BY observed_at
        """,
        ("C09J9G50PSQ", ts),
    ).fetchall()
    assert len(rows) == 2
    assert int(rows[0]["reply_count"]) == 1
    assert rows[0]["latest_reply"] == lr1
    assert rows[0]["observed_at"] == t_obs1
    assert int(rows[1]["reply_count"]) == 2
    assert rows[1]["latest_reply"] == lr2
    assert rows[1]["observed_at"] == t_obs2
    repo.close()


def test_copilot_r14_entity_key_range_finds_local_devices(tmp_path: Path) -> None:
    """Indexed entity_key range must still discover local sibling tips (R14 #8)."""
    repo = SqliteRepository(tmp_path / "r14-range.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_a = obs_a.content_sha256
    sha_b = obs_b.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    applied, _ = apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha_b}",
            "op": "upsert",
            "hlc": "2-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "workspace_key": "T09J9G50P00",
                "content_sha256": sha_b,
                "text": "B",
                "search_text": "B",
                "raw": dict(obs_b.raw),
                "source": "redux.messages",
                "source_rank": 80,
                "is_partial": False,
                "is_deletion": False,
                "user_id": "U1",
                "first_seen": t2,
                "last_seen": t2,
            },
        },
        record_outbox=True,
    )
    assert applied is True
    # Corrective under local device should advance A's tip watermark.
    tip_a = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
        ORDER BY seq DESC LIMIT 1
        """,
        (f"C09J9G50PSQ|{ts}|{sha_a}",),
    ).fetchone()
    assert tip_a is not None
    repo.close()


def test_copilot_r15_historical_abab_exports_final_b(tmp_path: Path) -> None:
    """Historical A→B→A→B must export the final B (R15 #1)."""
    repo = SqliteRepository(tmp_path / "r15-abab.db")
    _setup(repo)
    key = "C09J9G50PSQ|1.0|sha"
    base = {
        "channel_id": "C09J9G50PSQ",
        "ts": "1.0",
        "content_sha256": "sha",
        "text": "x",
        "raw": {"text": "x"},
        "source_rank": 80,
        "source": "idb.leveldb.historical",
        "first_seen": "2026-12-01T00:00:00.000000Z",
    }
    a1 = {
        **base,
        "reply_count": 3,
        "latest_reply": "10.0",
        "last_seen": "2026-12-01T01:00:00.000000Z",
    }
    b1 = {
        **base,
        "reply_count": 4,
        "latest_reply": "20.0",
        "last_seen": "2026-12-01T02:00:00.000000Z",
    }
    a2 = {**a1, "last_seen": "2026-12-01T03:00:00.000000Z"}
    b2 = {**b1, "last_seen": "2026-12-01T04:00:00.000000Z"}
    assert repo.append_entity_change(
        hlc="1-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=a1,
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="2-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=b1,
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="3-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=a2,
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="4-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=b2,
        commit=True,
    )
    n = repo._conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS c FROM change_log WHERE entity_key=?", (key,)
    ).fetchone()["c"]
    assert int(n) == 4
    # Idle historical replay of the completed return stays suppressed.
    assert (
        repo.append_entity_change(
            hlc="5-0-dev1",
            device_id="dev1",
            entity="message_version",
            entity_key=key,
            payload={**b1, "last_seen": "2026-12-08T16:28:46.000001Z"},
            commit=True,
        )
        is False
    )
    repo.close()


def test_copilot_r15_hist_only_selection_ignores_peer_harvest_mv(
    tmp_path: Path,
) -> None:
    """Historical-only MV inflated to hist harvest max must not win selection (R15 #2)."""
    repo = SqliteRepository(tmp_path / "r15-hist-mv.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t_hist = "2026-12-08T16:28:46.000001Z"
    obs = _msg("C09J9G50PSQ", ts, "A", source="idb.leveldb.historical")
    sha = obs.content_sha256
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    # Peer historical sighting must not inflate MV (R18 #3); simulate a
    # pre-fix inflated row so live_selection still drops hist_max equality.
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "sighting",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}|peer1|idb.leveldb.historical",
            "op": "upsert",
            "hlc": "2-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha,
                "device_id": "peer1",
                "source": "idb.leveldb.historical",
                "first_seen": t_hist,
                "last_seen": t_hist,
                "snapshot_id": "sync",
                "state_sha256": "sync",
            },
        },
        record_outbox=False,
    )
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE message_versions SET last_seen=?
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        (t_hist, "C09J9G50PSQ", ts, sha),
    )
    repo._conn.commit()  # noqa: SLF001
    mv_ls = repo._conn.execute(  # noqa: SLF001
        """
        SELECT last_seen FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, sha),
    ).fetchone()["last_seen"]
    assert mv_ls == t_hist
    assert repo.live_selection_last_seen("C09J9G50PSQ", ts, sha) == t1
    repo.close()


def test_copilot_r15_apply_keeps_selection_distinct_from_reply_obs(
    tmp_path: Path,
) -> None:
    """First import must seed MV.last_seen from selection, not reply_observed_at (R15 #3)."""
    repo = SqliteRepository(tmp_path / "r15-sel-vs-obs.db")
    _setup(repo)
    ts = "100.000001"
    t_sel = "2026-12-01T01:00:00.000000Z"
    t_obs = "2026-12-01T03:00:00.000000Z"
    obs = _msg(
        "C09J9G50PSQ",
        ts,
        "parent",
        thread_ts=ts,
        reply_count=1,
        latest_reply="150.000001",
    )
    sha = obs.content_sha256
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "1-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "workspace_key": "T09J9G50P00",
                "content_sha256": sha,
                "text": "parent",
                "search_text": "parent",
                "raw": dict(obs.raw),
                "source": "idb.leveldb.historical",
                "source_rank": 80,
                "is_partial": False,
                "is_deletion": False,
                "user_id": "U1",
                "thread_ts": ts,
                "reply_count": 1,
                "latest_reply": "150.000001",
                "reply_users": ["U1"],
                "first_seen": t_sel,
                "last_seen": t_sel,
                "reply_observed_at": t_obs,
            },
        },
        record_outbox=False,
    )
    mv = repo._conn.execute(  # noqa: SLF001
        """
        SELECT last_seen FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, sha),
    ).fetchone()
    assert mv["last_seen"] == t_sel
    thr = repo._conn.execute(  # noqa: SLF001
        """
        SELECT observed_at FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source LIKE '%historical%'
        """,
        ("C09J9G50PSQ", ts),
    ).fetchone()
    assert thr["observed_at"] == t_obs
    repo.close()


def test_copilot_r15_body_only_suppresses_reply_observation_export(
    tmp_path: Path,
) -> None:
    """Body-only export must not invent reply_observed_at for a carried pair (R15 #4)."""
    import json

    repo = SqliteRepository(tmp_path / "r15-body-only.db")
    _setup(repo)
    ts = "100.000001"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    lr = "150.000001"
    obs1 = _msg(
        "C09J9G50PSQ",
        ts,
        "A",
        thread_ts=ts,
        reply_count=1,
        latest_reply=lr,
        reply_users=["U1"],
    )
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha = obs1.content_sha256
    repo.ingest_observation(
        obs1,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    # Rival so a later body-only restamp of A salts and re-exports.
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    before_n = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
            """,
            (f"C09J9G50PSQ|{ts}|{sha}",),
        ).fetchone()["c"]
    )
    obs_body = _msg("C09J9G50PSQ", ts, "A", thread_ts=ts)
    assert obs_body.content_sha256 == sha
    repo.ingest_observation(
        obs_body,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s3",
        seen_at=t3,
        hlc="3-0-dev1",
    )
    tip = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha}",),
        ).fetchone()["payload_json"]
    )
    after_n = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
            """,
            (f"C09J9G50PSQ|{ts}|{sha}",),
        ).fetchone()["c"]
    )
    # With rivals, body-only may salt a selection advance (R20 #2) but must
    # preserve tip reply_observed_at — never invent t3 reply evidence (R19 #5).
    assert after_n == before_n + 1
    assert tip.get("reply_count") == 1
    assert tip.get("latest_reply") == lr
    assert tip.get("reply_observed_at") == t1
    assert tip.get("last_seen") == t3
    # Dated tip records at t1; body-only restamp must not invent t3 evidence.
    peer = SqliteRepository(tmp_path / "r15-body-only-peer.db")
    _setup(peer)
    apply_change_row(
        peer,
        {
            "device_id": "dev1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "1-0-dev1",
            "payload": tip,
        },
        record_outbox=False,
    )
    rows = peer._conn.execute(  # noqa: SLF001
        """
        SELECT observed_at FROM thread_observations
        WHERE channel_id=? AND thread_ts=?
          AND source NOT LIKE 'derived.%'
        """,
        ("C09J9G50PSQ", ts),
    ).fetchall()
    assert [str(r["observed_at"]) for r in rows] == [t1]
    assert t3 not in {str(r["observed_at"]) for r in rows}
    peer.close()
    repo.close()


def test_copilot_r15_coverage_uses_reply_observed_at(
    tmp_path: Path,
) -> None:
    """Fast-path coverage must check reply_observed_at, not selection wm (R15 #5)."""
    from slack_cache_mcp.sync.apply import _needs_dated_thread_observation

    repo = SqliteRepository(tmp_path / "r15-coverage.db")
    _setup(repo)
    ts = "100.000001"
    t_sel = "2026-12-01T01:00:00.000000Z"
    t_obs = "2026-12-01T03:00:00.000000Z"
    lr = "150.000001"
    # Local only covers the selection watermark, not the later observation time.
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=ts,
        seen_at=t_sel,
        reply_count=1,
        latest_reply=lr,
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="1-0-dev1",
    )
    payload = {
        "channel_id": "C09J9G50PSQ",
        "ts": ts,
        "thread_ts": ts,
        "reply_count": 1,
        "latest_reply": lr,
        "source": "idb.leveldb.historical",
        "last_seen": t_sel,
        "reply_observed_at": t_obs,
    }
    assert _needs_dated_thread_observation(repo, payload) is True
    assert (
        _needs_dated_thread_observation(
            repo,
            {**payload, "selection_watermark_only": True},
        )
        is False
    )
    # Extend the run so reply_observed_at is covered (bypass lag guards).
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE thread_observations
        SET last_seen=?
        WHERE channel_id=? AND thread_ts=? AND source=?
        """,
        (t_obs, "C09J9G50PSQ", ts, "idb.leveldb.historical"),
    )
    repo._conn.commit()  # noqa: SLF001
    assert _needs_dated_thread_observation(repo, payload) is False
    repo.close()


def test_copilot_r16_peer_device_uses_iso_created_at(tmp_path: Path) -> None:
    """Peer device rows must use ISO-8601 created_at, not sqlite datetime('now') (R16)."""
    repo = SqliteRepository(tmp_path / "r16-peer-iso.db")
    _setup(repo)
    ts = "100.000001"
    obs = _msg("C09J9G50PSQ", ts, "hello")
    sha = obs.content_sha256
    apply_change_row(
        repo,
        {
            "device_id": "peer-iso-1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "1-0-peer-iso-1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "workspace_key": "T09J9G50P00",
                "content_sha256": sha,
                "text": "hello",
                "search_text": "hello",
                "raw": dict(obs.raw),
                "source": "redux.messages",
                "source_rank": 80,
                "is_partial": False,
                "is_deletion": False,
                "user_id": "U1",
                "first_seen": "2026-12-01T01:00:00.000000Z",
                "last_seen": "2026-12-01T01:00:00.000000Z",
            },
        },
        record_outbox=False,
    )
    row = repo._conn.execute(  # noqa: SLF001
        "SELECT created_at FROM devices WHERE device_id=?",
        ("peer-iso-1",),
    ).fetchone()
    assert row is not None
    created = str(row["created_at"])
    assert "T" in created
    assert created.endswith("Z")
    assert " " not in created.split("T")[0]
    repo.close()


def test_copilot_r17_users_only_omits_stored_reply_pair(tmp_path: Path) -> None:
    """Users-only export must not re-emit the stored count/tip as fresh evidence (R17 #2)."""
    import json

    repo = SqliteRepository(tmp_path / "r17-users-only.db")
    _setup(repo)
    ts = "100.000001"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    lr = "150.000001"
    obs1 = _msg(
        "C09J9G50PSQ",
        ts,
        "A",
        thread_ts=ts,
        reply_count=1,
        latest_reply=lr,
        reply_users=["U1"],
    )
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha = obs1.content_sha256
    repo.ingest_observation(
        obs1,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    obs_users = _msg(
        "C09J9G50PSQ",
        ts,
        "A",
        thread_ts=ts,
        reply_users=["U1", "U2"],
    )
    assert obs_users.content_sha256 == sha
    repo.ingest_observation(
        obs_users,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s3",
        seen_at=t3,
        hlc="3-0-dev1",
    )
    tip = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha}",),
        ).fetchone()["payload_json"]
    )
    assert tip.get("reply_users") == ["U1", "U2"]
    assert tip.get("reply_count") is None
    assert tip.get("latest_reply") is None
    repo.close()


def test_copilot_r17_skip_thread_obs_suppresses_reply_observed_at(
    tmp_path: Path,
) -> None:
    """record_thread_observations=False must export empty reply_observed_at (R17 #3)."""
    import json

    repo = SqliteRepository(tmp_path / "r17-skip-obs.db")
    _setup(repo)
    ts = "100.000001"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    lr = "150.000001"
    obs1 = _msg(
        "C09J9G50PSQ",
        ts,
        "A",
        thread_ts=ts,
        reply_count=1,
        latest_reply=lr,
        reply_users=["U1"],
    )
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha = obs1.content_sha256
    repo.ingest_observation(
        obs1,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    before_n = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
            """,
            (f"C09J9G50PSQ|{ts}|{sha}",),
        ).fetchone()["c"]
    )
    obs_skip = _msg(
        "C09J9G50PSQ",
        ts,
        "A",
        thread_ts=ts,
        reply_count=2,
        latest_reply="200.000001",
        reply_users=["U1", "U2"],
    )
    assert obs_skip.content_sha256 == sha
    repo.ingest_observation(
        obs_skip,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s3",
        seen_at=t3,
        hlc="3-0-dev1",
        record_thread_observations=False,
    )
    # Presence-only must not overwrite reply meta or salt a new tip (R19 #2/#5).
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, sha),
    ).fetchone()
    assert int(row["reply_count"]) == 1
    assert row["latest_reply"] == lr
    after_n = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
            """,
            (f"C09J9G50PSQ|{ts}|{sha}",),
        ).fetchone()["c"]
    )
    assert after_n == before_n
    tip = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=? AND device_id='dev1'
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha}",),
        ).fetchone()["payload_json"]
    )
    assert tip.get("reply_count") == 1
    repo.close()


def test_copilot_r17_live_correction_not_suppressed_by_hist_mv(
    tmp_path: Path,
) -> None:
    """Fast-path must use live selection wm, not harvest-inflated MV.last_seen (R17 #4)."""
    from slack_cache_mcp.sync.apply import _local_version_matches

    repo = SqliteRepository(tmp_path / "r17-live-fast.db")
    _setup(repo)
    ts = "1795443569.208079"
    t_live = "2026-12-01T01:00:00.000000Z"
    t_hist = "2026-12-08T16:28:46.000001Z"
    t_peer = "2026-12-01T02:00:00.000000Z"
    obs = _msg("C09J9G50PSQ", ts, "A", source="redux.messages")
    sha = obs.content_sha256
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t_live,
        hlc="1-0-dev1",
    )
    # Hist sightings no longer inflate MV (R18 #3); seed an inflated row to
    # prove the fast-path still prefers live_selection over harvest MV.
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "sighting",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}|peer1|idb.leveldb.historical",
            "op": "upsert",
            "hlc": "2-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha,
                "device_id": "peer1",
                "source": "idb.leveldb.historical",
                "first_seen": t_hist,
                "last_seen": t_hist,
                "snapshot_id": "sync",
                "state_sha256": "sync",
            },
        },
        record_outbox=False,
    )
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE message_versions SET last_seen=?
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        (t_hist, "C09J9G50PSQ", ts, sha),
    )
    repo._conn.commit()  # noqa: SLF001
    mv_ls = repo._conn.execute(  # noqa: SLF001
        """
        SELECT last_seen FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, sha),
    ).fetchone()["last_seen"]
    assert mv_ls == t_hist
    assert repo.live_selection_last_seen("C09J9G50PSQ", ts, sha) == t_live
    # Live peer watermark between live and hist must still force apply.
    payload = {
        "channel_id": "C09J9G50PSQ",
        "ts": ts,
        "content_sha256": sha,
        "text": "A",
        "search_text": "A",
        "raw": dict(obs.raw),
        "source": "redux.messages",
        "source_rank": 80,
        "is_partial": False,
        "is_deletion": False,
        "first_seen": t_live,
        "last_seen": t_peer,
    }
    assert _local_version_matches(repo, payload) is False
    repo.close()


def test_copilot_r18_presence_only_does_not_salt_rival_watermark(
    tmp_path: Path,
) -> None:
    """Known-generation presence restamps must not salt rival tips (R18 #1)."""
    import json

    repo = SqliteRepository(tmp_path / "r18-presence.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_b = obs_b.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    before = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key=?
            """,
            (f"C09J9G50PSQ|{ts}|{sha_b}",),
        ).fetchone()["c"]
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s3",
        seen_at=t3,
        hlc="3-0-dev1",
        record_thread_observations=False,
    )
    after = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key=?
            """,
            (f"C09J9G50PSQ|{ts}|{sha_b}",),
        ).fetchone()["c"]
    )
    assert after == before
    tip = json.loads(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT payload_json FROM change_log
            WHERE entity='message_version' AND entity_key=?
            ORDER BY seq DESC LIMIT 1
            """,
            (f"C09J9G50PSQ|{ts}|{sha_b}",),
        ).fetchone()["payload_json"]
    )
    assert tip.get("last_seen") == t2
    repo.close()


def test_copilot_r18_historical_ababa_exports_final_a(tmp_path: Path) -> None:
    """Historical A→B→A→B→A must export the final A when tip is B (R18 #2)."""
    repo = SqliteRepository(tmp_path / "r18-ababa.db")
    _setup(repo)
    key = "C09J9G50PSQ|1.0|sha"
    base = {
        "channel_id": "C09J9G50PSQ",
        "ts": "1.0",
        "content_sha256": "sha",
        "text": "x",
        "raw": {"text": "x"},
        "source_rank": 80,
        "source": "idb.leveldb.historical",
        "first_seen": "2026-12-01T00:00:00.000000Z",
    }
    a = {
        **base,
        "reply_count": 3,
        "latest_reply": "10.0",
        "last_seen": "2026-12-01T01:00:00.000000Z",
    }
    b = {
        **base,
        "reply_count": 4,
        "latest_reply": "20.0",
        "last_seen": "2026-12-01T02:00:00.000000Z",
    }
    for i, payload in enumerate(
        [
            a,
            b,
            {**a, "last_seen": "2026-12-01T03:00:00.000000Z"},
            {**b, "last_seen": "2026-12-01T04:00:00.000000Z"},
            {**a, "last_seen": "2026-12-01T05:00:00.000000Z"},
        ],
        start=1,
    ):
        assert (
            repo.append_entity_change(
                hlc=f"{i}-0-dev1",
                device_id="dev1",
                entity="message_version",
                entity_key=key,
                payload=payload,
                commit=True,
            )
            is True
        ), f"step {i} should export"
    n = repo._conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS c FROM change_log WHERE entity_key=?", (key,)
    ).fetchone()["c"]
    assert int(n) == 5
    # Idle replay of tip A stays suppressed.
    assert (
        repo.append_entity_change(
            hlc="6-0-dev1",
            device_id="dev1",
            entity="message_version",
            entity_key=key,
            payload={**a, "last_seen": "2026-12-08T16:28:46.000001Z"},
            commit=True,
        )
        is False
    )
    repo.close()


def test_copilot_r18_hist_sighting_does_not_clobber_live_correction(
    tmp_path: Path,
) -> None:
    """Historical sighting must not inflate MV over a live correction (R18 #3)."""
    repo = SqliteRepository(tmp_path / "r18-hist-live.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    obs = _msg("C09J9G50PSQ", ts, "A", source="redux.messages")
    sha = obs.content_sha256
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    # Live correction advances selection to t2.
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "2-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha,
                "text": "A",
                "search_text": "A",
                "raw": dict(obs.raw),
                "source": "redux.messages",
                "source_rank": 80,
                "is_partial": False,
                "is_deletion": False,
                "first_seen": t1,
                "last_seen": t2,
            },
        },
        record_outbox=False,
    )
    # Later historical sighting must not clobber t2.
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "sighting",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}|peer1|idb.leveldb.historical",
            "op": "upsert",
            "hlc": "3-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha,
                "device_id": "peer1",
                "source": "idb.leveldb.historical",
                "first_seen": t3,
                "last_seen": t3,
                "snapshot_id": "sync",
                "state_sha256": "sync",
            },
        },
        record_outbox=False,
    )
    mv_ls = repo._conn.execute(  # noqa: SLF001
        """
        SELECT last_seen FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, sha),
    ).fetchone()["last_seen"]
    assert mv_ls == t2
    repo.close()


def test_copilot_r18_cleanup_drops_orphaned_reported_count(
    tmp_path: Path,
) -> None:
    """Cleanup must not retain a count whose only observation was deleted (R18 #4)."""
    repo = SqliteRepository(tmp_path / "r18-cleanup.db")
    _setup(repo)
    tts = "100.000001"
    tip = "150.000001"
    # Three captured replies, previously reported 5 from a now-deleted obs.
    for i in range(3):
        rts = f"1{i}0.000001"
        repo.ingest_observation(
            _msg(
                "C09J9G50PSQ",
                rts,
                f"r{i}",
                thread_ts=tts,
            ),
            device_id="dev1",
            snapshot_id="snap1",
            state_sha256=f"s{i}",
            seen_at="2026-12-01T01:00:00.000000Z",
            hlc=f"{i}-0-dev1",
        )
    repo.ingest_observation(
        _msg("C09J9G50PSQ", tts, "parent", thread_ts=tts),
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="sroot",
        seen_at="2026-12-01T00:30:00.000000Z",
        hlc="10-0-dev1",
    )
    # No surviving observations that report 5 — only the stale threads row.
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM thread_observations WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", tts),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE threads SET
          reply_count_reported=5,
          replies_captured=3,
          last_reply_ts=?,
          count_source='observation',
          reply_count_reported_source=?,
          reply_count_observed_at='2026-12-01T00:00:00.000000Z'
        WHERE channel_id=? AND thread_ts=?
        """,
        (
            tip,
            '{"source":"redux.messages","observed_at":"2026-12-01T00:00:00.000000Z"}',
            "C09J9G50PSQ",
            tts,
        ),
    )
    repo._conn.commit()  # noqa: SLF001
    repo._reresolve_thread_reply_meta(  # noqa: SLF001
        "C09J9G50PSQ",
        tts,
        cleanup=True,
        cleared_tips={tip},
    )
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count_reported, count_source, replies_captured FROM threads
        WHERE channel_id=? AND thread_ts=?
        """,
        ("C09J9G50PSQ", tts),
    ).fetchone()
    # Orphaned reported=5 must yield to the captured floor, not stick at 5.
    assert int(row["reply_count_reported"]) == int(row["replies_captured"])
    assert int(row["reply_count_reported"]) < 5
    assert row["count_source"] == "captured_floor"
    repo.close()


def test_copilot_r18_undated_pair_does_not_overwrite_reply_meta(
    tmp_path: Path,
) -> None:
    """record_thread=False must not replace newer local reply evidence (R18 #5)."""
    import json

    repo = SqliteRepository(tmp_path / "r18-undated.db")
    _setup(repo)
    ts = "100.000001"
    t1 = "2026-12-01T01:00:00.000000Z"
    lr_new = "200.000001"
    lr_old = "150.000001"
    obs = _msg(
        "C09J9G50PSQ",
        ts,
        "parent",
        thread_ts=ts,
        reply_count=2,
        latest_reply=lr_new,
        reply_users=["U1", "U2"],
    )
    sha = obs.content_sha256
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    applied, _ = apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "2-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "workspace_key": "T09J9G50P00",
                "content_sha256": sha,
                "text": "parent",
                "search_text": "parent",
                "raw": dict(obs.raw),
                "source": "redux.messages",
                "source_rank": 80,
                "is_partial": False,
                "is_deletion": False,
                "user_id": "U1",
                "thread_ts": ts,
                "reply_count": 1,
                "latest_reply": lr_old,
                "reply_users": ["U1"],
                "first_seen": t1,
                "last_seen": t1,
                "reply_observed_at": "",
            },
        },
        record_outbox=False,
    )
    assert applied is True
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply, raw_json FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, sha),
    ).fetchone()
    assert int(row["reply_count"]) == 2
    assert row["latest_reply"] == lr_new
    assert json.loads(row["raw_json"]).get("reply_users") == ["U1", "U2"]
    repo.close()


def test_copilot_r18_empty_reply_obs_at_not_treated_as_dated(
    tmp_path: Path,
) -> None:
    """Explicit reply_observed_at='' must not fall back to selection wm (R18 #6)."""
    from slack_cache_mcp.sync.apply import _needs_dated_thread_observation

    repo = SqliteRepository(tmp_path / "r18-empty-obs.db")
    _setup(repo)
    ts = "100.000001"
    obs = _msg(
        "C09J9G50PSQ",
        ts,
        "parent",
        thread_ts=ts,
        reply_count=1,
        latest_reply="150.000001",
    )
    sha = obs.content_sha256
    payload = {
        "channel_id": "C09J9G50PSQ",
        "ts": ts,
        "thread_ts": ts,
        "content_sha256": sha,
        "reply_count": 1,
        "latest_reply": "150.000001",
        "source": "redux.messages",
        "first_seen": "2026-12-01T01:00:00.000000Z",
        "last_seen": "2026-12-01T02:00:00.000000Z",
        "reply_observed_at": "",
    }
    assert _needs_dated_thread_observation(repo, payload) is False
    repo.close()


def test_copilot_r18_dated_upgrade_after_empty_reply_obs_salts(
    tmp_path: Path,
) -> None:
    """Empty then dated reply_observed_at must mint a distinct outbox fact (R18 #7)."""
    repo = SqliteRepository(tmp_path / "r18-obs-bit.db")
    _setup(repo)
    key = "C09J9G50PSQ|1.0|sha"
    base = {
        "channel_id": "C09J9G50PSQ",
        "ts": "1.0",
        "content_sha256": "sha",
        "text": "x",
        "raw": {"text": "x"},
        "source_rank": 80,
        "source": "redux.messages",
        "reply_count": 1,
        "latest_reply": "10.0",
        "reply_users": ["U1"],
        "first_seen": "2026-12-01T00:00:00.000000Z",
        "last_seen": "2026-12-01T01:00:00.000000Z",
    }
    assert repo.append_entity_change(
        hlc="1-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload={**base, "reply_observed_at": ""},
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="2-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload={**base, "reply_observed_at": "2026-12-01T02:00:00.000000Z"},
        commit=True,
    )
    n = repo._conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS c FROM change_log WHERE entity_key=?", (key,)
    ).fetchone()["c"]
    assert int(n) == 2
    # Dated → empty must not salt an eligibility downgrade (R19 #5).
    assert (
        repo.append_entity_change(
            hlc="3-0-dev1",
            device_id="dev1",
            entity="message_version",
            entity_key=key,
            payload={**base, "reply_observed_at": ""},
            commit=True,
        )
        is False
    )
    repo.close()


def test_copilot_r19_presence_preserves_reply_meta(tmp_path: Path) -> None:
    """Presence-only must not overwrite a newer stored reply pair (R19 #2)."""
    repo = SqliteRepository(tmp_path / "r19-presence-meta.db")
    _setup(repo)
    ts = "100.000001"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    lr = "200.000001"
    obs = _msg(
        "C09J9G50PSQ",
        ts,
        "parent",
        thread_ts=ts,
        reply_count=2,
        latest_reply=lr,
        reply_users=["U1", "U2"],
    )
    sha = obs.content_sha256
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    stale = _msg(
        "C09J9G50PSQ",
        ts,
        "parent",
        thread_ts=ts,
        reply_count=1,
        latest_reply="150.000001",
        reply_users=["U1"],
    )
    assert stale.content_sha256 == sha
    repo.ingest_observation(
        stale,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
        record_thread_observations=False,
    )
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply, raw_json FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, sha),
    ).fetchone()
    assert int(row["reply_count"]) == 2
    assert row["latest_reply"] == lr
    import json

    assert json.loads(row["raw_json"]).get("reply_users") == ["U1", "U2"]
    repo.close()


def test_copilot_r19_presence_advances_sighting_not_version_outbox(
    tmp_path: Path,
) -> None:
    """Presence restamp updates snapshot provenance without salting tips (R19 #4 / R20 #3)."""
    repo = SqliteRepository(tmp_path / "r19-sighting.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_b = obs_b.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t1,
        hlc="2-0-dev1",
    )
    before = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key=?
            """,
            (f"C09J9G50PSQ|{ts}|{sha_b}",),
        ).fetchone()["c"]
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap2",
        state_sha256="s3",
        seen_at=t2,
        hlc="3-0-dev1",
        record_thread_observations=False,
    )
    after = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key=?
            """,
            (f"C09J9G50PSQ|{ts}|{sha_b}",),
        ).fetchone()["c"]
    )
    assert after == before
    sight = repo._conn.execute(  # noqa: SLF001
        """
        SELECT last_seen, last_snapshot_id FROM message_sightings
        WHERE channel_id=? AND ts=? AND content_sha256=? AND device_id='dev1'
        """,
        ("C09J9G50PSQ", ts, sha_b),
    ).fetchone()
    # Selection watermark stays frozen; snapshot provenance advances (R20 #3).
    assert sight["last_seen"] == t1
    assert sight["last_snapshot_id"] == "snap2"
    assert repo.live_selection_last_seen("C09J9G50PSQ", ts, sha_b) == t1
    mv_ls = repo._conn.execute(  # noqa: SLF001
        """
        SELECT last_seen FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, sha_b),
    ).fetchone()["last_seen"]
    assert mv_ls == t1
    repo.close()


def test_copilot_r19_empty_reply_obs_still_records_captured_reply(
    tmp_path: Path,
) -> None:
    """reply_observed_at='' must still bookkeep captured replies (R19 #6)."""
    repo = SqliteRepository(tmp_path / "r19-captured.db")
    _setup(repo)
    parent = "100.000001"
    reply_ts = "100.000002"
    t1 = "2026-12-01T01:00:00.000000Z"
    obs = _msg("C09J9G50PSQ", reply_ts, "reply", thread_ts=parent)
    sha = obs.content_sha256
    applied, _ = apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{reply_ts}|{sha}",
            "op": "upsert",
            "hlc": "1-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": reply_ts,
                "workspace_key": "T09J9G50P00",
                "content_sha256": sha,
                "text": "reply",
                "search_text": "reply",
                "raw": dict(obs.raw),
                "source": "redux.messages",
                "source_rank": 80,
                "is_partial": False,
                "is_deletion": False,
                "user_id": "U1",
                "thread_ts": parent,
                "first_seen": t1,
                "last_seen": t1,
                "reply_observed_at": "",
            },
        },
        record_outbox=False,
    )
    assert applied is True
    thr = repo._conn.execute(  # noqa: SLF001
        "SELECT 1 FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", parent),
    ).fetchone()
    assert thr is not None
    obs_row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT 1 FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='derived.captured_reply'
        """,
        ("C09J9G50PSQ", parent),
    ).fetchone()
    assert obs_row is not None
    repo.close()


def test_copilot_r19_fold_presence_freezes_filed_target(tmp_path: Path) -> None:
    """Unfiled→filed fold under presence-only must freeze the survivor (R19 #3)."""
    from slack_cache_mcp.domain.models import MessageObservation
    from slack_cache_mcp.ingest.hashing import content_sha256

    repo = SqliteRepository(tmp_path / "r19-fold.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    # Filed version first.
    filed_raw = {
        "ts": ts,
        "user": "U1",
        "text": "hello",
        "type": "message",
        "files": [{"id": "F1"}],
    }
    filed = MessageObservation(
        channel_id="C09J9G50PSQ",
        ts=ts,
        workspace_key="T09J9G50P00",
        user_id="U1",
        thread_ts=None,
        subtype=None,
        text="hello",
        search_text="hello",
        content_sha256=content_sha256(filed_raw),
        edited_ts=None,
        is_deletion=False,
        is_partial=False,
        source="redux.messages",
        source_rank=80,
        raw=filed_raw,
        reply_count=None,
        latest_reply=None,
        reply_users=[],
        file_ids=["F1"],
    )
    repo.ingest_observation(
        filed,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    unfiled_raw = {"ts": ts, "user": "U1", "text": "hello", "type": "message"}
    unfiled = MessageObservation(
        channel_id="C09J9G50PSQ",
        ts=ts,
        workspace_key="T09J9G50P00",
        user_id="U1",
        thread_ts=None,
        subtype=None,
        text="hello",
        search_text="hello",
        content_sha256=content_sha256(unfiled_raw),
        edited_ts=None,
        is_deletion=False,
        is_partial=False,
        source="redux.messages",
        source_rank=80,
        raw=unfiled_raw,
        reply_count=None,
        latest_reply=None,
        reply_users=[],
        file_ids=[],
    )
    assert unfiled.content_sha256 != filed.content_sha256
    before = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key=?
            """,
            (f"C09J9G50PSQ|{ts}|{filed.content_sha256}",),
        ).fetchone()["c"]
    )
    repo.ingest_observation(
        unfiled,
        device_id="dev1",
        snapshot_id="snap2",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
        record_thread_observations=False,
    )
    after = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key=?
            """,
            (f"C09J9G50PSQ|{ts}|{filed.content_sha256}",),
        ).fetchone()["c"]
    )
    assert after == before
    mv_ls = repo._conn.execute(  # noqa: SLF001
        """
        SELECT last_seen FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, filed.content_sha256),
    ).fetchone()["last_seen"]
    assert mv_ls == t1
    repo.close()


def test_copilot_r20_eligibility_preserve_allows_selection_salt(
    tmp_path: Path,
) -> None:
    """Dated tip + body-only watermark advance must still salt with rivals (R20 #2)."""
    repo = SqliteRepository(tmp_path / "r20-elig-salt.db")
    _setup(repo)
    key = "C09J9G50PSQ|1.0|sha"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    base = {
        "channel_id": "C09J9G50PSQ",
        "ts": "1.0",
        "content_sha256": "sha",
        "text": "A",
        "raw": {"text": "A"},
        "source_rank": 80,
        "source": "redux.messages",
        "reply_count": 1,
        "latest_reply": "10.0",
        "first_seen": t1,
    }
    # Seed rival so watermark advances salt.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO message_versions(
          channel_id, ts, content_sha256, edited_ts, is_deletion, is_partial,
          source_rank, user_id, thread_ts, subtype, text, search_text, raw_json,
          reply_count, latest_reply, first_seen, last_seen, ingested_at
        ) VALUES (
          'C09J9G50PSQ', '1.0', 'sha', NULL, 0, 0, 80, 'U1', NULL, NULL,
          'A', 'A', '{}', 1, '10.0', ?, ?, ?
        )
        """,
        (t1, t1, t1),
    )
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO message_versions(
          channel_id, ts, content_sha256, edited_ts, is_deletion, is_partial,
          source_rank, user_id, thread_ts, subtype, text, search_text, raw_json,
          reply_count, latest_reply, first_seen, last_seen, ingested_at
        ) VALUES (
          'C09J9G50PSQ', '1.0', 'shaB', NULL, 0, 0, 80, 'U1', NULL, NULL,
          'B', 'B', '{}', NULL, NULL, ?, ?, ?
        )
        """,
        (t2, t2, t2),
    )
    repo._conn.commit()  # noqa: SLF001
    assert repo.append_entity_change(
        hlc="1-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload={**base, "last_seen": t1, "reply_observed_at": t1},
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="2-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload={
            **base,
            "last_seen": t3,
            "reply_observed_at": "",
            "selection_watermark_only": True,
        },
        commit=True,
    )
    n = repo._conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS c FROM change_log WHERE entity_key=?", (key,)
    ).fetchone()["c"]
    assert int(n) == 2
    tip = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity_key=? ORDER BY seq DESC LIMIT 1
        """,
        (key,),
    ).fetchone()
    import json

    payload = json.loads(tip["payload_json"])
    assert payload.get("last_seen") == t3
    assert payload.get("reply_observed_at") == t1
    repo.close()


def test_copilot_r20_presence_exports_rank_upgrade(tmp_path: Path) -> None:
    """Presence-only must still export source_rank upgrades (R20 #5)."""
    from dataclasses import replace

    repo = SqliteRepository(tmp_path / "r20-rank.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    obs_low = replace(_msg("C09J9G50PSQ", ts, "A", source="idb.leveldb"), source_rank=80)
    sha = obs_low.content_sha256
    repo.ingest_observation(
        obs_low,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    before = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key=?
            """,
            (f"C09J9G50PSQ|{ts}|{sha}",),
        ).fetchone()["c"]
    )
    obs_hi = replace(
        _msg("C09J9G50PSQ", ts, "A", source="redux.messages"),
        source_rank=100,
    )
    assert obs_hi.content_sha256 == sha
    repo.ingest_observation(
        obs_hi,
        device_id="dev1",
        snapshot_id="snap2",
        state_sha256="s2",
        seen_at=t1,
        hlc="2-0-dev1",
        record_thread_observations=False,
    )
    after = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key=?
            """,
            (f"C09J9G50PSQ|{ts}|{sha}",),
        ).fetchone()["c"]
    )
    assert after == before + 1
    rank = repo._conn.execute(  # noqa: SLF001
        """
        SELECT source_rank FROM message_versions
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        ("C09J9G50PSQ", ts, sha),
    ).fetchone()["source_rank"]
    assert int(rank) == 100
    repo.close()


def test_copilot_r20_corrective_uses_local_hlc(tmp_path: Path) -> None:
    """Peer-triggered correctives must use a local-authored HLC (R20 #6)."""
    from slack_cache_mcp.ingest.hlc import parse_hlc

    repo = SqliteRepository(tmp_path / "r20-hlc.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A")
    obs_b = _msg("C09J9G50PSQ", ts, "B")
    sha_a = obs_a.content_sha256
    sha_b = obs_b.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t3,
        hlc="1000-0-dev1",
    )
    peer_hlc = "2000-0-peer1"
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha_b}",
            "op": "upsert",
            "hlc": peer_hlc,
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha_b,
                "text": "B",
                "search_text": "B",
                "raw": dict(obs_b.raw),
                "source": "redux.messages",
                "source_rank": 80,
                "is_partial": False,
                "is_deletion": False,
                "first_seen": t1,
                "last_seen": t1,
            },
        },
        record_outbox=False,
    )
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT hlc, payload_json FROM change_log
        WHERE device_id='dev1' AND entity='message_version'
          AND entity_key=?
        ORDER BY seq DESC LIMIT 1
        """,
        (f"C09J9G50PSQ|{ts}|{sha_a}",),
    ).fetchone()
    assert row is not None
    _wall, _ctr, device = parse_hlc(str(row["hlc"]))
    assert device == "dev1"
    assert str(row["hlc"]) != peer_hlc
    repo.close()


def test_copilot_r20_subscription_without_thread_ts(
    tmp_path: Path,
) -> None:
    """Empty reply_obs_at must still apply raw.subscribed on roots (R20 #10)."""
    repo = SqliteRepository(tmp_path / "r20-sub.db")
    _setup(repo)
    ts = "100.000001"
    t1 = "2026-12-01T01:00:00.000000Z"
    obs = _msg("C09J9G50PSQ", ts, "root", raw_extra={"subscribed": True})
    sha = obs.content_sha256
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}",
            "op": "upsert",
            "hlc": "1-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "workspace_key": "T09J9G50P00",
                "content_sha256": sha,
                "text": "root",
                "search_text": "root",
                "raw": dict(obs.raw),
                "source": "redux.messages",
                "source_rank": 80,
                "is_partial": False,
                "is_deletion": False,
                "user_id": "U1",
                "first_seen": t1,
                "last_seen": t1,
                "reply_observed_at": "",
            },
        },
        record_outbox=False,
    )
    thr = repo._conn.execute(  # noqa: SLF001
        "SELECT subscribed FROM threads WHERE channel_id=? AND thread_ts=?",
        ("C09J9G50PSQ", ts),
    ).fetchone()
    assert thr is not None
    assert int(thr["subscribed"] or 0) == 1
    repo.close()


def test_copilot_r20_sighting_watermark_stays_volatile(tmp_path: Path) -> None:
    """Sighting last_seen stays out of outbox identity (R1-11 / R20 #11 decline)."""
    repo = SqliteRepository(tmp_path / "r20-sight.db")
    _setup(repo)
    key = "C09J9G50PSQ|1.0|sha|dev1|redux.messages"
    base = {
        "channel_id": "C09J9G50PSQ",
        "ts": "1.0",
        "content_sha256": "sha",
        "device_id": "dev1",
        "source": "redux.messages",
        "first_seen": "2026-12-01T01:00:00.000000Z",
        "snapshot_id": "snap1",
        "state_sha256": "s1",
    }
    assert repo.append_entity_change(
        hlc="1-0-dev1",
        device_id="dev1",
        entity="sighting",
        entity_key=key,
        payload={**base, "last_seen": "2026-12-01T01:00:00.000000Z"},
        commit=True,
    )
    # Idle same-watermark and later advances both collide — P1-2.
    assert (
        repo.append_entity_change(
            hlc="2-0-dev1",
            device_id="dev1",
            entity="sighting",
            entity_key=key,
            payload={**base, "last_seen": "2026-12-01T01:00:00.000000Z"},
            commit=True,
        )
        is False
    )
    assert (
        repo.append_entity_change(
            hlc="3-0-dev1",
            device_id="dev1",
            entity="sighting",
            entity_key=key,
            payload={**base, "last_seen": "2026-12-01T02:00:00.000000Z"},
            commit=True,
        )
        is False
    )
    n = repo._conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS c FROM change_log WHERE entity_key=?", (key,)
    ).fetchone()["c"]
    assert int(n) == 1
    repo.close()


def test_copilot_r20_hist_stamp_stays_untrusted_after_reharvest(
    tmp_path: Path,
) -> None:
    """Prior hist-inflated MV must not regain trust when hist max moves (R20 #4)."""
    repo = SqliteRepository(tmp_path / "r20-hist-trust.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    t4 = "2026-12-01T04:00:00.000000Z"
    obs = _msg("C09J9G50PSQ", ts, "A", source="redux.messages")
    sha = obs.content_sha256
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "sighting",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}|peer1|idb.leveldb.historical",
            "op": "upsert",
            "hlc": "2-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha,
                "device_id": "peer1",
                "source": "idb.leveldb.historical",
                "first_seen": t3,
                "last_seen": t3,
                "snapshot_id": "sync",
                "state_sha256": "sync",
            },
        },
        record_outbox=False,
    )
    # Simulate pre-fix inflated MV at t3.
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE message_versions SET last_seen=?
        WHERE channel_id=? AND ts=? AND content_sha256=?
        """,
        (t3, "C09J9G50PSQ", ts, sha),
    )
    repo._conn.commit()  # noqa: SLF001
    # Later hist max moves to t4 — t3 must stay untrusted.
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "sighting",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha}|peer1|idb.leveldb.historical2",
            "op": "upsert",
            "hlc": "3-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha,
                "device_id": "peer1",
                "source": "idb.leveldb.historical",
                "first_seen": t4,
                "last_seen": t4,
                "snapshot_id": "sync",
                "state_sha256": "sync",
            },
        },
        record_outbox=False,
    )
    assert repo.live_selection_last_seen("C09J9G50PSQ", ts, sha) == t1
    repo.close()


def test_copilot_r21_peer_live_watermark_trusted_with_hist(
    tmp_path: Path,
) -> None:
    """Non-historical peer MV advance must beat hist rows in selection (R21 #1)."""
    repo = SqliteRepository(tmp_path / "r21-peer-live.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A", source="redux.messages")
    obs_b = _msg("C09J9G50PSQ", ts, "B", source="redux.messages")
    sha_a = obs_a.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "sighting",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha_a}|peer1|idb.leveldb.historical",
            "op": "upsert",
            "hlc": "3-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha_a,
                "device_id": "peer1",
                "source": "idb.leveldb.historical",
                "first_seen": t1,
                "last_seen": t1,
                "snapshot_id": "sync",
                "state_sha256": "sync",
            },
        },
        record_outbox=False,
    )
    apply_change_row(
        repo,
        {
            "device_id": "peer1",
            "entity": "message_version",
            "entity_key": f"C09J9G50PSQ|{ts}|{sha_a}",
            "op": "upsert",
            "hlc": "4-0-peer1",
            "payload": {
                "channel_id": "C09J9G50PSQ",
                "ts": ts,
                "content_sha256": sha_a,
                "text": "A",
                "raw": obs_a.raw,
                "source": "redux.messages",
                "source_rank": 100,
                "first_seen": t1,
                "last_seen": t3,
                "reply_observed_at": "",
            },
        },
        record_outbox=False,
    )
    assert repo.live_selection_last_seen("C09J9G50PSQ", ts, sha_a) == t3
    repo.close()


def test_copilot_r21_presence_new_source_seeds_trusted_bounds(
    tmp_path: Path,
) -> None:
    """Presence-only new device/source must not invent a fresh selection stamp (R21 #2)."""
    repo = SqliteRepository(tmp_path / "r21-presence-seed.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    t3 = "2026-12-01T03:00:00.000000Z"
    obs_a = _msg("C09J9G50PSQ", ts, "A", source="redux.messages")
    obs_b = _msg("C09J9G50PSQ", ts, "B", source="redux.messages")
    sha_a = obs_a.content_sha256
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    repo.ingest_observation(
        obs_a,
        device_id="dev2",
        snapshot_id="snap3",
        state_sha256="s3",
        seen_at=t3,
        hlc="3-0-dev2",
        record_thread_observations=False,
    )
    sight = repo._conn.execute(  # noqa: SLF001
        """
        SELECT first_seen, last_seen FROM message_sightings
        WHERE channel_id=? AND ts=? AND content_sha256=?
          AND device_id='dev2' AND source='redux.messages'
        """,
        ("C09J9G50PSQ", ts, sha_a),
    ).fetchone()
    assert sight is not None
    assert str(sight["last_seen"]) == t1
    assert str(sight["first_seen"]) == t1
    assert repo.live_selection_last_seen("C09J9G50PSQ", ts, sha_a) == t1
    repo.close()


def test_copilot_r21_presence_fold_preserves_reply_users(
    tmp_path: Path,
) -> None:
    """Unfiled→filed presence fold must keep accepted reply_users (R21 #3)."""
    from dataclasses import replace

    repo = SqliteRepository(tmp_path / "r21-fold-users.db")
    _setup(repo)
    ts = "100.000001"
    t1 = "2026-12-01T01:00:00.000000Z"
    base = _msg(
        "C09J9G50PSQ",
        ts,
        "A",
        thread_ts=ts,
        reply_count=1,
        latest_reply="150.000001",
        reply_users=["U_KEEP"],
    )
    sha_unfiled = base.content_sha256
    repo.ingest_observation(
        base,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    filed_raw = dict(base.raw)
    filed_raw["files"] = [{"id": "F1"}]
    filed = replace(
        base,
        raw=filed_raw,
        content_sha256=content_sha256(filed_raw),
        reply_users=["U_STALE"],
    )
    repo.ingest_observation(
        filed,
        device_id="dev1",
        snapshot_id="snap2",
        state_sha256="s2",
        seen_at=t1,
        hlc="2-0-dev1",
        record_thread_observations=False,
    )
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT raw_json, content_sha256 FROM message_versions
        WHERE channel_id=? AND ts=?
        """,
        ("C09J9G50PSQ", ts),
    ).fetchone()
    import json

    raw = json.loads(row["raw_json"])
    assert raw.get("reply_users") == ["U_KEEP"]
    assert row["content_sha256"] != sha_unfiled
    assert "F1" in {
        f.get("id") for f in raw.get("files") or [] if isinstance(f, dict)
    }
    repo.close()


def test_copilot_r21_presence_exports_file_id_shape(tmp_path: Path) -> None:
    """Presence quality upgrade must detect file_id / file_ids shapes (R21 #4)."""
    from dataclasses import replace

    repo = SqliteRepository(tmp_path / "r21-file-id.db")
    _setup(repo)
    ts = "100.000002"
    t1 = "2026-12-01T01:00:00.000000Z"
    base = _msg("C09J9G50PSQ", ts, "A")
    repo.ingest_observation(
        base,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    before = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key LIKE ?
            """,
            (f"C09J9G50PSQ|{ts}|%",),
        ).fetchone()["c"]
    )
    filed_raw = dict(base.raw)
    filed_raw["file_id"] = "F99"
    filed = replace(base, raw=filed_raw, content_sha256=content_sha256(filed_raw))
    repo.ingest_observation(
        filed,
        device_id="dev1",
        snapshot_id="snap2",
        state_sha256="s2",
        seen_at=t1,
        hlc="2-0-dev1",
        record_thread_observations=False,
    )
    after = int(
        repo._conn.execute(  # noqa: SLF001
            """
            SELECT COUNT(*) AS c FROM change_log
            WHERE entity='message_version' AND entity_key LIKE ?
            """,
            (f"C09J9G50PSQ|{ts}|%",),
        ).fetchone()["c"]
    )
    assert after >= before + 1
    repo.close()


def test_copilot_r21_presence_exports_new_sighting_key(
    tmp_path: Path,
) -> None:
    """Presence skip of version export must still emit a new sighting key (R21 #5)."""
    repo = SqliteRepository(tmp_path / "r21-sight-export.db")
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    obs = _msg("C09J9G50PSQ", ts, "A", source="redux.messages")
    sha = obs.content_sha256
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    key = f"C09J9G50PSQ|{ts}|{sha}|dev2|redux.messages"
    before = int(
        repo._conn.execute(  # noqa: SLF001
            "SELECT COUNT(*) AS c FROM change_log WHERE entity_key=?",
            (key,),
        ).fetchone()["c"]
    )
    repo.ingest_observation(
        obs,
        device_id="dev2",
        snapshot_id="snap2",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev2",
        record_thread_observations=False,
    )
    after = int(
        repo._conn.execute(  # noqa: SLF001
            "SELECT COUNT(*) AS c FROM change_log WHERE entity_key=?",
            (key,),
        ).fetchone()["c"]
    )
    assert after == before + 1
    repo.close()


def test_copilot_r21_coverage_requires_reply_users_match(
    tmp_path: Path,
) -> None:
    """Same count/tip with different reply_users must not fast-path skip (R21 #6)."""
    from slack_cache_mcp.sync.apply import _needs_dated_thread_observation

    repo = SqliteRepository(tmp_path / "r21-users-cover.db")
    _setup(repo)
    ts = "100.000003"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    lr = "150.000001"
    obs_a = _msg(
        "C09J9G50PSQ",
        ts,
        "A",
        thread_ts=ts,
        reply_count=1,
        latest_reply=lr,
        reply_users=["U_A"],
    )
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1b",
        seen_at=t2,
        hlc="1-1-dev1",
    )
    payload_b = {
        "channel_id": "C09J9G50PSQ",
        "ts": ts,
        "thread_ts": ts,
        "source": "redux.messages",
        "reply_count": 1,
        "latest_reply": lr,
        "reply_users": ["U_B"],
        "reply_observed_at": t2,
        "last_seen": t2,
    }
    assert _needs_dated_thread_observation(repo, payload_b) is True
    payload_a = dict(payload_b)
    payload_a["reply_users"] = ["U_A"]
    assert _needs_dated_thread_observation(repo, payload_a) is False
    repo.close()


def test_copilot_r22_same_second_aba_salts_final_b(tmp_path: Path) -> None:
    """Live A→B→A→B in one second must still emit the final B (R22 #1)."""
    repo = SqliteRepository(tmp_path / "r22-same-sec.db")
    _setup(repo)
    key = "C09J9G50PSQ|1.0|sha"
    t = "2026-12-01T01:00:00.000000Z"
    base = {
        "channel_id": "C09J9G50PSQ",
        "ts": "1.0",
        "content_sha256": "sha",
        "text": "x",
        "raw": {"text": "x"},
        "source_rank": 80,
        "source": "redux.messages",
        "first_seen": t,
        "last_seen": t,
    }
    a = {**base, "reply_count": 3, "latest_reply": "10.0"}
    b = {**base, "reply_count": 4, "latest_reply": "20.0"}
    assert repo.append_entity_change(
        hlc="1-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=a,
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="2-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=b,
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="3-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=a,
        commit=True,
    )
    assert repo.append_entity_change(
        hlc="4-0-dev1",
        device_id="dev1",
        entity="message_version",
        entity_key=key,
        payload=b,
        commit=True,
    )
    n = repo._conn.execute(  # noqa: SLF001
        "SELECT COUNT(*) AS c FROM change_log WHERE entity_key=?", (key,)
    ).fetchone()["c"]
    assert int(n) == 4
    tip = repo._conn.execute(  # noqa: SLF001
        """
        SELECT payload_json FROM change_log
        WHERE entity_key=? ORDER BY seq DESC LIMIT 1
        """,
        (key,),
    ).fetchone()
    import json

    assert json.loads(tip["payload_json"]).get("reply_count") == 4
    repo.close()


def test_copilot_r22_pre_deletion_obs_not_skipped(tmp_path: Path) -> None:
    """Older tip with zero inventory must not reject when thread is complete (R22 #2)."""
    repo = SqliteRepository(tmp_path / "r22-pre-del.db")
    _setup(repo)
    tts = "100.000001"
    # Current complete coverage uses newer replies 200/300; old tip 150 is gone.
    repo._conn.execute(  # noqa: SLF001
        """
        INSERT INTO threads(
          channel_id, thread_ts, reply_count_reported, replies_captured,
          last_reply_ts, updated_hlc, coverage_state
        ) VALUES (?, ?, 2, 2, '300.000001', '1-0-dev1', 'complete')
        """,
        ("C09J9G50PSQ", tts),
    )
    for rts in ("200.000001", "300.000001"):
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO messages(
              channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
              thread_ts, is_reply, subtype, text, search_text, current_sha256,
              version_count, edited_ts, deleted_state, reply_count, latest_reply,
              reply_users_json, has_files, has_links, content_kind, file_ids_json,
              is_edit_artifact, first_seen, last_seen, ingested_at
            ) VALUES (
              'C09J9G50PSQ', ?, ?, 'T09J9G50P00', 'U1', NULL, NULL, ?, 1, NULL,
              'r', 'r', 'sha', 1, NULL, 'none', NULL, NULL, NULL, 0, 0, NULL, NULL,
              0, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z'
            )
            """,
            (rts, float(rts), tts),
        )
    repo._conn.commit()  # noqa: SLF001
    assert (
        repo._should_skip_raw_reply_observation(  # noqa: SLF001
            channel_id="C09J9G50PSQ",
            thread_ts=tts,
            reply_count=2,
            latest_reply="150.000001",
            source="redux.messages",
        )
        is False
    )
    repo.close()


def test_copilot_r22_content_hash_rewrite_salts_aba(tmp_path: Path) -> None:
    """Legacy content-hash rewrite must salt A→B→A instead of deleting (R22 #3)."""
    import json

    repo = SqliteRepository(tmp_path / "r22-rewrite.db")
    _setup(repo)
    ts = "1.0"
    # Two payloads that rehash to the same content sha but differ in reply meta.
    raw_a = {"text": "x", "user": "U1", "ts": ts}
    sha_legacy_a = "legacy-a"
    sha_legacy_b = "legacy-b"
    canon = content_sha256(raw_a)
    key_a = f"C09J9G50PSQ|{ts}|{sha_legacy_a}"
    key_b = f"C09J9G50PSQ|{ts}|{sha_legacy_b}"
    for seq, key, legacy, rc, lr, hlc in (
        (1, key_a, sha_legacy_a, 1, "10.0", "1-0-dev1"),
        (2, key_b, sha_legacy_b, 2, "20.0", "2-0-dev1"),
        (3, key_a, sha_legacy_a, 1, "10.0", "3-0-dev1"),
    ):
        payload = {
            "channel_id": "C09J9G50PSQ",
            "ts": ts,
            "content_sha256": legacy,
            "text": "x",
            "raw": raw_a,
            "source": "redux.messages",
            "source_rank": 80,
            "reply_count": rc,
            "latest_reply": lr,
            "first_seen": "2026-12-01T01:00:00.000000Z",
            "last_seen": "2026-12-01T01:00:00.000000Z",
            "reply_observed_at": "2026-12-01T01:00:00.000000Z",
        }
        repo._conn.execute(  # noqa: SLF001
            """
            INSERT INTO change_log(
              hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
            ) VALUES (?, 'dev1', 'message_version', ?, 'upsert', ?, ?)
            """,
            (
                hlc,
                key,
                json.dumps(payload),
                f"pre-{seq}",
            ),
        )
    repo._conn.commit()  # noqa: SLF001
    repo._rewrite_change_log_content_hashes()  # noqa: SLF001
    rows = repo._conn.execute(  # noqa: SLF001
        """
        SELECT entity_key, payload_sha256, hlc FROM change_log
        WHERE entity='message_version'
        ORDER BY seq ASC
        """
    ).fetchall()
    assert len(rows) == 3
    new_key = f"C09J9G50PSQ|{ts}|{canon}"
    assert all(str(r["entity_key"]) == new_key for r in rows)
    shas = [str(r["payload_sha256"]) for r in rows]
    # First and third share reply identity; third must be HLC-salted, not deleted.
    assert shas[0] != shas[2]
    assert shas[0] != shas[1]
    repo.close()


def test_copilot_r23_v11_reprojects_multi_version_messages(
    tmp_path: Path,
) -> None:
    """v11 migration must rebuild stale multi-version projections (R23 #1)."""
    db = tmp_path / "r23-reproject.db"
    repo = SqliteRepository(db)
    _setup(repo)
    ts = "1795443569.208079"
    t1 = "2026-12-01T01:00:00.000000Z"
    t2 = "2026-12-01T02:00:00.000000Z"
    obs_b = _msg("C09J9G50PSQ", ts, "B", source="redux.messages")
    obs_a = _msg("C09J9G50PSQ", ts, "A", source="redux.messages")
    sha_b = obs_b.content_sha256
    sha_a = obs_a.content_sha256
    # Older B then newer A — choose_current should pick A by last_seen.
    repo.ingest_observation(
        obs_b,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s1",
        seen_at=t1,
        hlc="1-0-dev1",
    )
    repo.ingest_observation(
        obs_a,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="s2",
        seen_at=t2,
        hlc="2-0-dev1",
    )
    # Simulate a hist-inflated / stale projection left on B.
    repo._conn.execute(  # noqa: SLF001
        """
        UPDATE messages SET current_sha256=?, text='B', search_text='B'
        WHERE channel_id=? AND ts=?
        """,
        (sha_b, "C09J9G50PSQ", ts),
    )
    repo._conn.execute(  # noqa: SLF001
        "DELETE FROM meta WHERE key IN ("
        "'issue25_observation_integrity_v11',"
        "'issue25_multi_version_reprojected'"
        ")"
    )
    repo._conn.commit()  # noqa: SLF001
    assert (
        repo._conn.execute(  # noqa: SLF001
            "SELECT current_sha256 FROM messages WHERE channel_id=? AND ts=?",
            ("C09J9G50PSQ", ts),
        ).fetchone()["current_sha256"]
        == sha_b
    )
    repo.close()

    migrated = SqliteRepository(db)
    assert migrated.get_meta("issue25_observation_integrity_v11") == "1"
    assert migrated.get_meta("issue25_multi_version_reprojected") is not None
    assert int(migrated.get_meta("issue25_multi_version_reprojected") or "0") >= 1
    cur = migrated._conn.execute(  # noqa: SLF001
        "SELECT current_sha256, text FROM messages WHERE channel_id=? AND ts=?",
        ("C09J9G50PSQ", ts),
    ).fetchone()
    assert cur["current_sha256"] == sha_a
    assert cur["text"] == "A"
    migrated.close()
