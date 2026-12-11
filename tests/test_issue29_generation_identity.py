"""Issue #29: stable IDB record/generation identity for observation persistence."""

from __future__ import annotations

from pathlib import Path

from slack_cache_mcp.domain.models import Channel, Workspace
from slack_cache_mcp.pipeline import _idb_record_generation_id, _seqless_slot_key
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


def _obs_count(repo: SqliteRepository, tts: str) -> int:
    row = repo._conn.execute(  # noqa: SLF001
        """
        SELECT COUNT(*) AS c FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='idb.leveldb.historical'
        """,
        ("C09J9G50PSQ", tts),
    ).fetchone()
    return int(row["c"])


def _obs_runs(repo: SqliteRepository, tts: str) -> list[tuple[int, str, str | None]]:
    rows = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply, generation_id FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='idb.leveldb.historical'
        ORDER BY COALESCE(NULLIF(first_seen, ''), observed_at) ASC, observed_at ASC
        """,
        ("C09J9G50PSQ", tts),
    ).fetchall()
    return [
        (int(r["reply_count"]), str(r["latest_reply"]), r["generation_id"])
        for r in rows
    ]


def test_schema_v12_has_generation_id_column(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "v12.db")
    assert SCHEMA_VERSION == "12"
    assert repo.get_meta("issue29_generation_identity_v12") == "1"
    cols = {
        r[1]
        for r in repo._conn.execute(  # noqa: SLF001
            "PRAGMA table_info(thread_observations)"
        ).fetchall()
    }
    assert "generation_id" in cols
    repo.close()


def test_idb_record_generation_id_stable_and_distinct() -> None:
    a = _idb_record_generation_id(
        database="redux",
        store="state",
        key="k1",
        seq=10,
        payload_fp="aaa",
        source_id="srcA",
    )
    b = _idb_record_generation_id(
        database="redux",
        store="state",
        key="k1",
        seq=10,
        payload_fp="bbb",
        source_id="srcA",
    )
    c = _idb_record_generation_id(
        database="redux",
        store="state",
        key="k1",
        seq=20,
        payload_fp="aaa",
        source_id="srcA",
    )
    assert a == b  # seq present → payload ignored
    assert a != c
    assert len(a) == 32
    # Seq-less: payload must diverge (Copilot R1 #1).
    s1 = _idb_record_generation_id(
        database="redux", store="state", key="k1", seq=None, payload_fp="aaa"
    )
    s2 = _idb_record_generation_id(
        database="redux", store="state", key="k1", seq=None, payload_fp="bbb"
    )
    assert s1 != s2
    # Passing 0 must not be treated as seq-less.
    z0 = _idb_record_generation_id(
        database="redux", store="state", key="k1", seq=0, payload_fp="aaa"
    )
    z0b = _idb_record_generation_id(
        database="redux", store="state", key="k1", seq=0, payload_fp="bbb"
    )
    assert z0 == z0b
    # Profile scope (Copilot R1 #2).
    other = _idb_record_generation_id(
        database="redux",
        store="state",
        key="k1",
        seq=10,
        payload_fp="aaa",
        source_id="srcB",
    )
    assert a != other


def test_rehharvest_same_generation_aba_does_not_inflate(tmp_path: Path) -> None:
    """Re-harvest of unchanged IDB A→B→A must keep three observation runs."""
    repo = SqliteRepository(tmp_path / "rehharvest.db")
    _setup(repo)
    tts = "100.000001"
    g_a1 = _idb_record_generation_id(
        database="redux", store="messages", key="m1", seq=10
    )
    g_b = _idb_record_generation_id(
        database="redux", store="messages", key="m1", seq=20
    )
    g_a2 = _idb_record_generation_id(
        database="redux", store="messages", key="m1", seq=30
    )
    assert len({g_a1, g_b, g_a2}) == 3

    def _harvest(stamp_base: str) -> None:
        repo._upsert_thread_reply_observation(  # noqa: SLF001
            channel_id="C09J9G50PSQ",
            thread_ts=tts,
            seen_at=f"{stamp_base}.000001Z",
            reply_count=3,
            latest_reply="10.0",
            reply_users=None,
            source="idb.leveldb.historical",
            hlc="1-0-dev1",
            generation_id=g_a1,
        )
        repo._upsert_thread_reply_observation(  # noqa: SLF001
            channel_id="C09J9G50PSQ",
            thread_ts=tts,
            seen_at=f"{stamp_base}.000002Z",
            reply_count=4,
            latest_reply="20.0",
            reply_users=None,
            source="idb.leveldb.historical",
            hlc="2-0-dev1",
            generation_id=g_b,
        )
        repo._upsert_thread_reply_observation(  # noqa: SLF001
            channel_id="C09J9G50PSQ",
            thread_ts=tts,
            seen_at=f"{stamp_base}.000003Z",
            reply_count=3,
            latest_reply="10.0",
            reply_users=None,
            source="idb.leveldb.historical",
            hlc="3-0-dev1",
            generation_id=g_a2,
        )

    _harvest("2026-12-01T01:00:00")
    assert _obs_count(repo, tts) == 3
    first = _obs_runs(repo, tts)
    assert [r[:2] for r in first] == [(3, "10.0"), (4, "20.0"), (3, "10.0")]
    assert {r[2] for r in first} == {g_a1, g_b, g_a2}

    # Fresh harvest wall-clock stamps (would previously grow 3→5→7).
    _harvest("2026-12-08T16:28:46")
    assert _obs_count(repo, tts) == 3
    _harvest("2026-12-09T10:00:00")
    assert _obs_count(repo, tts) == 3
    final = _obs_runs(repo, tts)
    assert [r[:2] for r in final] == [(3, "10.0"), (4, "20.0"), (3, "10.0")]
    assert {r[2] for r in final} == {g_a1, g_b, g_a2}
    repo.close()


def test_legacy_ab_does_not_claim_compacted_a_as_new_a(tmp_path: Path) -> None:
    """Genuine new A after legacy A→B must insert A→B→A (Copilot R1 #3).

    Greedy NULL-gen claim would wrongly stamp the old A with the new
    generation when the old IDB record was compacted away.
    """
    repo = SqliteRepository(tmp_path / "legacy-ab.db")
    _setup(repo)
    tts = "200.000001"
    # Pre-v12 A→B without generation_id (A's IDB record later compacted).
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-01T01:00:00.000001Z",
        reply_count=3,
        latest_reply="10.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="1-0-dev1",
    )
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-01T01:00:00.000002Z",
        reply_count=4,
        latest_reply="20.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="2-0-dev1",
    )
    assert _obs_count(repo, tts) == 2
    g_new_a = "gen-new-a-after-compact000000001"
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-08T16:28:46.000001Z",
        reply_count=3,
        latest_reply="10.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="3-0-dev1",
        generation_id=g_new_a,
    )
    assert _obs_count(repo, tts) == 3
    runs = _obs_runs(repo, tts)
    assert [r[:2] for r in runs] == [(3, "10.0"), (4, "20.0"), (3, "10.0")]
    assert runs[0][2] is None  # legacy A untouched
    assert runs[2][2] == g_new_a
    repo.close()


def test_split_preserves_covering_generation_id(tmp_path: Path) -> None:
    """Delayed mid-window change keeps covering gen on fragments (Copilot R1 #4).

    Incoming has no generation_id (e.g. sync apply) so the covering split path
    still runs; left/right fragments must retain the covering generation_id.
    """
    repo = SqliteRepository(tmp_path / "split-gen.db")
    _setup(repo)
    tts = "250.000001"
    g_cover = "gen-cover-split-preserve00000001"
    src = "redux.messages"
    # Multi-sighting covering run [T1, T3] with generation_id.
    repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=3,
        latest_reply="10.0",
        reply_users_json=None,
        observed_at="2026-12-01T01:00:00.000001Z",
        source=src,
        generation_id=g_cover,
    )
    repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=3,
        latest_reply="10.0",
        reply_users_json=None,
        observed_at="2026-12-01T03:00:00.000001Z",
        source=src,
        generation_id=g_cover,
    )
    # Delayed different sig at T2 (no generation_id) splits the covering run.
    repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=4,
        latest_reply="20.0",
        reply_users_json=None,
        observed_at="2026-12-01T02:00:00.000001Z",
        source=src,
    )
    rows = repo._conn.execute(  # noqa: SLF001
        """
        SELECT reply_count, latest_reply, generation_id, observed_at
        FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source=?
        ORDER BY observed_at ASC
        """,
        ("C09J9G50PSQ", tts, src),
    ).fetchall()
    assert len(rows) == 3
    assert int(rows[0]["reply_count"]) == 3 and rows[0]["generation_id"] == g_cover
    assert int(rows[1]["reply_count"]) == 4
    assert int(rows[2]["reply_count"]) == 3 and rows[2]["generation_id"] == g_cover
    repo.close()


def test_genuine_cross_generation_aba_stays_distinct(tmp_path: Path) -> None:
    """Distinct IDB generations with A→B→A signatures still create three runs."""
    repo = SqliteRepository(tmp_path / "genuine.db")
    _setup(repo)
    tts = "300.000001"
    gens = [
        _idb_record_generation_id(
            database="redux", store="messages", key="m2", seq=s
        )
        for s in (100, 200, 300)
    ]
    stamps = [
        "2026-12-01T01:00:00.000001Z",
        "2026-12-01T01:00:00.000002Z",
        "2026-12-01T01:00:00.000003Z",
    ]
    pairs = [(3, "10.0"), (4, "20.0"), (3, "10.0")]
    for (rc, lr), stamp, gen in zip(pairs, stamps, gens, strict=True):
        repo._upsert_thread_reply_observation(  # noqa: SLF001
            channel_id="C09J9G50PSQ",
            thread_ts=tts,
            seen_at=stamp,
            reply_count=rc,
            latest_reply=lr,
            reply_users=None,
            source="idb.leveldb.historical",
            hlc="1-0-dev1",
            generation_id=gen,
        )
    assert _obs_count(repo, tts) == 3

    # A fourth distinct generation returning to signature A must insert, not
    # fold into the tip A via adjacent same-sig merge.
    g4 = _idb_record_generation_id(
        database="redux", store="messages", key="m2", seq=400
    )
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-01T01:00:00.000004Z",
        reply_count=3,
        latest_reply="10.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="2-0-dev1",
        generation_id=g4,
    )
    assert _obs_count(repo, tts) == 4
    runs = _obs_runs(repo, tts)
    assert [r[:2] for r in runs] == [
        (3, "10.0"),
        (4, "20.0"),
        (3, "10.0"),
        (3, "10.0"),
    ]
    assert runs[-1][2] == g4
    repo.close()


def test_pk_collision_bumps_observed_at_for_distinct_generations(
    tmp_path: Path,
) -> None:
    """Two profile-scoped gens at the same wall stamp must not IntegrityError (R2 #1)."""
    repo = SqliteRepository(tmp_path / "pk-bump.db")
    _setup(repo)
    tts = "260.000001"
    stamp = "2026-12-01T01:00:00.000001Z"
    repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=3,
        latest_reply="10.0",
        reply_users_json=None,
        observed_at=stamp,
        source="idb.leveldb.historical",
        generation_id="gen-profile-a-0000000000000001",
    )
    repo._coalesce_or_insert_thread_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        reply_count=4,
        latest_reply="20.0",
        reply_users_json=None,
        observed_at=stamp,  # same dense-rank wall stamp, different gen
        source="idb.leveldb.historical",
        generation_id="gen-profile-b-0000000000000002",
    )
    rows = repo._conn.execute(  # noqa: SLF001
        """
        SELECT observed_at, generation_id, reply_count FROM thread_observations
        WHERE channel_id=? AND thread_ts=? AND source='idb.leveldb.historical'
        ORDER BY observed_at ASC
        """,
        ("C09J9G50PSQ", tts),
    ).fetchall()
    assert len(rows) == 2
    assert rows[0]["observed_at"] != rows[1]["observed_at"]
    assert {r["generation_id"] for r in rows} == {
        "gen-profile-a-0000000000000001",
        "gen-profile-b-0000000000000002",
    }
    repo.close()


def test_adjacent_null_gen_not_claimed_by_incoming_generation(
    tmp_path: Path,
) -> None:
    """Adjacent same-sig NULL-gen tip must not be stamped by a new gen (R2 #2)."""
    repo = SqliteRepository(tmp_path / "adj-null.db")
    _setup(repo)
    tts = "270.000001"
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-01T01:00:00.000001Z",
        reply_count=3,
        latest_reply="10.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="1-0-dev1",
    )
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-01T02:00:00.000001Z",
        reply_count=3,
        latest_reply="10.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="2-0-dev1",
        generation_id="gen-new-adjacent-000000000001",
    )
    runs = _obs_runs(repo, tts)
    assert len(runs) == 2
    assert runs[0][2] is None
    assert runs[1][2] == "gen-new-adjacent-000000000001"
    repo.close()


def test_covering_null_gen_not_claimed_by_incoming_generation(
    tmp_path: Path,
) -> None:
    """Covering same-sig NULL-gen must not be stamped (Copilot R3 #2)."""
    repo = SqliteRepository(tmp_path / "cover-null.db")
    _setup(repo)
    tts = "280.000001"
    stamp = "2026-12-01T01:00:00.000001Z"
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at=stamp,
        reply_count=3,
        latest_reply="10.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="1-0-dev1",
    )
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at=stamp,
        reply_count=3,
        latest_reply="10.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="2-0-dev1",
        generation_id="gen-cover-claim-0000000000001",
    )
    runs = _obs_runs(repo, tts)
    assert len(runs) == 2
    assert runs[0][2] is None
    assert runs[1][2] == "gen-cover-claim-0000000000001"
    repo.close()


def test_keyless_state_slots_are_payload_scoped() -> None:
    """Payload-scoped fallback when key truly empty (#29 R7); rowid preferred in scanner."""
    slot_a = _seqless_slot_key(
        kind="state",
        database="redux",
        store="state",
        key="",
        payload={"v": "A"},
        payload_fp="fpA",
    )
    slot_b = _seqless_slot_key(
        kind="state",
        database="redux",
        store="state",
        key="",
        payload={"v": "B"},
        payload_fp="fpB",
    )
    assert slot_a != slot_b
    assert slot_a.endswith("__empty__:fpA")
    assert slot_b.endswith("__empty__:fpB")


def test_durable_pk_key_slot_supports_aba_and_idle_merge() -> None:
    """Declared PK keys give per-row epochs: ABA distinct, idle merge (#29 R9)."""
    slot = _seqless_slot_key(
        kind="state",
        database="redux",
        store="state",
        key="10",
        payload={"v": "A"},
        payload_fp="fpA",
    )
    assert slot.endswith("\x0010") or slot.endswith("10")
    a0 = _idb_record_generation_id(
        database="redux",
        store="state",
        key="10",
        seq=None,
        payload_fp="fpA",
        source_id="src",
        seqless_epoch=0,
    )
    b1 = _idb_record_generation_id(
        database="redux",
        store="state",
        key="10",
        seq=None,
        payload_fp="fpB",
        source_id="src",
        seqless_epoch=1,
    )
    a2 = _idb_record_generation_id(
        database="redux",
        store="state",
        key="10",
        seq=None,
        payload_fp="fpA",
        source_id="src",
        seqless_epoch=2,
    )
    assert len({a0, b1, a2}) == 3
    assert a2 == _idb_record_generation_id(
        database="redux",
        store="state",
        key="10",
        seq=None,
        payload_fp="fpA",
        source_id="src",
        seqless_epoch=2,
    )


def test_seqless_epoch_distinguishes_cross_snapshot_aba() -> None:
    """Seq-less A→B→A across snapshots gets distinct gens (Copilot R3 #1)."""
    a0 = _idb_record_generation_id(
        database="redux",
        store="state",
        key="k1",
        seq=None,
        payload_fp="AAA",
        source_id="src",
        seqless_epoch=0,
    )
    b1 = _idb_record_generation_id(
        database="redux",
        store="state",
        key="k1",
        seq=None,
        payload_fp="BBB",
        source_id="src",
        seqless_epoch=1,
    )
    a2 = _idb_record_generation_id(
        database="redux",
        store="state",
        key="k1",
        seq=None,
        payload_fp="AAA",
        source_id="src",
        seqless_epoch=2,
    )
    a2_again = _idb_record_generation_id(
        database="redux",
        store="state",
        key="k1",
        seq=None,
        payload_fp="AAA",
        source_id="src",
        seqless_epoch=2,
    )
    assert len({a0, b1, a2}) == 3
    assert a2 == a2_again


def test_ingest_observation_plumbs_generation_id(tmp_path: Path) -> None:
    """ingest_observation forwards generation_id into thread_observations."""
    from slack_cache_mcp.domain.models import MessageObservation
    from slack_cache_mcp.ingest.hashing import content_sha256

    repo = SqliteRepository(tmp_path / "ingest.db")
    _setup(repo)
    tts = "400.000001"
    raw = {
        "type": "message",
        "ts": tts,
        "text": "root",
        "user": "U1",
        "reply_count": 2,
        "latest_reply": "401.0",
    }
    obs = MessageObservation(
        channel_id="C09J9G50PSQ",
        ts=tts,
        workspace_key="T09J9G50P00",
        user_id="U1",
        thread_ts=tts,
        subtype=None,
        text="root",
        search_text="root",
        content_sha256=content_sha256(raw),
        edited_ts=None,
        is_deletion=False,
        is_partial=False,
        source="idb.leveldb.historical",
        source_rank=40,
        raw=raw,
        reply_count=2,
        latest_reply="401.0",
    )
    gen = _idb_record_generation_id(
        database="redux", store="messages", key="m3", seq=7
    )
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap1",
        state_sha256="idb-historical",
        seen_at="2026-12-01T01:00:00.000001Z",
        hlc="1-0-dev1",
        generation_id=gen,
    )
    # Re-ingest with a later harvest stamp + same generation.
    repo.ingest_observation(
        obs,
        device_id="dev1",
        snapshot_id="snap2",
        state_sha256="idb-historical",
        seen_at="2026-12-08T16:28:46.000001Z",
        hlc="2-0-dev1",
        generation_id=gen,
    )
    assert _obs_count(repo, tts) == 1
    runs = _obs_runs(repo, tts)
    assert runs[0][2] == gen
    repo.close()


def test_state_generation_commit_false_defers_visibility(tmp_path: Path) -> None:
    """touch/insert commit=False stay invisible until the shared txn commits (#29 R6)."""
    db = tmp_path / "defer.db"
    repo = SqliteRepository(db)
    _setup(repo)
    repo.begin_snapshot("snap1", "src1", "test")
    sha = "a" * 64
    repo.insert_state_generation(
        sha,
        "T09J9G50P00",
        "U1",
        None,
        "snap1",
        "2026-12-01T01:00:00.000001Z",
        commit=False,
    )
    # Second connection must not see the uncommitted insert.
    peer = SqliteRepository(db, read_only=True)
    assert peer.has_state_generation(sha) is False
    peer.close()
    repo._conn.commit()  # noqa: SLF001
    peer = SqliteRepository(db, read_only=True)
    assert peer.has_state_generation(sha) is True
    peer.close()
    repo.touch_state_generation(sha, "2026-12-08T16:28:46.000001Z", commit=False)
    peer = SqliteRepository(db, read_only=True)
    row = peer._conn.execute(  # noqa: SLF001
        "SELECT last_seen FROM state_generations WHERE state_sha256=?", (sha,)
    ).fetchone()
    assert row is not None
    assert row[0] == "2026-12-01T01:00:00.000001Z"
    peer.close()
    repo._conn.commit()  # noqa: SLF001
    peer = SqliteRepository(db, read_only=True)
    row = peer._conn.execute(  # noqa: SLF001
        "SELECT last_seen FROM state_generations WHERE state_sha256=?", (sha,)
    ).fetchone()
    assert row is not None
    assert row[0] == "2026-12-08T16:28:46.000001Z"
    peer.close()
    repo.close()
