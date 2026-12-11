"""Issue #29: stable IDB record/generation identity for observation persistence."""

from __future__ import annotations

from pathlib import Path

from slack_cache_mcp.domain.models import Channel, Workspace
from slack_cache_mcp.pipeline import _idb_record_generation_id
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
        database="redux", store="state", key="k1", seq=10, payload_fp="aaa"
    )
    b = _idb_record_generation_id(
        database="redux", store="state", key="k1", seq=10, payload_fp="bbb"
    )
    c = _idb_record_generation_id(
        database="redux", store="state", key="k1", seq=20, payload_fp="aaa"
    )
    assert a == b  # seq present → payload ignored
    assert a != c
    assert len(a) == 32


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


def test_legacy_null_generation_claimed_on_first_ident_harvest(tmp_path: Path) -> None:
    """Pre-v12 ABA rows (NULL generation_id) are claimed, not duplicated."""
    repo = SqliteRepository(tmp_path / "legacy.db")
    _setup(repo)
    tts = "200.000001"
    # Simulate pre-v12 harvest without generation_id.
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
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-01T01:00:00.000003Z",
        reply_count=3,
        latest_reply="10.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="3-0-dev1",
    )
    assert _obs_count(repo, tts) == 3
    assert all(g is None for _, _, g in _obs_runs(repo, tts))

    g_a1 = "gen-a1-legacy-claim000000000001"
    g_b = "gen-b-legacy-claim00000000000002"
    g_a2 = "gen-a2-legacy-claim000000000003"
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-08T16:28:46.000001Z",
        reply_count=3,
        latest_reply="10.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="4-0-dev1",
        generation_id=g_a1,
    )
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-08T16:28:46.000002Z",
        reply_count=4,
        latest_reply="20.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="5-0-dev1",
        generation_id=g_b,
    )
    repo._upsert_thread_reply_observation(  # noqa: SLF001
        channel_id="C09J9G50PSQ",
        thread_ts=tts,
        seen_at="2026-12-08T16:28:46.000003Z",
        reply_count=3,
        latest_reply="10.0",
        reply_users=None,
        source="idb.leveldb.historical",
        hlc="6-0-dev1",
        generation_id=g_a2,
    )
    assert _obs_count(repo, tts) == 3
    gens = [g for _, _, g in _obs_runs(repo, tts)]
    assert gens == [g_a1, g_b, g_a2]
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
