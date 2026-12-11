"""change_log(entity, entity_key) index for rebuild/repair stub paths."""

from __future__ import annotations

import hashlib
import io
import time
from contextlib import redirect_stderr
from pathlib import Path

from slack_cache_mcp.domain.models import Channel, Workspace
from slack_cache_mcp.ingest.hlc import HLC
from slack_cache_mcp.store.sqlite.repo import SqliteRepository


def _ws(key: str) -> Workspace:
    return Workspace(
        workspace_key=key,
        team_id=key,
        enterprise_id=key if key.startswith("E") else None,
        name=key,
        domain=key.lower(),
        self_user_id="U1",
        self_is_guest=False,
        raw={},
    )


def _setup_device(repo: SqliteRepository, device: str = "01TESTDEVICE00000000000000") -> str:
    repo.upsert_device(device, "test")
    clock = HLC(device)
    repo.upsert_workspace(_ws("EHOME"), clock.now(), "2026-01-01T00:00:00Z", device_id=device)
    return device


def test_change_log_entity_key_index_exists_on_open(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "idx.db")
    rows = repo._conn.execute(  # noqa: SLF001
        "SELECT name FROM sqlite_master WHERE type='index' AND name='change_log_entity_key'"
    ).fetchall()
    assert len(rows) == 1
    repo.close()


def test_stub_repair_query_uses_entity_key_index(tmp_path: Path) -> None:
    """EXPLAIN QUERY PLAN must SEARCH via change_log_entity_key (not SCAN)."""
    repo = SqliteRepository(tmp_path / "plan.db")
    device = _setup_device(repo)
    clock = HLC(device)
    repo.upsert_channel(
        Channel(
            channel_id="CGOOD1",
            workspace_key="EHOME",
            context_team_id="THOME",
            name="good",
            kind="channel",
            is_ext_shared=False,
            is_archived=False,
            is_member=True,
            topic=None,
            purpose=None,
            im_user_id=None,
            raw={},
        ),
        clock.now(),
        "2026-01-01T00:00:00Z",
        device_id=device,
    )
    plan_rows = repo._conn.execute(  # noqa: SLF001
        """
        EXPLAIN QUERY PLAN
        SELECT payload_json FROM change_log
        WHERE entity='channel' AND entity_key=?
        """,
        ("CGOOD1",),
    ).fetchall()
    plan = " | ".join(str(r[-1]) for r in plan_rows)
    assert "change_log_entity_key" in plan
    assert "SCAN change_log" not in plan
    # entity-only directory pin also uses the leftmost prefix
    plan2 = " | ".join(
        str(r[-1])
        for r in repo._conn.execute(  # noqa: SLF001
            """
            EXPLAIN QUERY PLAN
            SELECT entity_key, payload_json FROM change_log WHERE entity=?
            """,
            ("channel",),
        ).fetchall()
    )
    assert "change_log_entity_key" in plan2
    repo.close()


def test_ensure_index_prints_progress_when_missing(tmp_path: Path) -> None:
    repo = SqliteRepository(tmp_path / "prog.db")
    # Drop so migrate path must rebuild (same name / IF NOT EXISTS as S1 hot-fix).
    repo._conn.execute("DROP INDEX change_log_entity_key")  # noqa: SLF001
    repo._conn.commit()  # noqa: SLF001
    buf = io.StringIO()
    with redirect_stderr(buf):
        repo._ensure_change_log_entity_key_index()  # noqa: SLF001
    text = buf.getvalue()
    assert "creating index change_log_entity_key" in text
    assert "ready in" in text
    # Second call is a silent no-op (index already present).
    buf2 = io.StringIO()
    with redirect_stderr(buf2):
        repo._ensure_change_log_entity_key_index()  # noqa: SLF001
    assert buf2.getvalue() == ""
    repo.close()


def test_reopen_without_index_prints_progress_before_schema_ddl(tmp_path: Path) -> None:
    """ensure_schema must log before schema.sql CREATE INDEX (upgrade path)."""
    db = tmp_path / "reopen.db"
    repo = SqliteRepository(db)
    repo._conn.execute("DROP INDEX change_log_entity_key")  # noqa: SLF001
    repo._conn.commit()  # noqa: SLF001
    repo.close()

    buf = io.StringIO()
    with redirect_stderr(buf):
        repo2 = SqliteRepository(db)
    text = buf.getvalue()
    assert "creating index change_log_entity_key" in text
    assert "ready in" in text
    rows = repo2._conn.execute(  # noqa: SLF001
        "SELECT name FROM sqlite_master WHERE type='index' AND name='change_log_entity_key'"
    ).fetchall()
    assert len(rows) == 1
    repo2.close()


def test_stub_repair_stays_fast_with_large_change_log(tmp_path: Path) -> None:
    """Synthetic large outbox must not make channel stub repair wall-clock hang.

    Without change_log_entity_key, each channel triggers a full table scan.
    With the index, repair over many noise rows finishes quickly.
    """
    repo = SqliteRepository(tmp_path / "large.db")
    device = _setup_device(repo)
    clock = HLC(device)
    # A handful of real channels (repair iterates channels table).
    for i in range(20):
        cid = f"C{i:014d}"
        repo.upsert_channel(
            Channel(
                channel_id=cid,
                workspace_key="EHOME",
                context_team_id="THOME",
                name=f"ch-{i}",
                kind="channel",
                is_ext_shared=False,
                is_archived=False,
                is_member=True,
                topic=None,
                purpose=None,
                im_user_id=None,
                raw={},
            ),
            clock.now(),
            "2026-01-01T00:00:00Z",
            device_id=device,
        )
    # Noise: many non-channel change_log rows so a full scan would be expensive.
    noise = 40_000
    rows = []
    for i in range(noise):
        key = f"CNOISE|{i}.000001"
        payload = "{}"
        sha = hashlib.sha256(f"{i}:{key}".encode()).hexdigest()
        rows.append(
            (
                f"{i}-0-{device}",
                device,
                "message_version",
                key,
                "upsert",
                payload,
                sha,
            )
        )
    repo._conn.executemany(  # noqa: SLF001
        """
        INSERT INTO change_log(
          hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )
    repo._conn.commit()  # noqa: SLF001
    # Confirm planner still uses the index amid noise.
    plan = " | ".join(
        str(r[-1])
        for r in repo._conn.execute(  # noqa: SLF001
            """
            EXPLAIN QUERY PLAN
            SELECT payload_json FROM change_log
            WHERE entity='channel' AND entity_key=?
            """,
            ("C00000000000000",),
        ).fetchall()
    )
    assert "change_log_entity_key" in plan

    t0 = time.perf_counter()
    stats = repo.repair_nonexistent_channel_stubs(device_id=device)
    elapsed = time.perf_counter() - t0
    assert stats["restored"] == 0
    # Indexed path should finish well under a second on this synthetic size;
    # keep a generous CI budget so the assertion catches the full-scan hang.
    assert elapsed < 5.0, f"stub repair too slow with index: {elapsed:.2f}s"
    repo.close()
