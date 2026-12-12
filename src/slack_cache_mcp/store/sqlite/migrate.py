"""SqliteRepository mixin: MigrateMixin."""

from __future__ import annotations

# Star-imported helpers keep mixin bodies readable.
# ruff: noqa: F403, F405
import contextlib
import hashlib
import json
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any

from slack_cache_mcp.store.sqlite.helpers import *  # noqa: F403


class MigrateMixin:
    _conn: sqlite3.Connection

    def _ensure_change_log_entity_key_index(self) -> None:
        """Index for rebuild/repair lookups that omit device_id.

        ``repair_nonexistent_channel_stubs`` / ``_stub_observed_workspaces`` /
        ``_nonstub_channel_payloads`` and directory HLC pin all query
        ``change_log`` by ``entity`` (+ optional ``entity_key``) without
        ``device_id``. Without this index those paths full-scan the table
        (70+ min on a ~2M-row archive). Same name / ``IF NOT EXISTS`` as the
        S1 hot-fix so already-indexed archives are no-ops.

        Called from ``ensure_schema`` *before* ``schema.sql`` so upgrade-time
        builds print progress instead of blocking silently inside
        ``executescript``. No-op when ``change_log`` does not exist yet (fresh DB).
        """
        table = self._conn.execute(
            """
            SELECT 1 FROM sqlite_master
            WHERE type='table' AND name='change_log'
            """
        ).fetchone()
        if not table:
            return
        present = self._conn.execute(
            """
            SELECT 1 FROM sqlite_master
            WHERE type='index' AND name='change_log_entity_key'
            """
        ).fetchone()
        if present:
            return
        # Large archives take ~2 min; say so before CREATE blocks.
        print(
            "slackcache: creating index change_log_entity_key "
            "on change_log(entity, entity_key) "
            "(may take ~2 min on large archives)...",
            file=sys.stderr,
            flush=True,
        )
        t0 = time.perf_counter()
        self._conn.execute(
            """
            CREATE INDEX IF NOT EXISTS change_log_entity_key
              ON change_log(entity, entity_key)
            """
        )
        elapsed = time.perf_counter() - t0
        print(
            f"slackcache: index change_log_entity_key ready in {elapsed:.1f}s",
            file=sys.stderr,
            flush=True,
        )

    def _migrate_schema(self) -> None:
        """Bring older on-disk DBs up to SCHEMA_VERSION (additive only)."""
        # state_generations.vault_path existed in M1 schema.sql; still guard partial DBs.
        cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(state_generations)").fetchall()
        }
        if cols and "vault_path" not in cols:
            self._conn.execute("ALTER TABLE state_generations ADD COLUMN vault_path TEXT")
        # suspected_streaks is CREATE IF NOT EXISTS in schema.sql; no-op if present.
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS suspected_streaks (
              channel_id TEXT NOT NULL,
              ts TEXT NOT NULL,
              streak INTEGER NOT NULL,
              last_state_sha256 TEXT,
              last_seen TEXT NOT NULL,
              PRIMARY KEY (channel_id, ts)
            ) STRICT
            """
        )
        # M3 tables (additive; schema.sql CREATE IF NOT EXISTS also covers fresh DBs)
        for ddl in (
            """
            CREATE TABLE IF NOT EXISTS reactions (
              channel_id TEXT NOT NULL, ts TEXT NOT NULL, emoji TEXT NOT NULL,
              count INTEGER NOT NULL, users_json TEXT, observed_hlc TEXT NOT NULL,
              PRIMARY KEY (channel_id, ts, emoji)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS files (
              file_id TEXT PRIMARY KEY, workspace_key TEXT, user_id TEXT,
              name TEXT, title TEXT, mimetype TEXT, filetype TEXT, size INTEGER,
              created REAL, preview_text TEXT, local_path TEXT, local_sha256 TEXT,
              thumb_vault_path TEXT, ocr_text TEXT, raw_json TEXT NOT NULL,
              first_seen TEXT NOT NULL, last_seen TEXT NOT NULL, updated_hlc TEXT NOT NULL
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS message_files (
              channel_id TEXT NOT NULL, ts TEXT NOT NULL, file_id TEXT NOT NULL,
              PRIMARY KEY (channel_id, ts, file_id)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS saved_items (
              workspace_key TEXT NOT NULL, item_type TEXT NOT NULL, item_id TEXT NOT NULL,
              channel_id TEXT, ts TEXT, state TEXT, date_created REAL, date_due REAL,
              raw_json TEXT NOT NULL, first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
              PRIMARY KEY (workspace_key, item_type, item_id)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS canvases (
              canvas_id TEXT PRIMARY KEY, workspace_key TEXT, channel_id TEXT, title TEXT,
              text TEXT NOT NULL, raw_json TEXT NOT NULL, content_sha256 TEXT NOT NULL,
              first_seen TEXT NOT NULL, last_seen TEXT NOT NULL
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS canvas_versions (
              canvas_id TEXT NOT NULL, content_sha256 TEXT NOT NULL, text TEXT NOT NULL,
              first_seen TEXT NOT NULL, PRIMARY KEY (canvas_id, content_sha256)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS drafts (
              workspace_key TEXT NOT NULL, draft_id TEXT NOT NULL, channel_id TEXT,
              thread_ts TEXT, text TEXT NOT NULL, last_updated REAL, raw_json TEXT NOT NULL,
              first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
              PRIMARY KEY (workspace_key, draft_id)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS source_yield (
              snapshot_id TEXT NOT NULL, source_name TEXT NOT NULL,
              messages INTEGER NOT NULL DEFAULT 0, files INTEGER NOT NULL DEFAULT 0,
              canvases INTEGER NOT NULL DEFAULT 0, reactions INTEGER NOT NULL DEFAULT 0,
              saved_items INTEGER NOT NULL DEFAULT 0, drafts INTEGER NOT NULL DEFAULT 0,
              cache_entries INTEGER NOT NULL DEFAULT 0, errors INTEGER NOT NULL DEFAULT 0,
              extras_json TEXT NOT NULL DEFAULT '{}',
              PRIMARY KEY (snapshot_id, source_name)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS search_docs (
              doc_id INTEGER PRIMARY KEY,
              kind TEXT NOT NULL,
              workspace_key TEXT NOT NULL,
              channel_id TEXT,
              anchor_ts TEXT,
              start_ts TEXT,
              end_ts TEXT,
              text TEXT NOT NULL,
              text_sha256 TEXT NOT NULL,
              embedded_model TEXT,
              embedded_at TEXT,
              message_rowid INTEGER,
              UNIQUE (kind, workspace_key, channel_id, anchor_ts, start_ts, end_ts)
            ) STRICT
            """,
            """
            CREATE TABLE IF NOT EXISTS doc_embeddings (
              doc_id INTEGER PRIMARY KEY,
              dim INTEGER NOT NULL,
              embedding BLOB NOT NULL,
              model_id TEXT NOT NULL
            ) STRICT
            """,
        ):
            self._conn.execute(ddl)
        self._conn.execute(
            """
            CREATE INDEX IF NOT EXISTS search_docs_pending
              ON search_docs(embedded_model) WHERE embedded_model IS NULL
            """
        )
        self._conn.execute(
            """
            CREATE INDEX IF NOT EXISTS search_docs_channel
              ON search_docs(channel_id, anchor_ts)
            """
        )
        # Per-device outbox cursor lookups (issue #25 Copilot R6).
        self._conn.execute(
            """
            CREATE INDEX IF NOT EXISTS change_log_device_seq
              ON change_log(device_id, seq)
            """
        )
        # Tip / coverage lookups by (device, entity, key) — no schema version bump.
        self._conn.execute(
            """
            CREATE INDEX IF NOT EXISTS change_log_device_entity_key_seq
              ON change_log(device_id, entity, entity_key, seq)
            """
        )
        # Rebuild/repair channel stub paths query by (entity, entity_key) without
        # device_id; the device-prefixed index above cannot serve them. Large
        # archives (~2M change_log rows) take ~2 min to build — print progress so
        # open/migrate does not look hung. No schema version bump.
        self._ensure_change_log_entity_key_index()
        # M5 sync cursors (additive)
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sync_cursors (
              peer TEXT NOT NULL,
              direction TEXT NOT NULL,
              cursor TEXT NOT NULL,
              updated_at TEXT NOT NULL,
              PRIMARY KEY (peer, direction)
            ) STRICT
            """
        )
        # Per-field HLC maps for sparse directory LWW (additive).
        for table in ("workspaces", "channels", "users"):
            cols = {row[1] for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()}
            if cols and "field_hlcs_json" not in cols:
                self._conn.execute(
                    f"ALTER TABLE {table} ADD COLUMN field_hlcs_json TEXT NOT NULL DEFAULT '{{}}'"
                )
        self._pin_unknown_directory_field_hlcs()
        self._migrate_issue12_schema()
        self._migrate_issue25_schema()
        self._migrate_issue29_schema()
        self._ensure_content_sha_aliases_table()
        self._ensure_change_log_sha_aliases_table()

    def _migrate_issue12_schema(self) -> None:
        """Schema v6: edit artifacts, thread observations, content/bot columns."""
        msg_cols = {row[1] for row in self._conn.execute("PRAGMA table_info(messages)").fetchall()}
        if msg_cols:
            for col, ddl in (
                ("is_edit_artifact", "INTEGER NOT NULL DEFAULT 0"),
                ("bot_id", "TEXT"),
                ("username", "TEXT"),
                ("content_kind", "TEXT"),
                ("file_ids_json", "TEXT"),
            ):
                if col not in msg_cols:
                    self._conn.execute(f"ALTER TABLE messages ADD COLUMN {col} {ddl}")
        ver_cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(message_versions)").fetchall()
        }
        if ver_cols:
            if "is_edit_artifact" not in ver_cols:
                self._conn.execute(
                    "ALTER TABLE message_versions ADD COLUMN is_edit_artifact INTEGER NOT NULL DEFAULT 0"
                )
            # Version-scoped count fields (updated on conflict; unlike raw_json).
            if "reply_count" not in ver_cols:
                self._conn.execute("ALTER TABLE message_versions ADD COLUMN reply_count INTEGER")
            if "latest_reply" not in ver_cols:
                self._conn.execute("ALTER TABLE message_versions ADD COLUMN latest_reply TEXT")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS thread_observations (
              channel_id TEXT NOT NULL,
              thread_ts TEXT NOT NULL,
              reply_count INTEGER,
              latest_reply TEXT,
              reply_users_json TEXT,
              observed_at TEXT NOT NULL,
              source TEXT NOT NULL,
              first_seen TEXT NOT NULL DEFAULT '',
              last_seen TEXT NOT NULL DEFAULT '',
              sightings INTEGER NOT NULL DEFAULT 1,
              PRIMARY KEY (channel_id, thread_ts, observed_at, source)
            ) STRICT
            """
        )
        obs_cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(thread_observations)").fetchall()
        }
        if obs_cols:
            if "first_seen" not in obs_cols:
                self._conn.execute(
                    "ALTER TABLE thread_observations ADD COLUMN first_seen TEXT NOT NULL DEFAULT ''"
                )
            if "last_seen" not in obs_cols:
                self._conn.execute(
                    "ALTER TABLE thread_observations ADD COLUMN last_seen TEXT NOT NULL DEFAULT ''"
                )
            if "sightings" not in obs_cols:
                self._conn.execute(
                    "ALTER TABLE thread_observations ADD COLUMN sightings INTEGER NOT NULL DEFAULT 1"
                )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS thread_observation_sightings (
              channel_id TEXT NOT NULL,
              thread_ts TEXT NOT NULL,
              source TEXT NOT NULL,
              run_observed_at TEXT NOT NULL,
              sighting_at TEXT NOT NULL,
              sighting_count INTEGER NOT NULL DEFAULT 1,
              PRIMARY KEY (channel_id, thread_ts, source, run_observed_at, sighting_at)
            ) STRICT
            """
        )
        thr_cols = {row[1] for row in self._conn.execute("PRAGMA table_info(threads)").fetchall()}
        if thr_cols:
            if "coverage_state" not in thr_cols:
                self._conn.execute(
                    "ALTER TABLE threads ADD COLUMN coverage_state TEXT NOT NULL DEFAULT 'never_opened'"
                )
            if "reply_count_observed_at" not in thr_cols:
                self._conn.execute("ALTER TABLE threads ADD COLUMN reply_count_observed_at TEXT")
            if "reply_count_last_seen" not in thr_cols:
                self._conn.execute("ALTER TABLE threads ADD COLUMN reply_count_last_seen TEXT")
            if "reply_count_reported_source" not in thr_cols:
                self._conn.execute(
                    "ALTER TABLE threads ADD COLUMN reply_count_reported_source TEXT"
                )
            if "count_source" not in thr_cols:
                self._conn.execute("ALTER TABLE threads ADD COLUMN count_source TEXT")
            if "reply_users_json" not in thr_cols:
                self._conn.execute("ALTER TABLE threads ADD COLUMN reply_users_json TEXT")
            # Seed / re-seed watermark as the greatest of reply_count_observed_at
            # and MAX(count observation times). COALESCE prefers observed_at even
            # when history has a later unchanged-count sighting; max() does not.
            if self.get_meta("reply_count_last_seen_backfill_v8") != "1":
                # SQLite scalar max(a,NULL) is NULL — use NULL-safe CASE.
                self._conn.execute(
                    """
                    UPDATE threads SET reply_count_last_seen = (
                      CASE
                        WHEN reply_count_observed_at IS NULL THEN (
                          SELECT MAX(o.observed_at) FROM thread_observations o
                          WHERE o.channel_id=threads.channel_id
                            AND o.thread_ts=threads.thread_ts
                            AND o.reply_count IS NOT NULL
                        )
                        WHEN (
                          SELECT MAX(o.observed_at) FROM thread_observations o
                          WHERE o.channel_id=threads.channel_id
                            AND o.thread_ts=threads.thread_ts
                            AND o.reply_count IS NOT NULL
                        ) IS NULL THEN reply_count_observed_at
                        WHEN reply_count_observed_at >= (
                          SELECT MAX(o.observed_at) FROM thread_observations o
                          WHERE o.channel_id=threads.channel_id
                            AND o.thread_ts=threads.thread_ts
                            AND o.reply_count IS NOT NULL
                        ) THEN reply_count_observed_at
                        ELSE (
                          SELECT MAX(o.observed_at) FROM thread_observations o
                          WHERE o.channel_id=threads.channel_id
                            AND o.thread_ts=threads.thread_ts
                            AND o.reply_count IS NOT NULL
                        )
                      END
                    )
                    WHERE reply_count_last_seen IS NULL
                       OR reply_count_last_seen < COALESCE(reply_count_observed_at, '')
                       OR reply_count_last_seen < COALESCE((
                          SELECT MAX(o.observed_at) FROM thread_observations o
                          WHERE o.channel_id=threads.channel_id
                            AND o.thread_ts=threads.thread_ts
                            AND o.reply_count IS NOT NULL
                       ), '')
                    """
                )
                self._conn.execute(
                    """
                    INSERT INTO meta(key, value)
                    VALUES ('reply_count_last_seen_backfill_v8', '1')
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    """
                )
        self._migrate_edit_artifacts()
        self._purge_already_marked_edit_artifact_search_docs()
        self._drain_pending_thread_doc_rebuilds()
        self._backfill_thread_coverage()
        self._backfill_reply_count_reresolve_v7()
        self._backfill_thread_coverage_v7()
        self._backfill_message_version_rehash_dedupe_v7()
        self._backfill_message_version_rehash_dedupe_v8()
        self._backfill_thread_provenance_v8()
        # Normalize bare-second ISO before v9 coalesce so lexical merges never
        # mix ``…:SSZ`` with ``…:SS.000000Z`` (issue #23 Copilot follow-up).
        self._normalize_bare_iso_timestamps_v10()
        self._migrate_issue19_schema()
        self._migrate_issue23_schema()

    def _migrate_issue19_schema(self) -> None:
        """One-shot v9 migration: zero-with-users cleanup + observation coalescing (issue #19)."""
        if self.get_meta("thread_observations_coalesce_v9") == "1":
            return
        self._conn.execute(
            """
            UPDATE thread_observations
            SET first_seen=CASE WHEN first_seen='' THEN observed_at ELSE first_seen END,
                last_seen=CASE WHEN last_seen='' THEN observed_at ELSE last_seen END,
                sightings=CASE WHEN sightings < 1 THEN 1 ELSE sightings END,
                latest_reply=CASE WHEN latest_reply='' THEN NULL ELSE latest_reply END,
                reply_users_json=CASE
                  WHEN reply_users_json='' OR reply_users_json='[]' THEN NULL
                  ELSE reply_users_json
                END
            """
        )
        zero_cleared = 0
        for zr in self._conn.execute(
            """
            SELECT channel_id, thread_ts, observed_at, source, latest_reply, reply_users_json
            FROM thread_observations
            WHERE reply_count=0
            """
        ).fetchall():
            if _reply_count_is_unknown(
                0,
                thread_ts=str(zr["thread_ts"]),
                latest_reply=zr["latest_reply"],
                reply_users_json=zr["reply_users_json"],
            ):
                self._conn.execute(
                    """
                    UPDATE thread_observations SET reply_count=NULL
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (zr["channel_id"], zr["thread_ts"], zr["observed_at"], zr["source"]),
                )
                zero_cleared += 1

        rows = self._conn.execute(
            """
            SELECT channel_id, thread_ts, reply_count, latest_reply, reply_users_json,
                   observed_at, source, first_seen, last_seen, sightings
            FROM thread_observations
            ORDER BY channel_id, thread_ts, source,
                     COALESCE(NULLIF(first_seen, ''), observed_at) ASC,
                     observed_at ASC
            """
        ).fetchall()

        remap: dict[tuple[str, str, str, str], str] = {}
        merged = 0
        cur_group: tuple[str, str, str] | None = None
        keeper: dict[str, Any] | None = None

        def _seed_missing_child_sightings(
            cid: str,
            tts: str,
            src: str,
            run_oa: str,
            target_oa: str,
            fs: str,
            ls: str,
            sg: int,
        ) -> None:
            existing_children = self._conn.execute(
                """
                SELECT sighting_at, sighting_count
                FROM thread_observation_sightings
                WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                """,
                (cid, tts, src, run_oa),
            ).fetchall()
            if existing_children:
                if run_oa != target_oa:
                    for ch in existing_children:
                        self._conn.execute(
                            """
                            INSERT INTO thread_observation_sightings(
                              channel_id, thread_ts, source, run_observed_at,
                              sighting_at, sighting_count
                            ) VALUES (?, ?, ?, ?, ?, ?)
                            ON CONFLICT(channel_id, thread_ts, source, run_observed_at, sighting_at)
                            DO UPDATE SET sighting_count = sighting_count + excluded.sighting_count
                            """,
                            (cid, tts, src, target_oa, ch["sighting_at"], ch["sighting_count"]),
                        )
                    self._conn.execute(
                        """
                        DELETE FROM thread_observation_sightings
                        WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                        """,
                        (cid, tts, src, run_oa),
                    )
                return
            pairs = [(fs, max(1, sg - 1)), (ls, 1)] if ls > fs and sg >= 2 else [(run_oa, sg)]
            for sa, cnt in pairs:
                self._conn.execute(
                    """
                    INSERT INTO thread_observation_sightings(
                      channel_id, thread_ts, source, run_observed_at,
                      sighting_at, sighting_count
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(channel_id, thread_ts, source, run_observed_at, sighting_at)
                    DO UPDATE SET sighting_count = sighting_count + excluded.sighting_count
                    """,
                    (cid, tts, src, target_oa, sa, cnt),
                )

        def _flush_keeper(k: dict[str, Any] | None) -> None:
            if k is None:
                return
            if k["dirty"]:
                self._conn.execute(
                    """
                    UPDATE thread_observations
                    SET first_seen=?, last_seen=?, sightings=?
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (
                        k["first_seen"],
                        k["last_seen"],
                        k["sightings"],
                        k["channel_id"],
                        k["thread_ts"],
                        k["observed_at"],
                        k["source"],
                    ),
                )

        for r in rows:
            grp = (str(r["channel_id"]), str(r["thread_ts"]), str(r["source"]))
            sig = (r["reply_count"], r["latest_reply"], r["reply_users_json"])
            oa = str(r["observed_at"])
            fs = str(r["first_seen"] or oa)
            ls = str(r["last_seen"] or oa)
            sg = max(1, int(r["sightings"] or 1))
            if grp != cur_group or keeper is None or sig != keeper["sig"]:
                _flush_keeper(keeper)
                cur_group = grp
                keeper = {
                    "channel_id": grp[0],
                    "thread_ts": grp[1],
                    "source": grp[2],
                    "observed_at": oa,
                    "first_seen": fs,
                    "last_seen": ls,
                    "sightings": sg,
                    "sig": sig,
                    "dirty": False,
                }
                _seed_missing_child_sightings(grp[0], grp[1], grp[2], oa, oa, fs, ls, sg)
                continue
            # Consecutive identical observation in same (channel_id, thread_ts, source): coalesce.
            _seed_missing_child_sightings(
                grp[0], grp[1], grp[2], oa, keeper["observed_at"], fs, ls, sg
            )
            if fs < keeper["first_seen"]:
                keeper["first_seen"] = fs
            if ls > keeper["last_seen"]:
                keeper["last_seen"] = ls
            keeper["sightings"] += sg
            keeper["dirty"] = True
            remap[(grp[0], grp[1], grp[2], oa)] = keeper["observed_at"]
            self._conn.execute(
                """
                DELETE FROM thread_observations
                WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                """,
                (grp[0], grp[1], r["observed_at"], grp[2]),
            )
            merged += 1
        _flush_keeper(keeper)

        if remap:
            for tr in self._conn.execute(
                """
                SELECT channel_id, thread_ts, reply_count_reported_source
                FROM threads
                WHERE reply_count_reported_source IS NOT NULL
                  AND reply_count_reported_source != ''
                """
            ).fetchall():
                with contextlib.suppress(TypeError, json.JSONDecodeError):
                    parsed = json.loads(str(tr["reply_count_reported_source"]))
                    if isinstance(parsed, dict):
                        src = str(parsed.get("source") or "")
                        oa = str(parsed.get("observed_at") or "")
                        key = (str(tr["channel_id"]), str(tr["thread_ts"]), src, oa)
                        if key in remap:
                            new_src = json.dumps(
                                {"source": src, "observed_at": remap[key]},
                                separators=(",", ":"),
                            )
                            self._conn.execute(
                                """
                                UPDATE threads SET reply_count_reported_source=?
                                WHERE channel_id=? AND thread_ts=?
                                """,
                                (new_src, tr["channel_id"], tr["thread_ts"]),
                            )

        # Ensure threads.reply_count_last_seen accounts for coalesced last_seen watermarks.
        self._conn.execute(
            """
            UPDATE threads SET reply_count_last_seen = (
              SELECT MAX(COALESCE(NULLIF(o.last_seen, ''), o.observed_at))
              FROM thread_observations o
              WHERE o.channel_id=threads.channel_id
                AND o.thread_ts=threads.thread_ts
                AND o.reply_count IS NOT NULL
            )
            WHERE (
              SELECT MAX(COALESCE(NULLIF(o.last_seen, ''), o.observed_at))
              FROM thread_observations o
              WHERE o.channel_id=threads.channel_id
                AND o.thread_ts=threads.thread_ts
                AND o.reply_count IS NOT NULL
            ) > COALESCE(reply_count_last_seen, '')
            """
        )

        for k, v in (
            ("thread_observations_coalesce_v9", "1"),
            ("thread_observations_coalesce_v9_merged", str(merged)),
            ("thread_observations_coalesce_v9_zero_cleared", str(zero_cleared)),
        ):
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (k, v),
            )
        self._conn.commit()

    def _migrate_issue23_schema(self) -> None:
        """Schema v10: chimera repair, ingested_at, snapshot status (issue #23)."""
        if self.get_meta("issue23_observation_integrity_v10") != "1":
            self._migrate_issue23_schema_main()
        # Additive follow-up: normalize legacy bare-second ISO so lexical order
        # matches padded stamps written by pipeline/repo ``_utc_now``.
        self._normalize_bare_iso_timestamps_v10()

    def _migrate_issue23_schema_main(self) -> None:
        """One-shot v10 repair/backfill (idempotent via meta flag)."""
        # Best-effort local backup before destructive observation repair.
        # Hold a locked migrate marker for the full repair so housekeeping
        # cannot race past the default one-hour activity window.
        backup_path = ""
        migrate_marker: Any | None = None
        with contextlib.suppress(Exception):
            from slack_cache_mcp.backup import backup_archive
            from slack_cache_mcp.housekeeping import begin_migrate_marker

            db_path = Path(self._conn.execute("PRAGMA database_list").fetchone()[2] or "")
            if db_path.is_file():
                migrate_marker = begin_migrate_marker(db_path.parent)
                backups_dir = db_path.parent / "backups"
                result = backup_archive(db_path, backups_dir)
                if result.get("ok"):
                    backup_path = str(result.get("path") or "")

        try:
            # Additive columns
            msg_cols = {
                row[1] for row in self._conn.execute("PRAGMA table_info(messages)").fetchall()
            }
            if msg_cols and "ingested_at" not in msg_cols:
                self._conn.execute(
                    "ALTER TABLE messages ADD COLUMN ingested_at TEXT NOT NULL DEFAULT ''"
                )
            ver_cols = {
                row[1]
                for row in self._conn.execute("PRAGMA table_info(message_versions)").fetchall()
            }
            if ver_cols and "ingested_at" not in ver_cols:
                self._conn.execute(
                    "ALTER TABLE message_versions ADD COLUMN ingested_at TEXT NOT NULL DEFAULT ''"
                )
            sight_cols = {
                row[1]
                for row in self._conn.execute("PRAGMA table_info(message_sightings)").fetchall()
            }
            if sight_cols and "ingested_at" not in sight_cols:
                self._conn.execute(
                    "ALTER TABLE message_sightings ADD COLUMN ingested_at TEXT NOT NULL DEFAULT ''"
                )
            snap_cols = {
                row[1] for row in self._conn.execute("PRAGMA table_info(snapshots)").fetchall()
            }
            if snap_cols and "status" not in snap_cols:
                self._conn.execute(
                    "ALTER TABLE snapshots ADD COLUMN status TEXT NOT NULL DEFAULT 'ok'"
                )

            # Backfill ingested_at from change_log seq order / nearest monotonic neighbour HLC.
            ingested_backfilled = self._backfill_ingested_at_v10()

            # Abort unfinished snapshots from prior crashes.
            aborted = self._conn.execute(
                """
                UPDATE snapshots
                SET finished_at=COALESCE(finished_at, started_at),
                    status='aborted',
                    stats_json=CASE
                      WHEN json_valid(stats_json)
                      THEN json_set(stats_json, '$.abort_reason', 'unfinished_at_v10_migration')
                      ELSE json_object('abort_reason', 'unfinished_at_v10_migration')
                    END
                WHERE finished_at IS NULL AND COALESCE(status, 'ok') != 'aborted'
                """
            ).rowcount

            # Ensure orphan snapshot ids referenced by sightings exist.
            orphan_inserted = 0
            for col in ("first_snapshot_id", "last_snapshot_id"):
                if col not in sight_cols and col not in {
                    row[1]
                    for row in self._conn.execute(
                        "PRAGMA table_info(message_sightings)"
                    ).fetchall()
                }:
                    continue
                orphans = self._conn.execute(
                    f"""
                    SELECT DISTINCT ms.{col} AS sid
                    FROM message_sightings ms
                    WHERE ms.{col} IS NOT NULL AND ms.{col} != ''
                      AND NOT EXISTS (
                        SELECT 1 FROM snapshots s WHERE s.snapshot_id = ms.{col}
                      )
                    """
                ).fetchall()
                for o in orphans:
                    sid = str(o["sid"])
                    # Prefer a real source_id; fall back to any device source.
                    src = self._conn.execute(
                        "SELECT source_id FROM sources ORDER BY first_seen ASC LIMIT 1"
                    ).fetchone()
                    if src is None:
                        continue
                    self._conn.execute(
                        """
                        INSERT OR IGNORE INTO snapshots(
                          snapshot_id, source_id, started_at, finished_at, trigger,
                          stats_json, status
                        ) VALUES (?, ?, ?, ?, 'recovered_orphan', ?, 'aborted')
                        """,
                        (
                            sid,
                            src["source_id"],
                            _utc_now(),
                            _utc_now(),
                            json.dumps(
                                {
                                    "abort_reason": "orphan_sighting_ref",
                                    "recovered_at_v10": True,
                                },
                                separators=(",", ":"),
                            ),
                        ),
                    )
                    orphan_inserted += 1

            # Delete chimera raw-source observation rows (both v5 + strengthened invariants).
            deleted = self._delete_chimera_thread_observations_v10()

            for k, v in (
                ("issue23_observation_integrity_v10", "1"),
                ("issue23_v10_backup_path", backup_path),
                ("issue23_v10_chimeras_deleted", str(deleted)),
                ("issue23_v10_ingested_at_backfilled", str(ingested_backfilled)),
                ("issue23_v10_snapshots_aborted", str(aborted)),
                ("issue23_v10_orphan_snapshots_inserted", str(orphan_inserted)),
                ("issue23_needs_observation_rederive", "1"),
            ):
                self._conn.execute(
                    """
                    INSERT INTO meta(key, value) VALUES (?, ?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    """,
                    (k, v),
                )
            # Schedule grace-period prune of the migrate backup (missing path is fine).
            with contextlib.suppress(Exception):
                from slack_cache_mcp.config import Settings
                from slack_cache_mcp.housekeeping import set_migrate_backup_prune_after

                _grace = getattr(self, "_backup_migrate_grace_hours", None)
                if _grace is None:
                    _grace = Settings().backup_migrate_grace_hours
                set_migrate_backup_prune_after(
                    self._conn,
                    meta_key="issue23_v10_backup_path",
                    grace_hours=float(_grace),
                )
            self._conn.commit()
        finally:
            if migrate_marker is not None:
                with contextlib.suppress(Exception):
                    from slack_cache_mcp.housekeeping import end_migrate_marker

                    end_migrate_marker(migrate_marker)

    def _normalize_thread_observation_iso_pks(self) -> int:
        """Pad ``observed_at`` PK values, merging collisions into the padded row."""
        cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(thread_observations)").fetchall()
        }
        if not cols:
            return 0
        changed = 0
        collisions = self._conn.execute(
            """
            SELECT b.channel_id, b.thread_ts, b.observed_at, b.source,
                   b.first_seen, b.last_seen, b.sightings,
                   b.reply_count AS b_rc, b.latest_reply AS b_lr,
                   b.reply_users_json AS b_ru,
                   p.observed_at AS padded_oa,
                   p.first_seen AS p_first, p.last_seen AS p_last, p.sightings AS p_sightings,
                   p.reply_count AS p_rc, p.latest_reply AS p_lr,
                   p.reply_users_json AS p_ru
            FROM thread_observations b
            JOIN thread_observations p
              ON p.channel_id=b.channel_id AND p.thread_ts=b.thread_ts AND p.source=b.source
             AND p.observed_at = substr(b.observed_at, 1, 19) || '.000000Z'
            WHERE b.observed_at GLOB ?
            """,
            (_BARE_ISO_Z_GLOB,),
        ).fetchall()
        for row in collisions:
            bare_oa = str(row["observed_at"])
            padded_oa = str(row["padded_oa"])
            # Pad before lexical min/max so bare ``…:17Z`` cannot beat ``…:17.000001Z``.
            fs = min(
                _pad_bare_iso_z(str(row["first_seen"] or bare_oa)),
                _pad_bare_iso_z(str(row["p_first"] or padded_oa)),
            )
            ls = max(
                _pad_bare_iso_z(str(row["last_seen"] or bare_oa)),
                _pad_bare_iso_z(str(row["p_last"] or padded_oa)),
            )
            bare_sg = max(1, int(row["sightings"] or 1))
            pad_sg = max(1, int(row["p_sightings"] or 1))
            sg = bare_sg + pad_sg
            # Preserve observation evidence: prefer a complete (rc, lr) pair;
            # never invent a chimera by cross-filling from both sides.
            b_rc, b_lr, b_ru = row["b_rc"], row["b_lr"], row["b_ru"]
            p_rc, p_lr, p_ru = row["p_rc"], row["p_lr"], row["p_ru"]
            bare_complete = b_rc is not None and bool(b_lr)
            pad_complete = p_rc is not None and bool(p_lr)
            if pad_complete and not bare_complete:
                m_rc, m_lr, m_ru = p_rc, p_lr, p_ru
            elif bare_complete and not pad_complete:
                m_rc, m_lr, m_ru = b_rc, b_lr, b_ru
            elif bare_complete and pad_complete:
                # Keep the chosen pair and its users together (no cross-row mix).
                m_rc, m_lr, m_ru = p_rc, p_lr, p_ru
            else:
                m_rc = p_rc if p_rc is not None else b_rc
                m_lr = p_lr if p_lr else b_lr
                m_ru = p_ru if p_ru else b_ru
                # Reject cross-fill chimera when each side supplies a different field.
                if (b_rc is not None and p_rc is None and b_lr is None and p_lr) or (
                    p_rc is not None and b_rc is None and p_lr is None and b_lr
                ):
                    m_rc, m_lr, m_ru = p_rc, p_lr, p_ru
            self._conn.execute(
                """
                UPDATE thread_observations
                SET first_seen=?, last_seen=?, sightings=?,
                    reply_count=?, latest_reply=?, reply_users_json=?
                WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                """,
                (
                    fs,
                    ls,
                    sg,
                    m_rc,
                    m_lr,
                    m_ru,
                    row["channel_id"],
                    row["thread_ts"],
                    padded_oa,
                    row["source"],
                ),
            )
            # Remap child sightings from bare run key to padded, merging counts.
            remapped_kids = 0
            if {"run_observed_at", "sighting_at", "sighting_count"} <= {
                c[1]
                for c in self._conn.execute(
                    "PRAGMA table_info(thread_observation_sightings)"
                ).fetchall()
            }:
                bare_kids = self._conn.execute(
                    """
                    SELECT sighting_at, sighting_count
                    FROM thread_observation_sightings
                    WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                    """,
                    (row["channel_id"], row["thread_ts"], row["source"], bare_oa),
                ).fetchall()
                for kid in bare_kids:
                    padded_sa = _pad_bare_iso_z(str(kid["sighting_at"]))
                    cnt = max(1, int(kid["sighting_count"] or 1))
                    self._conn.execute(
                        """
                        INSERT INTO thread_observation_sightings(
                          channel_id, thread_ts, source, run_observed_at,
                          sighting_at, sighting_count
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        ON CONFLICT(channel_id, thread_ts, source, run_observed_at, sighting_at)
                        DO UPDATE SET
                          sighting_count = sighting_count + excluded.sighting_count
                        """,
                        (
                            row["channel_id"],
                            row["thread_ts"],
                            row["source"],
                            padded_oa,
                            padded_sa,
                            cnt,
                        ),
                    )
                    remapped_kids += 1
                self._conn.execute(
                    """
                    DELETE FROM thread_observation_sightings
                    WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                    """,
                    (row["channel_id"], row["thread_ts"], row["source"], bare_oa),
                )
                # Reconcile child ledger to the merged parent aggregate. Remapped
                # bare children alone can under-count when the padded parent had
                # aggregate sightings but no child rows (or vice versa).
                pad_kids = self._conn.execute(
                    """
                    SELECT COALESCE(SUM(sighting_count), 0) AS total
                    FROM thread_observation_sightings
                    WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                    """,
                    (row["channel_id"], row["thread_ts"], row["source"], padded_oa),
                ).fetchone()
                child_total = int(pad_kids["total"] or 0) if pad_kids else 0
                missing = sg - child_total
                if missing > 0:
                    self._conn.execute(
                        """
                        INSERT INTO thread_observation_sightings(
                          channel_id, thread_ts, source, run_observed_at,
                          sighting_at, sighting_count
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        ON CONFLICT(channel_id, thread_ts, source, run_observed_at, sighting_at)
                        DO UPDATE SET
                          sighting_count = sighting_count + excluded.sighting_count
                        """,
                        (
                            row["channel_id"],
                            row["thread_ts"],
                            row["source"],
                            padded_oa,
                            fs,
                            missing,
                        ),
                    )
            self._conn.execute(
                """
                DELETE FROM thread_observations
                WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                """,
                (row["channel_id"], row["thread_ts"], bare_oa, row["source"]),
            )
            changed += 1

        changed += self._conn.execute(
            """
            UPDATE thread_observations
            SET observed_at = substr(observed_at, 1, 19) || '.000000Z'
            WHERE observed_at GLOB ?
            """,
            (_BARE_ISO_Z_GLOB,),
        ).rowcount
        return changed

    def _normalize_thread_sighting_iso_pks(self) -> int:
        """Pad sighting PK timestamps, merging ``sighting_count`` on collisions."""
        cols = {
            row[1]
            for row in self._conn.execute(
                "PRAGMA table_info(thread_observation_sightings)"
            ).fetchall()
        }
        if not {"run_observed_at", "sighting_at", "sighting_count"} <= cols:
            return 0
        changed = 0
        bare_rows = self._conn.execute(
            """
            SELECT channel_id, thread_ts, source, run_observed_at, sighting_at, sighting_count
            FROM thread_observation_sightings
            WHERE run_observed_at GLOB ? OR sighting_at GLOB ?
            """,
            (_BARE_ISO_Z_GLOB, _BARE_ISO_Z_GLOB),
        ).fetchall()
        for row in bare_rows:
            padded_roa = _pad_bare_iso_z(str(row["run_observed_at"]))
            padded_sa = _pad_bare_iso_z(str(row["sighting_at"]))
            bare_roa = str(row["run_observed_at"])
            bare_sa = str(row["sighting_at"])
            if padded_roa == bare_roa and padded_sa == bare_sa:
                continue
            cnt = max(1, int(row["sighting_count"] or 1))
            self._conn.execute(
                """
                INSERT INTO thread_observation_sightings(
                  channel_id, thread_ts, source, run_observed_at,
                  sighting_at, sighting_count
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(channel_id, thread_ts, source, run_observed_at, sighting_at)
                DO UPDATE SET
                  sighting_count = sighting_count + excluded.sighting_count
                """,
                (
                    row["channel_id"],
                    row["thread_ts"],
                    row["source"],
                    padded_roa,
                    padded_sa,
                    cnt,
                ),
            )
            self._conn.execute(
                """
                DELETE FROM thread_observation_sightings
                WHERE channel_id=? AND thread_ts=? AND source=?
                  AND run_observed_at=? AND sighting_at=?
                """,
                (
                    row["channel_id"],
                    row["thread_ts"],
                    row["source"],
                    bare_roa,
                    bare_sa,
                ),
            )
            changed += 1
        return changed

    def _backfill_ingested_at_v10(self) -> int:
        """Fill ingested_at as MIN(local HLC wall time, first_seen seed).

        Walks local message_version change_log in seq order and keeps the
        earliest wall time (``ingested_at > ?``). P1-4 / issue #25: capture
        first_seen must not leave a later write-time cursor that hides early
        history from ``whats_new``. Later v11 rebackfill applies the same MIN
        with an explicit local-capture filter.
        """
        # Seed empty ingested_at from first_seen as a baseline.
        self._conn.execute(
            """
            UPDATE messages
            SET ingested_at=CASE
              WHEN ingested_at IS NULL OR ingested_at='' THEN first_seen
              ELSE ingested_at
            END
            """
        )
        self._conn.execute(
            """
            UPDATE message_versions
            SET ingested_at=CASE
              WHEN ingested_at IS NULL OR ingested_at='' THEN first_seen
              ELSE ingested_at
            END
            """
        )
        self._conn.execute(
            """
            UPDATE message_sightings
            SET ingested_at=CASE
              WHEN ingested_at IS NULL OR ingested_at='' THEN first_seen
              ELSE ingested_at
            END
            """
        )
        # Prefer change_log HLC wall time ordered by seq for message_version entities.
        # Restrict to local capture profile kinds (issue #25 Copilot R3).
        updated = 0
        rows = self._conn.execute(
            f"""
            SELECT cl.seq, cl.hlc, cl.entity_key, cl.payload_json
            FROM change_log cl
            WHERE cl.entity='message_version'
              AND EXISTS (
                SELECT 1 FROM sources s
                WHERE s.device_id=cl.device_id
                  AND s.kind IN ({_LOCAL_CAPTURE_KIND_SQL})
              )
            ORDER BY cl.seq ASC
            """
        ).fetchall()
        prev_monotonic_iso: str | None = None
        for r in rows:
            hlc = str(r["hlc"] or "")
            iso = _hlc_wall_to_iso(hlc) or prev_monotonic_iso
            if iso is None:
                continue
            if prev_monotonic_iso and iso < prev_monotonic_iso:
                iso = prev_monotonic_iso
            prev_monotonic_iso = iso
            key = str(r["entity_key"] or "")
            parts = key.split("|")
            if len(parts) < 3:
                with contextlib.suppress(TypeError, json.JSONDecodeError):
                    payload = json.loads(r["payload_json"] or "{}")
                    if isinstance(payload, dict):
                        parts = [
                            str(payload.get("channel_id") or ""),
                            str(payload.get("ts") or ""),
                            str(payload.get("content_sha256") or ""),
                        ]
            if len(parts) < 3 or not parts[0] or not parts[1]:
                continue
            channel_id, ts, sha = parts[0], parts[1], parts[2]
            cur = self._conn.execute(
                """
                UPDATE messages SET ingested_at=?
                WHERE channel_id=? AND ts=?
                  AND (ingested_at='' OR ingested_at IS NULL OR ingested_at > ?)
                """,
                (iso, channel_id, ts, iso),
            )
            updated += int(cur.rowcount or 0)
            if sha:
                self._conn.execute(
                    """
                    UPDATE message_versions SET ingested_at=?
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                      AND (ingested_at='' OR ingested_at IS NULL OR ingested_at > ?)
                    """,
                    (iso, channel_id, ts, sha, iso),
                )
        # Repair non-monotonic change_log HLC in seq order.
        self._repair_change_log_hlc_monotonic_v10()
        return updated

    def _migrate_issue25_schema(self) -> None:
        """Schema v11: leftover chimera/lag cleanup, ingested_at MIN, orphans (issue #25)."""
        if self.get_meta("issue25_observation_integrity_v11") == "1":
            # Archives that completed v11 before R23 still need a one-shot
            # multi-version reproject (hist-inflated projections stay stale).
            if self.get_meta("issue25_multi_version_reprojected") is None:
                n = self._reproject_multi_version_messages_v11()
                self._conn.execute(
                    """
                    INSERT INTO meta(key, value) VALUES (?, ?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    """,
                    ("issue25_multi_version_reprojected", str(n)),
                )
                self._conn.commit()
            return
        # Best-effort local backup before destructive observation/change-log repair.
        # v10 archives skip the v10 backup path, so v11 must take its own snapshot.
        # Hold a locked migrate marker for the full repair window.
        backup_path = ""
        migrate_marker: Any | None = None
        with contextlib.suppress(Exception):
            from slack_cache_mcp.backup import backup_archive
            from slack_cache_mcp.housekeeping import begin_migrate_marker

            db_path = Path(self._conn.execute("PRAGMA database_list").fetchone()[2] or "")
            if db_path.is_file():
                migrate_marker = begin_migrate_marker(db_path.parent)
                backups_dir = db_path.parent / "backups"
                # Distinct v11 label so a same-second v10 backup is not overwritten.
                result = backup_archive(db_path, backups_dir, label="v11")
                if result.get("ok"):
                    backup_path = str(result.get("path") or "")
        try:
            deleted = self._delete_chimera_and_lag_observations_v11()
            ingested_fixed = self._rebackfill_ingested_at_min_v11()
            orphans_fixed = self._repair_orphan_snapshot_refs_v11()
            hlc_fixed = self._repair_change_log_hlc_monotonic_v10()
            rehashed = self._rehash_change_log_canonical_identity_v11()
            # Selection rules changed under v11 (live_selection_last_seen); rebuild
            # multi-version projections + search docs before the completion marker
            # so reads are not stuck on a hist-inflated winner (R23 #1).
            reprojected = self._reproject_multi_version_messages_v11()
            for k, v in (
                ("issue25_observation_integrity_v11", "1"),
                ("issue25_v11_backup_path", backup_path),
                ("issue25_chimeras_deleted", str(deleted)),
                ("issue25_ingested_at_rebackfilled", str(ingested_fixed)),
                ("issue25_orphan_snapshots_repaired", str(orphans_fixed)),
                ("issue25_hlc_monotonic_fixed", str(hlc_fixed)),
                ("issue25_change_log_rehashed", str(rehashed)),
                ("issue25_multi_version_reprojected", str(reprojected)),
            ):
                self._conn.execute(
                    """
                    INSERT INTO meta(key, value) VALUES (?, ?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    """,
                    (k, v),
                )
            # Grace prune: meta path may later be missing; housekeeping tolerates that.
            with contextlib.suppress(Exception):
                from slack_cache_mcp.config import Settings
                from slack_cache_mcp.housekeeping import set_migrate_backup_prune_after

                _grace = getattr(self, "_backup_migrate_grace_hours", None)
                if _grace is None:
                    _grace = Settings().backup_migrate_grace_hours
                set_migrate_backup_prune_after(
                    self._conn,
                    meta_key="issue25_v11_backup_path",
                    grace_hours=float(_grace),
                )
            self._conn.commit()
        finally:
            if migrate_marker is not None:
                with contextlib.suppress(Exception):
                    from slack_cache_mcp.housekeeping import end_migrate_marker

                    end_migrate_marker(migrate_marker)

    def _migrate_issue29_schema(self) -> None:
        """Schema v12: IDB record/generation identity on thread observations (issue #29).

        Cheap additive migration: ``thread_observations`` is small (~9k rows on
        real archives). No change_log rewrite — unlike v11 rehash.
        """
        if self.get_meta("issue29_generation_identity_v12") == "1":
            return
        print(
            "slackcache: schema v12 — adding thread_observations.generation_id (issue #29)...",
            file=sys.stderr,
            flush=True,
        )
        t0 = time.perf_counter()
        cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(thread_observations)").fetchall()
        }
        if cols and "generation_id" not in cols:
            self._conn.execute("ALTER TABLE thread_observations ADD COLUMN generation_id TEXT")
        self._conn.execute(
            """
            CREATE INDEX IF NOT EXISTS thread_observations_generation
              ON thread_observations(channel_id, thread_ts, source, generation_id)
              WHERE generation_id IS NOT NULL
            """
        )
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            ("issue29_generation_identity_v12", "1"),
        )
        self._conn.commit()
        elapsed = time.perf_counter() - t0
        print(
            f"slackcache: schema v12 generation_id ready in {elapsed:.1f}s",
            file=sys.stderr,
            flush=True,
        )

    def _reproject_multi_version_messages_v11(self) -> int:
        """Rebuild projections for messages with rival versions (issue #25 R23 #1)."""
        rows = self._conn.execute(
            """
            SELECT channel_id, ts FROM message_versions
            GROUP BY channel_id, ts
            HAVING COUNT(*) > 1
            ORDER BY channel_id, ts
            """
        ).fetchall()
        count = 0
        for i, r in enumerate(rows, 1):
            channel_id = str(r["channel_id"])
            ts = str(r["ts"])
            meta = self.reproject_message(channel_id, ts, commit=False)
            if meta is None:
                continue
            self.refresh_message_search_docs(
                channel_id,
                ts,
                previous_thread_ts=meta.get("previous_thread_ts"),
                is_new_msg=bool(meta.get("is_new_msg")),
                commit=False,
            )
            count += 1
            if i % 200 == 0:
                self._conn.commit()
        return count

    def _migrate_edit_artifacts(self) -> None:
        """Mark phantom edit-stamp rows as is_edit_artifact=1 (idempotent).

        Strict match (issue #12 P0-1): same channel; ``ts`` equals a peer's current
        *or historical* ``edited_ts`` (any ``message_versions`` row); same user
        (peer message author *or* ``edited.user`` on that version); empty text;
        no files/blocks; subtype null.
        """
        candidates = self._conn.execute(
            """
            SELECT m.channel_id, m.ts, m.user_id, m.text, m.subtype, m.has_files,
                   m.rowid AS m_rowid
            FROM messages m
            WHERE COALESCE(m.is_edit_artifact, 0)=0
              AND (m.subtype IS NULL OR m.subtype='')
              AND (m.text IS NULL OR m.text='')
              AND COALESCE(m.has_files, 0)=0
              AND (
                EXISTS (
                  SELECT 1 FROM messages o
                  WHERE o.channel_id=m.channel_id
                    AND o.edited_ts=m.ts
                    AND o.ts!=m.ts
                    AND (
                      (o.user_id IS NULL AND m.user_id IS NULL)
                      OR o.user_id=m.user_id
                    )
                    AND COALESCE(o.is_edit_artifact, 0)=0
                )
                OR EXISTS (
                  SELECT 1 FROM message_versions v
                  WHERE v.channel_id=m.channel_id
                    AND v.edited_ts=m.ts
                    AND v.ts!=m.ts
                    AND COALESCE(v.is_edit_artifact, 0)=0
                    AND (
                      (v.user_id IS NULL AND m.user_id IS NULL)
                      OR v.user_id=m.user_id
                      OR (
                        m.user_id IS NOT NULL
                        AND json_extract(v.raw_json, '$.edited.user')=m.user_id
                      )
                    )
                )
              )
            """
        ).fetchall()
        marked = 0
        for row in candidates:
            # Confirm no blocks/files in any version raw
            vers = self._conn.execute(
                """
                SELECT raw_json FROM message_versions
                WHERE channel_id=? AND ts=?
                """,
                (row["channel_id"], row["ts"]),
            ).fetchall()
            if any(_raw_has_blocks_or_files(v["raw_json"]) for v in vers):
                continue
            self._mark_edit_artifact(row["channel_id"], row["ts"])
            marked += 1
        # Always refresh meta so re-runs stay idempotent and report cumulative total.
        total = self._conn.execute(
            "SELECT COUNT(*) AS c FROM messages WHERE COALESCE(is_edit_artifact,0)=1"
        ).fetchone()["c"]
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('edit_artifact_migration_count', ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (str(total),),
        )
        # Keep marked count available for tests that inspect the last pass.
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('edit_artifact_migration_last_pass', ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (str(marked),),
        )

    def _queue_thread_doc_rebuild(self, channel_id: str, thread_ts: str) -> None:
        """Durably queue a thread search-doc rebuild (survives failed attempts)."""
        key = f"{channel_id}|{thread_ts}"
        raw = self.get_meta("pending_thread_doc_rebuilds") or "[]"
        try:
            pending = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            pending = []
        if not isinstance(pending, list):
            pending = []
        if key not in pending:
            pending.append(key)
        self.set_meta("pending_thread_doc_rebuilds", json.dumps(pending), commit=False)

    def _drain_pending_thread_doc_rebuilds(self) -> None:
        """Rebuild queued thread docs; keep failures queued for the next open."""
        raw = self.get_meta("pending_thread_doc_rebuilds") or "[]"
        try:
            pending = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            pending = []
        if not isinstance(pending, list) or not pending:
            return
        remaining: list[str] = []
        for key in pending:
            if not isinstance(key, str) or "|" not in key:
                continue
            channel_id, thread_ts = key.split("|", 1)
            try:
                from slack_cache_mcp.search.docs import SearchDocsBuilder

                SearchDocsBuilder(self)._upsert_thread_doc(channel_id, thread_ts)  # noqa: SLF001
            except Exception:
                remaining.append(key)
        self.set_meta("pending_thread_doc_rebuilds", json.dumps(remaining), commit=False)

    def _backfill_thread_coverage(self) -> None:
        """One-shot: recompute coverage_state for every thread after schema v6."""
        done = self.get_meta("thread_coverage_backfill_v6")
        if done == "1":
            return
        rows = self._conn.execute("SELECT channel_id, thread_ts FROM threads").fetchall()
        for row in rows:
            self._refresh_thread_coverage(row["channel_id"], row["thread_ts"])
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('thread_coverage_backfill_v6', '1')
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """
        )

    def _backfill_reply_count_reresolve_v7(self) -> None:
        """One-shot: re-resolve reply_count_reported from observations (schema v7)."""
        if self.get_meta("reply_count_reresolve_v7") == "1":
            return
        rows = self._conn.execute("SELECT channel_id, thread_ts FROM threads").fetchall()
        for row in rows:
            self._reresolve_thread_reply_meta(row["channel_id"], row["thread_ts"])
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('reply_count_reresolve_v7', '1')
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """
        )

    def _backfill_thread_coverage_v7(self) -> None:
        """One-shot: recompute coverage including no_replies (schema v7)."""
        if self.get_meta("thread_coverage_backfill_v7") == "1":
            return
        rows = self._conn.execute("SELECT channel_id, thread_ts FROM threads").fetchall()
        for row in rows:
            self._refresh_thread_coverage(row["channel_id"], row["thread_ts"])
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('thread_coverage_backfill_v7', '1')
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """
        )

    def _backfill_message_version_rehash_dedupe_v7(self) -> None:
        """Rehash message_versions with tightened content_sha256; merge collisions.

        Issue #15 P1-6: older hashes included username / whisper_* / attachment
        fallback noise. Recompute from raw_json; when multiple rows canonicalize
        to the same sha for one (channel_id, ts), keep one (prefer higher
        source_rank, then later last_seen), retarget sightings, delete losers,
        and reproject version_count.
        """
        if self.get_meta("message_version_rehash_dedupe_v7") == "1":
            return
        from slack_cache_mcp.ingest.hashing import content_sha256 as _content_sha256

        keys = self._conn.execute(
            "SELECT DISTINCT channel_id, ts FROM message_versions ORDER BY channel_id, ts"
        ).fetchall()
        merged = 0
        rehashed = 0
        batch = 0
        for key in keys:
            channel_id = key["channel_id"]
            ts = key["ts"]
            rows = self._conn.execute(
                """
                SELECT channel_id, ts, content_sha256, source_rank, first_seen, last_seen,
                       edited_ts, is_deletion, is_partial, is_edit_artifact, user_id,
                       thread_ts, subtype, text, search_text, raw_json, reply_count,
                       latest_reply
                FROM message_versions WHERE channel_id=? AND ts=?
                """,
                (channel_id, ts),
            ).fetchall()
            if not rows:
                continue
            by_new: dict[str, list[sqlite3.Row]] = {}
            for r in rows:
                try:
                    raw = json.loads(r["raw_json"])
                except (TypeError, json.JSONDecodeError):
                    raw = {}
                if not isinstance(raw, dict):
                    raw = {}
                new_sha = _content_sha256(raw)
                by_new.setdefault(new_sha, []).append(r)
            for new_sha, group in by_new.items():
                # Prefer a row that already stores new_sha; else best provenance.
                keeper = max(
                    group,
                    key=lambda r: (
                        1 if r["content_sha256"] == new_sha else 0,
                        int(r["source_rank"] or 0),
                        str(r["last_seen"] or ""),
                        str(r["first_seen"] or ""),
                    ),
                )
                losers = [r for r in group if r["content_sha256"] != keeper["content_sha256"]]
                for loser in losers:
                    self.record_content_sha_alias(
                        channel_id,
                        ts,
                        str(loser["content_sha256"]),
                        str(keeper["content_sha256"]),
                    )
                    self._retarget_message_sightings(
                        channel_id,
                        ts,
                        old_sha=loser["content_sha256"],
                        new_sha=keeper["content_sha256"],
                    )
                    # Fold provenance windows onto keeper.
                    self._conn.execute(
                        """
                        UPDATE message_versions SET
                          first_seen=MIN(first_seen, ?),
                          last_seen=MAX(last_seen, ?),
                          source_rank=MAX(source_rank, ?),
                          is_partial=MIN(is_partial, ?),
                          is_deletion=MAX(is_deletion, ?),
                          is_edit_artifact=MAX(is_edit_artifact, ?),
                          reply_count=COALESCE(reply_count, ?),
                          latest_reply=COALESCE(latest_reply, ?)
                        WHERE channel_id=? AND ts=? AND content_sha256=?
                        """,
                        (
                            loser["first_seen"],
                            loser["last_seen"],
                            int(loser["source_rank"] or 0),
                            int(loser["is_partial"] or 0),
                            int(loser["is_deletion"] or 0),
                            int(loser["is_edit_artifact"] or 0),
                            loser["reply_count"],
                            loser["latest_reply"],
                            channel_id,
                            ts,
                            keeper["content_sha256"],
                        ),
                    )
                    self._conn.execute(
                        """
                        DELETE FROM message_versions
                        WHERE channel_id=? AND ts=? AND content_sha256=?
                        """,
                        (channel_id, ts, loser["content_sha256"]),
                    )
                    merged += 1
                # Refresh keeper row after merges (sha may still be old).
                keeper_sha = keeper["content_sha256"]
                if losers:
                    refreshed = self._conn.execute(
                        """
                        SELECT content_sha256, source_rank, first_seen, last_seen
                        FROM message_versions
                        WHERE channel_id=? AND ts=? AND content_sha256=?
                        """,
                        (channel_id, ts, keeper_sha),
                    ).fetchone()
                    if refreshed:
                        keeper_sha = refreshed["content_sha256"]
                if keeper_sha != new_sha:
                    # Rename keeper sha → new_sha (no collision left in this group).
                    self.record_content_sha_alias(channel_id, ts, str(keeper_sha), str(new_sha))
                    # Retarget any prior loser→keeper aliases onto the final sha.
                    self._conn.execute(
                        """
                        UPDATE content_sha_aliases SET new_sha=?
                        WHERE channel_id=? AND ts=? AND new_sha=?
                        """,
                        (new_sha, channel_id, ts, keeper_sha),
                    )
                    self._retarget_message_sightings(
                        channel_id, ts, old_sha=keeper_sha, new_sha=new_sha
                    )
                    self._conn.execute(
                        """
                        UPDATE message_versions SET content_sha256=?
                        WHERE channel_id=? AND ts=? AND content_sha256=?
                        """,
                        (new_sha, channel_id, ts, keeper_sha),
                    )
                    self._conn.execute(
                        """
                        UPDATE messages SET current_sha256=?
                        WHERE channel_id=? AND ts=? AND current_sha256=?
                        """,
                        (new_sha, channel_id, ts, keeper_sha),
                    )
                    rehashed += 1
            # Always reproject so empty→unknown_attachment and file upserts apply
            # even when the content hash was already canonical.
            self.reproject_message(channel_id, ts, commit=False)
            batch += 1
            if batch % 200 == 0:
                self._conn.commit()
        self._rewrite_change_log_content_hashes()
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('message_version_rehash_dedupe_v7', '1')
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """
        )
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('message_version_rehash_dedupe_v7_merged', ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (str(merged),),
        )
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('message_version_rehash_dedupe_v7_rehashed', ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (str(rehashed),),
        )
        self._conn.commit()

    def _backfill_message_version_rehash_dedupe_v8(self) -> None:
        """Rehash message_versions with v8 canonical hashing + file enrichment dedupe.

        Runs independently of v7 flag so rows inserted between pre-deploy and
        restart (issue #17 P1-2) and unfiled↔filed pairs with identical
        non-file content are also collapsed cleanly.
        """
        if self.get_meta("message_version_rehash_dedupe_v8") == "1":
            return
        from slack_cache_mcp.ingest.hashing import (
            content_sha256 as _content_sha256,
        )
        from slack_cache_mcp.ingest.hashing import (
            content_sha256_without_files as _base_sha256,
        )
        from slack_cache_mcp.ingest.hashing import (
            message_file_ids as _msg_file_ids,
        )

        keys = self._conn.execute(
            "SELECT DISTINCT channel_id, ts FROM message_versions ORDER BY channel_id, ts"
        ).fetchall()
        merged = 0
        rehashed = 0
        file_enriched = 0
        batch = 0
        for key in keys:
            channel_id = key["channel_id"]
            ts = key["ts"]
            rows = self._conn.execute(
                """
                SELECT channel_id, ts, content_sha256, source_rank, first_seen, last_seen,
                       edited_ts, is_deletion, is_partial, is_edit_artifact, user_id,
                       thread_ts, subtype, text, search_text, raw_json, reply_count,
                       latest_reply
                FROM message_versions WHERE channel_id=? AND ts=?
                """,
                (channel_id, ts),
            ).fetchall()
            if not rows:
                continue

            by_new: dict[str, list[sqlite3.Row]] = {}
            parsed_raw: dict[str, dict[str, Any]] = {}
            for r in rows:
                try:
                    raw = json.loads(r["raw_json"])
                except (TypeError, json.JSONDecodeError):
                    raw = {}
                if not isinstance(raw, dict):
                    raw = {}
                sha = str(r["content_sha256"])
                parsed_raw[sha] = raw
                new_sha = _content_sha256(raw)
                by_new.setdefault(new_sha, []).append(r)

            surviving: list[tuple[str, dict[str, Any]]] = []
            for new_sha, group in by_new.items():
                keeper = max(
                    group,
                    key=lambda r: (
                        1 if r["content_sha256"] == new_sha else 0,
                        int(r["source_rank"] or 0),
                        0 if int(r["is_partial"] or 0) else 1,
                        str(r["last_seen"] or ""),
                        str(r["first_seen"] or ""),
                    ),
                )
                keeper_sha = str(keeper["content_sha256"])
                keeper_raw = parsed_raw.get(keeper_sha, {})
                for loser in group:
                    if str(loser["content_sha256"]) == keeper_sha:
                        continue
                    self._merge_version_rows(channel_id, ts, keeper_sha=keeper_sha, loser=loser)
                    merged += 1
                if keeper_sha != new_sha:
                    self.record_content_sha_alias(channel_id, ts, keeper_sha, new_sha)
                    self._conn.execute(
                        """
                        UPDATE content_sha_aliases SET new_sha=?
                        WHERE channel_id=? AND ts=? AND new_sha=?
                        """,
                        (new_sha, channel_id, ts, keeper_sha),
                    )
                    self._retarget_message_sightings(
                        channel_id, ts, old_sha=keeper_sha, new_sha=new_sha
                    )
                    self._conn.execute(
                        """
                        UPDATE message_versions SET content_sha256=?
                        WHERE channel_id=? AND ts=? AND content_sha256=?
                        """,
                        (new_sha, channel_id, ts, keeper_sha),
                    )
                    self._conn.execute(
                        """
                        UPDATE messages SET current_sha256=?
                        WHERE channel_id=? AND ts=? AND current_sha256=?
                        """,
                        (new_sha, channel_id, ts, keeper_sha),
                    )
                    keeper_sha = new_sha
                    rehashed += 1
                surviving.append((keeper_sha, keeper_raw))

            # Collapse unfiled <-> filed pairs with identical non-file canonical content.
            if len(surviving) > 1:
                current_rows = {
                    str(r["content_sha256"]): r
                    for r in self._conn.execute(
                        """
                        SELECT channel_id, ts, content_sha256, source_rank, first_seen,
                               last_seen, edited_ts, is_deletion, is_partial,
                               is_edit_artifact, user_id, thread_ts, subtype, text,
                               search_text, raw_json, reply_count, latest_reply
                        FROM message_versions WHERE channel_id=? AND ts=?
                        """,
                        (channel_id, ts),
                    ).fetchall()
                }
                by_base: dict[str, list[tuple[str, list[str]]]] = {}
                for sha, raw in surviving:
                    if sha not in current_rows:
                        continue
                    by_base.setdefault(_base_sha256(raw), []).append((sha, _msg_file_ids(raw)))
                for items in by_base.values():
                    unfiled = [sha for sha, fids in items if not fids]
                    filed = [sha for sha, fids in items if fids]
                    if not unfiled or not filed:
                        continue
                    target_sha = max(
                        filed,
                        key=lambda sha: (
                            int(current_rows[sha]["source_rank"] or 0),
                            0 if int(current_rows[sha]["is_partial"] or 0) else 1,
                            str(current_rows[sha]["last_seen"] or ""),
                        ),
                    )
                    for u_sha in unfiled:
                        u_row = current_rows.get(u_sha)
                        if u_row is None:
                            continue
                        self._merge_version_rows(channel_id, ts, keeper_sha=target_sha, loser=u_row)
                        file_enriched += 1

            self.reproject_message(channel_id, ts, commit=False)
            batch += 1
            if batch % 200 == 0:
                self._conn.commit()
        self._rewrite_change_log_content_hashes()
        for k, v in (
            ("message_version_rehash_dedupe_v8", "1"),
            ("message_version_rehash_dedupe_v8_merged", str(merged)),
            ("message_version_rehash_dedupe_v8_rehashed", str(rehashed)),
            ("message_version_rehash_dedupe_v8_file_enriched", str(file_enriched)),
        ):
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (k, v),
            )
        self._conn.commit()

    def _backfill_thread_provenance_v8(self) -> None:
        """One-shot v8: align threads provenance with thread_observations (issue #17 P2-3)."""
        if self.get_meta("thread_provenance_v8") == "1":
            return
        rows = self._conn.execute(
            """
            SELECT channel_id, thread_ts, reply_count_reported, replies_captured,
                   last_reply_ts, reply_users_json, reply_count_observed_at,
                   reply_count_last_seen, reply_count_reported_source, count_source
            FROM threads
            """
        ).fetchall()
        fixed = 0
        for row in rows:
            channel_id = str(row["channel_id"])
            thread_ts = str(row["thread_ts"])
            reported = int(row["reply_count_reported"] or 0)
            last_reply_ts = str(row["last_reply_ts"] or "")
            captured = int(
                self._conn.execute(
                    """
                    SELECT COUNT(*) AS c FROM messages
                    WHERE channel_id=? AND thread_ts=? AND ts!=?
                      AND COALESCE(is_edit_artifact, 0)=0
                    """,
                    (channel_id, thread_ts, thread_ts),
                ).fetchone()["c"]
            )
            obs_rows = self._conn.execute(
                """
                SELECT reply_count, latest_reply, reply_users_json, observed_at, source
                FROM thread_observations
                WHERE channel_id=? AND thread_ts=?
                """,
                (channel_id, thread_ts),
            ).fetchall()

            changed = False
            if captured > reported:
                reported = captured
                floor_latest, floor_obs_at = self._captured_floor_meta(
                    channel_id,
                    thread_ts,
                    fallback_last_reply=last_reply_ts or None,
                    fallback_obs_at=(
                        row["reply_count_last_seen"] or row["reply_count_observed_at"]
                    ),
                )
                obs_at = floor_obs_at or _utc_now()
                new_rep_src = self._upsert_synthetic_thread_observation(
                    channel_id,
                    thread_ts,
                    reply_count=reported,
                    latest_reply=floor_latest or (last_reply_ts or None),
                    reply_users_json=row["reply_users_json"],
                    observed_at=obs_at,
                    source="captured_floor",
                )
                self._conn.execute(
                    """
                    UPDATE threads
                    SET reply_count_reported=?,
                        count_source='captured_floor',
                        reply_count_reported_source=?,
                        reply_count_observed_at=COALESCE(
                            NULLIF(reply_count_observed_at, ''), ?
                        )
                    WHERE channel_id=? AND thread_ts=?
                    """,
                    (reported, new_rep_src, obs_at, channel_id, thread_ts),
                )
                changed = True

            # 1) Ensure reply_count_reported > 0 points to a matching observation row.
            if reported > 0:
                parsed_src: dict[str, Any] | None = None
                if row["reply_count_reported_source"]:
                    with contextlib.suppress(TypeError, json.JSONDecodeError):
                        cand = json.loads(str(row["reply_count_reported_source"]))
                        if isinstance(cand, dict):
                            parsed_src = cand
                src_matches = False
                if parsed_src:
                    for o in obs_rows:
                        if (
                            o["source"] == parsed_src.get("source")
                            and o["observed_at"] == parsed_src.get("observed_at")
                            and o["reply_count"] is not None
                            and int(o["reply_count"]) == reported
                        ):
                            expected_cs = (
                                str(o["source"])
                                if str(o["source"]) in _EXPLICIT_COUNT_SOURCES
                                else "observation"
                            )
                            if row["count_source"] == expected_cs:
                                src_matches = True
                            break

                if not src_matches:
                    matching_obs = [
                        o
                        for o in obs_rows
                        if o["reply_count"] is not None and int(o["reply_count"]) == reported
                    ]
                    if matching_obs:
                        best = max(
                            matching_obs,
                            key=lambda o: (
                                0 if str(o["source"]) == "captured_floor" else 1,
                                _ts_num(str(o["latest_reply"] or "")),
                                str(o["observed_at"] or ""),
                            ),
                        )
                        b_src = str(best["source"])
                        new_cs = b_src if b_src in _EXPLICIT_COUNT_SOURCES else "observation"
                        new_rep_src = json.dumps(
                            {"source": b_src, "observed_at": best["observed_at"]},
                            separators=(",", ":"),
                        )
                        self._conn.execute(
                            """
                            UPDATE threads
                            SET count_source=?,
                                reply_count_reported_source=?,
                                reply_count_observed_at=COALESCE(
                                    NULLIF(reply_count_observed_at, ''), ?
                                )
                            WHERE channel_id=? AND thread_ts=?
                            """,
                            (
                                new_cs,
                                new_rep_src,
                                best["observed_at"],
                                channel_id,
                                thread_ts,
                            ),
                        )
                        changed = True
                    elif captured >= reported:
                        floor_latest, floor_obs_at = self._captured_floor_meta(
                            channel_id,
                            thread_ts,
                            fallback_last_reply=last_reply_ts or None,
                            fallback_obs_at=(
                                row["reply_count_last_seen"] or row["reply_count_observed_at"]
                            ),
                        )
                        obs_at = floor_obs_at or _utc_now()
                        new_rep_src = self._upsert_synthetic_thread_observation(
                            channel_id,
                            thread_ts,
                            reply_count=reported,
                            latest_reply=floor_latest or (last_reply_ts or None),
                            reply_users_json=row["reply_users_json"],
                            observed_at=obs_at,
                            source="captured_floor",
                        )
                        self._conn.execute(
                            """
                            UPDATE threads
                            SET count_source='captured_floor',
                                reply_count_reported_source=?,
                                reply_count_observed_at=COALESCE(
                                    NULLIF(reply_count_observed_at, ''), ?
                                )
                            WHERE channel_id=? AND thread_ts=?
                            """,
                            (new_rep_src, obs_at, channel_id, thread_ts),
                        )
                        changed = True
                    else:
                        prev_cs = str(row["count_source"] or "")
                        src = (
                            prev_cs
                            if prev_cs in (_EXPLICIT_COUNT_SOURCES - {"captured_floor"})
                            else "recovered_backup"
                        )
                        max_obs = max(
                            (
                                str(o["observed_at"])
                                for o in obs_rows
                                if o["observed_at"] and not _is_epoch_seen_at(str(o["observed_at"]))
                            ),
                            default="",
                        )
                        obs_at = (
                            str(row["reply_count_observed_at"] or "")
                            or str(row["reply_count_last_seen"] or "")
                            or max_obs
                            or _utc_now()
                        )
                        if _is_epoch_seen_at(obs_at):
                            obs_at = max_obs or _utc_now()
                        new_rep_src = self._upsert_synthetic_thread_observation(
                            channel_id,
                            thread_ts,
                            reply_count=reported,
                            latest_reply=last_reply_ts or None,
                            reply_users_json=row["reply_users_json"],
                            observed_at=obs_at,
                            source=src,
                        )
                        self._conn.execute(
                            """
                            UPDATE threads
                            SET count_source=?,
                                reply_count_reported_source=?,
                                reply_count_observed_at=COALESCE(
                                    NULLIF(reply_count_observed_at, ''), ?
                                )
                            WHERE channel_id=? AND thread_ts=?
                            """,
                            (src, new_rep_src, obs_at, channel_id, thread_ts),
                        )
                        changed = True

            # 2) Ensure non-empty last_reply_ts appears on a thread_observations row.
            if last_reply_ts:
                has_lr = any(
                    o["latest_reply"] and _ts_num(str(o["latest_reply"])) >= _ts_num(last_reply_ts)
                    for o in obs_rows
                )
                if not has_lr:
                    cap_row = self._conn.execute(
                        """
                        SELECT last_seen FROM messages
                        WHERE channel_id=? AND thread_ts=? AND ts=?
                          AND COALESCE(is_edit_artifact, 0)=0
                        """,
                        (channel_id, thread_ts, last_reply_ts),
                    ).fetchone()
                    if (
                        cap_row
                        and cap_row["last_seen"]
                        and not _is_epoch_seen_at(str(cap_row["last_seen"]))
                    ):
                        lr_src = "captured_floor"
                        lr_obs_at = str(cap_row["last_seen"])
                    else:
                        lr_src = "recovered_backup"
                        max_obs = max(
                            (
                                str(o["observed_at"])
                                for o in obs_rows
                                if o["observed_at"] and not _is_epoch_seen_at(str(o["observed_at"]))
                            ),
                            default="",
                        )
                        lr_obs_at = (
                            str(row["reply_count_observed_at"] or "")
                            or str(row["reply_count_last_seen"] or "")
                            or max_obs
                            or _utc_now()
                        )
                        if _is_epoch_seen_at(lr_obs_at):
                            lr_obs_at = max_obs or _utc_now()
                    self._upsert_synthetic_thread_observation(
                        channel_id,
                        thread_ts,
                        reply_count=reported if reported > 0 else None,
                        latest_reply=last_reply_ts,
                        reply_users_json=row["reply_users_json"],
                        observed_at=lr_obs_at,
                        source=lr_src,
                    )
                    changed = True

            if changed:
                fixed += 1
        for k, v in (
            ("thread_provenance_v8", "1"),
            ("thread_provenance_v8_fixed", str(fixed)),
        ):
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (k, v),
            )
        self._conn.commit()

    def _rewrite_change_log_content_hashes(self) -> None:
        """Rewrite queued message_version/sighting change_log rows to canonical hashes."""

        from slack_cache_mcp.ingest.hashing import content_sha256 as _content_sha256
        from slack_cache_mcp.sync.outbox import payload_sha256 as _payload_sha256

        rows = self._conn.execute(
            """
            SELECT seq, device_id, entity, entity_key, op, payload_json, payload_sha256, hlc
            FROM change_log
            WHERE entity IN ('message_version', 'sighting')
            ORDER BY seq ASC
            """
        ).fetchall()
        remap: dict[tuple[str, str, str], str] = {}
        for r in rows:
            try:
                payload = json.loads(r["payload_json"] or "{}")
            except (TypeError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict):
                continue
            entity = str(r["entity"])
            channel_id = str(payload.get("channel_id") or "")
            ts = str(payload.get("ts") or "")
            old_sha = str(payload.get("content_sha256") or "")
            if not channel_id or not ts or not old_sha:
                continue
            new_sha = old_sha
            if entity == "message_version":
                raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
                if not isinstance(raw, dict):
                    raw = {}
                new_sha = _content_sha256(raw)
                if old_sha != new_sha:
                    remap[(channel_id, ts, old_sha)] = new_sha
            else:
                new_sha = self.resolve_content_sha256(channel_id, ts, old_sha, remap=remap)
            if new_sha == old_sha:
                continue
            new_payload = dict(payload)
            new_payload["content_sha256"] = new_sha
            if entity == "message_version":
                new_key = f"{channel_id}|{ts}|{new_sha}"
            else:
                device = str(payload.get("device_id") or r["device_id"])
                source = str(payload.get("source") or "sync")
                new_key = f"{channel_id}|{ts}|{new_sha}|{device}|{source}"
            new_payload_sha = _payload_sha256(new_payload)
            # A→B→A returns collide on canonical identity after rehash — salt
            # with HLC like v11 rather than dropping the later transition (R22 #3).
            clash = self._conn.execute(
                """
                SELECT 1 FROM change_log
                WHERE device_id=? AND entity=? AND entity_key=? AND payload_sha256=?
                  AND seq!=?
                """,
                (r["device_id"], entity, new_key, new_payload_sha, r["seq"]),
            ).fetchone()
            if clash:
                hlc_val = str(r["hlc"] or r["seq"])
                salted = hashlib.sha256(f"{new_payload_sha}|{hlc_val}".encode()).hexdigest()
                still = self._conn.execute(
                    """
                    SELECT 1 FROM change_log
                    WHERE device_id=? AND entity=? AND entity_key=?
                      AND payload_sha256=? AND seq!=?
                    """,
                    (r["device_id"], entity, new_key, salted, r["seq"]),
                ).fetchone()
                if still:
                    self._conn.execute("DELETE FROM change_log WHERE seq=?", (r["seq"],))
                    continue
                new_payload_sha = salted
            self._conn.execute(
                """
                UPDATE change_log
                SET entity_key=?, payload_json=?, payload_sha256=?
                WHERE seq=?
                """,
                (
                    new_key,
                    json.dumps(new_payload, ensure_ascii=False),
                    new_payload_sha,
                    r["seq"],
                ),
            )
