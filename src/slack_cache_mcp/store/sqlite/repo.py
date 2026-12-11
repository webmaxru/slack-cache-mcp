"""SQLite ArchiveRepository implementation (composed mixins)."""
from __future__ import annotations

# Star-imported helpers keep mixin bodies readable.
# ruff: noqa: F403, F405
import contextlib
import hashlib
import json
import os
import re
import sqlite3
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TextIO

from slack_cache_mcp.domain.models import (
    CanvasDoc,
    Channel,
    Draft,
    FileMeta,
    ReactionSet,
    SavedItem,
)
from slack_cache_mcp.store.sqlite.changelog import ChangelogMixin
from slack_cache_mcp.store.sqlite.directory import DirectoryMixin
from slack_cache_mcp.store.sqlite.helpers import *  # noqa: F403
from slack_cache_mcp.store.sqlite.helpers import (  # noqa: F401
    _ASSOC_REPAIR_HLC_KEY,
    _LOCAL_CAPTURE_KIND_SQL,
    _LOCAL_CAPTURE_SOURCE_KINDS,
    _REPAIR_HLC_KEY,
    _SCHEMA_PATH,
    _UNKNOWN_FIELD_HLC,
    SCHEMA_VERSION,
    _directory_apply_repair_hlc,
    _directory_row_wins,
    _directory_seed_field_hlcs,
    _directory_take_field,
    _dump_field_hlcs,
    _hlc_dominates,
    _is_epoch_seen_at,
    _load_field_hlcs,
    _loads_dict,
    _pad_bare_iso_z,
    _parse_reply_users_json,
    _utc_now,
)
from slack_cache_mcp.store.sqlite.messages import MessagesMixin
from slack_cache_mcp.store.sqlite.migrate import MigrateMixin


class SqliteRepository(
    MigrateMixin,
    DirectoryMixin,
    MessagesMixin,
    ChangelogMixin,
):
    _EMBED_OP_LOCK_META_KEY = "embedding_op_lock"
    _LEGACY_EMBED_OP_OWNER_RE = re.compile(r"^(?:cli-rebuild|daemon)-(\d+)$")
    _EMBED_OP_LOCK_LEASE_S = 120.0

    def __init__(self, path: Path, *, read_only: bool = False) -> None:
        self.path = Path(path)
        # Canonicalize so symlink aliases share lock identity within this build.
        with contextlib.suppress(OSError):
            if self.path.exists():
                self.path = self.path.resolve()
        self.read_only = read_only
        if read_only:
            if not self.path.exists():
                raise FileNotFoundError(self.path)
            from urllib.parse import quote

            # Quote so resolved targets containing `?`/`#` stay in the path.
            encoded = quote(self.path.as_posix(), safe="/:")
            uri = f"file:{encoded}?mode=ro"
            self._conn = sqlite3.connect(uri, uri=True, check_same_thread=False)
        else:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(str(self.path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA busy_timeout=5000")
        # Best-effort sqlite-vec; lexical search still works if unavailable.
        from slack_cache_mcp.store.sqlite.vec import try_load_sqlite_vec

        self._vec_ready = try_load_sqlite_vec(self._conn)
        if not read_only:
            self.ensure_schema()
            # schema.sql sets WAL via executescript; re-assert so it sticks.
            self.ensure_wal()
        # Defer docs_vec creation until embedder dimension is known (worker).
        # Crash-released OS file locks for embedding rebuilds (see acquire_*).
        self._embed_lock_fhs: list[TextIO] = []
        self._embed_lock_owner: str | None = None
        # Serialize overlapping read_txn callers on the shared connection.
        self._read_txn_lock = threading.RLock()
        self._read_txn_depth = 0
    def close(self) -> None:
        if self._embed_lock_fhs:
            with contextlib.suppress(Exception):
                self._release_embed_file_lock()
        self._conn.close()
    def ensure_schema(self) -> None:
        # Upgrade path: build change_log_entity_key with stderr progress BEFORE
        # schema.sql's CREATE INDEX IF NOT EXISTS would block silently.
        # No-op on fresh DBs (table missing) and already-indexed archives.
        self._ensure_change_log_entity_key_index()
        sql = _SCHEMA_PATH.read_text(encoding="utf-8")
        self._conn.executescript(sql)
        self._migrate_schema()
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES ('schema_version', ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (SCHEMA_VERSION,),
        )
        self._conn.commit()
    def _normalize_bare_iso_timestamps_v10(self) -> int:
        """Rewrite bare ``…:SSZ`` stamps to ``…:SS.000000Z`` for lexical order.

        Pre-v10 rows and older writers used second-precision ISO without a
        fractional part. Those strings sort *after* padded ``.000001Z`` values
        even when they represent an earlier instant.

        Collision-safe for PK columns (``thread_observations.observed_at``,
        sightings keys): merge into the padded row when both forms exist, then
        delete the bare row. Also normalizes snapshot times and repairs any
        ``first_seen > last_seen`` inversions left by mixed-format coalescing.
        Idempotent via meta flag ``issue23_normalize_iso_frac_v10_safe3``.
        """
        if self.get_meta("issue23_normalize_iso_frac_v10_safe5") == "1":
            return 0

        total = 0
        total += self._normalize_thread_observation_iso_pks()
        total += self._normalize_thread_sighting_iso_pks()

        targets: list[tuple[str, tuple[str, ...]]] = [
            ("thread_observations", ("first_seen", "last_seen")),
            ("messages", ("first_seen", "last_seen", "ingested_at")),
            ("message_versions", ("first_seen", "last_seen", "ingested_at")),
            ("message_sightings", ("first_seen", "last_seen", "ingested_at")),
            ("threads", ("reply_count_observed_at", "reply_count_last_seen")),
            ("state_generations", ("first_seen", "last_seen")),
            ("snapshots", ("started_at", "finished_at")),
            ("sources", ("first_seen", "last_seen")),
        ]
        for table, cols in targets:
            present = {
                row[1]
                for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            if not present:
                continue
            for col in cols:
                if col not in present:
                    continue
                total += self._conn.execute(
                    f"""
                    UPDATE {table}
                    SET {col} = substr({col}, 1, 19) || '.000000Z'
                    WHERE {col} GLOB ?
                    """,
                    (_BARE_ISO_Z_GLOB,),
                ).rowcount

        # Repair inverted windows from mixed bare/padded coalescing.
        for table in ("thread_observations", "messages", "message_versions", "message_sightings"):
            present = {
                row[1]
                for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            if not {"first_seen", "last_seen"} <= present:
                continue
            total += self._conn.execute(
                f"""
                UPDATE {table}
                SET first_seen = min(first_seen, last_seen),
                    last_seen = max(first_seen, last_seen)
                WHERE first_seen != '' AND last_seen != ''
                  AND first_seen > last_seen
                """
            ).rowcount

        for k, v in (
            ("issue23_normalize_iso_frac_v10_safe5", "1"),
            ("issue23_normalize_iso_frac_v10_safe4", "1"),
            ("issue23_normalize_iso_frac_v10_safe3", "1"),
            ("issue23_normalize_iso_frac_v10_safe2", "1"),
            ("issue23_normalize_iso_frac_v10_safe", "1"),
            ("issue23_normalize_iso_frac_v10", "1"),
            ("issue23_v10_iso_frac_normalized", str(total)),
        ):
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (k, v),
            )
        self._conn.commit()
        return total
    def _delete_chimera_and_lag_observations_v11(self) -> int:
        """Delete raw-source rows where reply_count ≠ captured replies ≤ latest_reply.

        Covers same-rc wrong-latest_reply chimeras (rc > captured_le_lr) and the
        rc-lags-by-one artefact (rc < captured_le_lr). Limited to complete threads;
        genuine reply deletions on incomplete threads are left alone.

        Lag rows are removed *before* the strengthened v6 pass so a true higher-rc
        pair with the same ``latest_reply`` is not mistaken for a chimera.
        """
        deleted = 0
        touched: set[tuple[str, str]] = set()
        cleared_by_thread: dict[tuple[str, str], set[str]] = {}

        def _delete_rows(rows: list[Any]) -> None:
            nonlocal deleted
            for r in rows:
                channel_id = str(r["channel_id"])
                thread_ts = str(r["thread_ts"])
                observed_at = str(r["observed_at"])
                source = str(r["source"])
                lr = r["latest_reply"]
                self._conn.execute(
                    """
                    DELETE FROM thread_observation_sightings
                    WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                    """,
                    (channel_id, thread_ts, source, observed_at),
                )
                cur = self._conn.execute(
                    """
                    DELETE FROM thread_observations
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (channel_id, thread_ts, observed_at, source),
                )
                deleted += int(cur.rowcount or 0)
                touched.add((channel_id, thread_ts))
                if lr:
                    cleared_by_thread.setdefault((channel_id, thread_ts), set()).add(
                        str(lr)
                    )

        # Lag: live replies only (deleted archived replies must not inflate lag).
        lag_rows = self._conn.execute(
            """
            SELECT o.channel_id, o.thread_ts, o.observed_at, o.source, o.latest_reply
            FROM thread_observations o
            JOIN threads t ON t.channel_id=o.channel_id AND t.thread_ts=o.thread_ts
            WHERE t.coverage_state='complete'
              AND o.source NOT IN ('captured_floor','recovered_backup')
              AND o.source NOT LIKE 'derived.%'
              AND o.reply_count IS NOT NULL AND o.latest_reply IS NOT NULL
              AND o.reply_count < (
                SELECT COUNT(*) FROM messages m
                WHERE m.channel_id=o.channel_id AND m.thread_ts=o.thread_ts
                  AND m.is_reply=1 AND COALESCE(m.is_edit_artifact,0)=0
                  AND m.deleted_state='none'
                  AND m.ts_num <= CAST(o.latest_reply AS REAL)
              )
            """
        ).fetchall()
        _delete_rows(lag_rows)
        # Under-cover / chimera: include deleted archived replies so a valid
        # pre-deletion (rc, tip) is not deleted when live count alone is lower.
        # Historical pairs are exempt: complete inventory today does not prove
        # every past reply was archived (R7 write-path / R9 migration).
        chimera_rows = self._conn.execute(
            """
            SELECT o.channel_id, o.thread_ts, o.observed_at, o.source, o.latest_reply
            FROM thread_observations o
            JOIN threads t ON t.channel_id=o.channel_id AND t.thread_ts=o.thread_ts
            WHERE t.coverage_state='complete'
              AND o.source NOT IN ('captured_floor','recovered_backup')
              AND o.source NOT LIKE 'derived.%'
              AND o.source NOT LIKE '%historical%'
              AND o.reply_count IS NOT NULL AND o.latest_reply IS NOT NULL
              AND o.reply_count > (
                SELECT COUNT(*) FROM messages m
                WHERE m.channel_id=o.channel_id AND m.thread_ts=o.thread_ts
                  AND m.is_reply=1 AND COALESCE(m.is_edit_artifact,0)=0
                  AND m.ts_num <= CAST(o.latest_reply AS REAL)
              )
            """
        ).fetchall()
        _delete_rows(chimera_rows)

        # Do not delete older higher-rc pairs solely because a later lower-rc
        # observation has a newer tip: deletions can produce genuine (5,100)
        # then (4,200). Inventory lag/under-cover deletes above already cover
        # complete-thread evidence (issue #25 Copilot R4).

        for channel_id, thread_ts in touched:
            self._reresolve_thread_reply_meta(
                channel_id,
                thread_ts,
                cleanup=True,
                cleared_tips=cleared_by_thread.get((channel_id, thread_ts)),
            )
        return deleted
    def _repair_orphan_snapshot_refs_v11(self) -> int:
        """Ensure every sighting snapshot id exists (null-safe insert of placeholders)."""
        sight_cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(message_sightings)").fetchall()
        }
        if not sight_cols:
            return 0
        repaired = 0
        for col in ("first_snapshot_id", "last_snapshot_id"):
            if col not in sight_cols:
                continue
            orphans = self._conn.execute(
                f"""
                SELECT DISTINCT ms.{col} AS sid, ms.device_id AS device_id
                FROM message_sightings ms
                WHERE ms.{col} IS NOT NULL AND ms.{col} != ''
                  AND NOT EXISTS (
                    SELECT 1 FROM snapshots s WHERE s.snapshot_id = ms.{col}
                  )
                """
            ).fetchall()
            for o in orphans:
                sid = str(o["sid"])
                device_id = str(o["device_id"] or "")
                self._ensure_snapshot_for_sighting(sid, device_id or "orphan")
                repaired += 1
        return repaired
    def _rebuild_thread_search_doc(self, channel_id: str, thread_ts: str) -> None:
        """Recreate a thread retrieval doc after artifact purge invalidated it."""
        self._queue_thread_doc_rebuild(channel_id, thread_ts)
        self._drain_pending_thread_doc_rebuilds()
    def _delete_search_doc_ids(self, ids: list[int]) -> None:
        if not ids:
            return
        placeholders = ",".join("?" for _ in ids)
        with contextlib.suppress(Exception):
            self._conn.execute(f"DELETE FROM docs_vec WHERE doc_id IN ({placeholders})", ids)
        with contextlib.suppress(Exception):
            self._conn.execute(
                f"DELETE FROM doc_embeddings WHERE doc_id IN ({placeholders})",
                ids,
            )
        self._conn.execute(f"DELETE FROM search_docs WHERE doc_id IN ({placeholders})", ids)
    def _captured_floor_meta(
        self,
        channel_id: str,
        thread_ts: str,
        *,
        fallback_last_reply: str | None = None,
        fallback_obs_at: str | None = None,
    ) -> tuple[str | None, str | None]:
        """Return (floor_latest_ts, floor_observed_at) for captured replies."""
        latest_row = self._conn.execute(
            """
            SELECT ts, last_seen FROM messages
            WHERE channel_id=? AND thread_ts=? AND ts!=?
              AND COALESCE(is_edit_artifact, 0)=0
            ORDER BY ts_num DESC LIMIT 1
            """,
            (channel_id, thread_ts, thread_ts),
        ).fetchone()
        max_seen_row = self._conn.execute(
            """
            SELECT MAX(last_seen) AS max_seen FROM messages
            WHERE channel_id=? AND thread_ts=? AND ts!=?
              AND COALESCE(is_edit_artifact, 0)=0
              AND last_seen IS NOT NULL AND last_seen != ''
              AND last_seen NOT IN ('1970-01-01T00:00:00Z', '1970-01-01T00:00:00.000000Z')
            """,
            (channel_id, thread_ts, thread_ts),
        ).fetchone()
        floor_latest = str(latest_row["ts"]) if latest_row else None
        if fallback_last_reply and (
            not floor_latest or _ts_num(str(fallback_last_reply)) > _ts_num(floor_latest)
        ):
            floor_latest = str(fallback_last_reply)
        floor_obs_at: str | None = None
        if max_seen_row and max_seen_row["max_seen"]:
            floor_obs_at = str(max_seen_row["max_seen"])
        elif fallback_obs_at and not _is_epoch_seen_at(fallback_obs_at):
            floor_obs_at = str(fallback_obs_at)
        elif (
            latest_row
            and latest_row["last_seen"]
            and not _is_epoch_seen_at(str(latest_row["last_seen"]))
        ):
            floor_obs_at = str(latest_row["last_seen"])
        return floor_latest, floor_obs_at
    def _refresh_thread_coverage(self, channel_id: str, thread_ts: str) -> None:
        """Recompute replies_captured + coverage_state after projection.

        Also raises ``reply_count_reported`` to the captured floor when replies
        land before / without a matching observation, so the first captured
        reply is reflected immediately (ingest and deferred sync projection).
        """
        row = self._conn.execute(
            """
            SELECT reply_count_reported, last_reply_ts, reply_users_json,
                   count_source, reply_count_observed_at, reply_count_last_seen
            FROM threads
            WHERE channel_id=? AND thread_ts=?
            """,
            (channel_id, thread_ts),
        ).fetchone()
        if not row:
            return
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
        reported = row["reply_count_reported"]
        reported_i = int(reported) if reported is not None else 0
        count_source = row["count_source"]
        last_reply_ts = row["last_reply_ts"]
        if captured > reported_i:
            reported_i = captured
            count_source = "captured_floor"
            floor_latest, floor_obs_at = self._captured_floor_meta(
                channel_id,
                thread_ts,
                fallback_last_reply=last_reply_ts,
                fallback_obs_at=(
                    row["reply_count_last_seen"] or row["reply_count_observed_at"]
                ),
            )
            if floor_latest and (
                not last_reply_ts or _ts_num(floor_latest) > _ts_num(str(last_reply_ts))
            ):
                last_reply_ts = floor_latest
            reported_source_json: str | None = None
            obs_at_to_store = row["reply_count_observed_at"]
            if floor_obs_at and not _is_epoch_seen_at(floor_obs_at):
                reported_source_json = self._upsert_synthetic_thread_observation(
                    channel_id,
                    thread_ts,
                    reply_count=reported_i,
                    latest_reply=floor_latest,
                    reply_users_json=row["reply_users_json"],
                    observed_at=floor_obs_at,
                    source="captured_floor",
                )
                if not obs_at_to_store:
                    obs_at_to_store = floor_obs_at
            self._conn.execute(
                """
                UPDATE threads
                SET reply_count_reported=?,
                    count_source=?,
                    reply_count_reported_source=?,
                    reply_count_observed_at=?,
                    last_reply_ts=?
                WHERE channel_id=? AND thread_ts=?
                """,
                (
                    reported_i,
                    count_source,
                    reported_source_json,
                    obs_at_to_store,
                    last_reply_ts,
                    channel_id,
                    thread_ts,
                ),
            )
        coverage = _compute_coverage_state(
            reported_i,
            captured,
            last_reply_ts=last_reply_ts,
            reply_users=_parse_reply_users_json(row["reply_users_json"]),
        )
        self._conn.execute(
            """
            UPDATE threads
            SET replies_captured=?, coverage_state=?
            WHERE channel_id=? AND thread_ts=?
            """,
            (captured, coverage, channel_id, thread_ts),
        )
    def _merge_version_rows(
        self,
        channel_id: str,
        ts: str,
        *,
        keeper_sha: str,
        loser: sqlite3.Row,
    ) -> None:
        """Fold loser version row + sightings into keeper_sha and delete loser."""
        loser_sha = str(loser["content_sha256"])
        if loser_sha == keeper_sha:
            return
        self.record_content_sha_alias(channel_id, ts, loser_sha, keeper_sha)
        self._conn.execute(
            """
            UPDATE content_sha_aliases SET new_sha=?
            WHERE channel_id=? AND ts=? AND new_sha=?
            """,
            (keeper_sha, channel_id, ts, loser_sha),
        )
        self._retarget_message_sightings(
            channel_id, ts, old_sha=loser_sha, new_sha=keeper_sha
        )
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
                keeper_sha,
            ),
        )
        self._conn.execute(
            """
            DELETE FROM message_versions
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (channel_id, ts, loser_sha),
        )
    def _mark_phantoms_for_edited_ts(
        self, channel_id: str, edited_ts: str | None, user_id: str | None
    ) -> None:
        """When a peer with ``edited_ts`` is projected, soft-exclude any phantom at that ts."""
        if not edited_ts:
            return
        cand = self._conn.execute(
            """
            SELECT ts, text, subtype, has_files, user_id, is_edit_artifact
            FROM messages
            WHERE channel_id=? AND ts=?
            """,
            (channel_id, edited_ts),
        ).fetchone()
        if cand is None or int(cand["is_edit_artifact"] or 0) == 1:
            return
        if cand["subtype"] or (cand["text"] or "") or int(cand["has_files"] or 0):
            return
        if user_id is not None and cand["user_id"] is not None and cand["user_id"] != user_id:
            # Still allow match via edited.user on a peer version of the original.
            if not self._peer_edited_ts_matches(channel_id, edited_ts, cand["user_id"]):
                return
        vers = self._conn.execute(
            "SELECT raw_json FROM message_versions WHERE channel_id=? AND ts=?",
            (channel_id, edited_ts),
        ).fetchall()
        if any(_raw_has_blocks_or_files(v["raw_json"]) for v in vers):
            return
        self._mark_edit_artifact(channel_id, edited_ts)
    def set_directory_clock_epoch(self, epoch: int, *, commit: bool = False) -> None:
        self.set_meta(_DIRECTORY_CLOCK_EPOCH_META, str(int(epoch)), commit=commit)
    def invalidate_directory_field_clocks(self, *, commit: bool = False) -> None:
        """Pin every non-null directory field to ``*`` (epoch repair)."""
        specs: list[tuple[str, str, tuple[str, ...]]] = [
            (
                "workspaces",
                "workspace_key",
                ("team_id", "enterprise_id", "name", "domain", "self_user_id"),
            ),
            (
                "channels",
                "channel_id",
                ("workspace_key", "context_team_id", "name", "topic", "purpose", "im_user_id"),
            ),
            (
                "users",
                "user_id",
                ("team_id", "name", "real_name", "display_name", "title", "tz"),
            ),
        ]
        for table, pk, fields in specs:
            for row in self._conn.execute(f"SELECT * FROM {table}").fetchall():
                repaired = {field: _UNKNOWN_FIELD_HLC for field in fields if row[field] is not None}
                self._conn.execute(
                    f"UPDATE {table} SET field_hlcs_json=? WHERE {pk}=?",
                    (_dump_field_hlcs(repaired), row[pk]),
                )
        if commit:
            self._conn.commit()
    def _pin_unknown_directory_field_hlcs(self) -> None:
        """Repair directory provenance via value recovery, then epoch bump.

        1. Restore each field's value from the dominating ``(value, clock)`` pair
           in ``change_log`` (value and clock stay paired for selection only).
        2. Pin every non-null field clock to ``*`` — historical clocks are not
           trusted as provenance (they may be fabricated).
        3. Bump ``directory_clock_epoch`` and mark ``v8-pending-outbox-purge`` so
           the next export rebuilds local directory outbox with ``clock_repair``.
        """
        policy = self.get_meta("field_hlcs_policy")
        if policy in (
            "v8-epoch-repair",
            "v8-pending-outbox-purge",
        ):
            return
        specs: list[tuple[str, str, str, tuple[str, ...]]] = [
            (
                "workspaces",
                "workspace",
                "workspace_key",
                ("team_id", "enterprise_id", "name", "domain", "self_user_id"),
            ),
            (
                "channels",
                "channel",
                "channel_id",
                ("workspace_key", "context_team_id", "name", "topic", "purpose", "im_user_id"),
            ),
            (
                "users",
                "user",
                "user_id",
                ("team_id", "name", "real_name", "display_name", "title", "tz"),
            ),
        ]
        # Best (value, clock) per field from outbox history — clock and value stay paired.
        # Prefer pairs that already match the current table value (applied state).
        recovered: dict[tuple[str, str, str], tuple[Any, str]] = {}
        for entity in ("workspace", "channel", "user"):
            for row in self._conn.execute(
                "SELECT entity_key, payload_json FROM change_log WHERE entity=?",
                (entity,),
            ).fetchall():
                try:
                    payload = json.loads(row["payload_json"])
                except (TypeError, json.JSONDecodeError):
                    continue
                if not isinstance(payload, dict):
                    continue
                field_hlcs = payload.get("field_hlcs")
                if not isinstance(field_hlcs, dict):
                    continue
                for field, clock in field_hlcs.items():
                    if not isinstance(field, str) or not isinstance(clock, str):
                        continue
                    real = _real_field_hlc(clock)
                    if real is None:
                        continue
                    value = payload.get(field)
                    if value is None:
                        continue
                    key = (entity, str(row["entity_key"]), field)
                    prev = recovered.get(key)
                    if prev is None or _hlc_dominates(real, prev[1]):
                        recovered[key] = (value, real)

        for table, entity, pk, fields in specs:
            for row in self._conn.execute(f"SELECT * FROM {table}").fetchall():
                repaired: dict[str, str] = {}
                updates: dict[str, Any] = {}
                for field in fields:
                    table_val = row[field]
                    pair = recovered.get((entity, str(row[pk]), field))
                    if pair is not None:
                        value, _clock = pair
                        if table_val != value:
                            updates[field] = value
                            table_val = value
                    if table_val is not None:
                        # Never re-export historical clocks as trusted provenance.
                        repaired[field] = _UNKNOWN_FIELD_HLC
                if updates:
                    assignments = ", ".join(f"{col}=?" for col in updates)
                    self._conn.execute(
                        f"UPDATE {table} SET {assignments}, field_hlcs_json=? WHERE {pk}=?",
                        (*updates.values(), _dump_field_hlcs(repaired), row[pk]),
                    )
                else:
                    self._conn.execute(
                        f"UPDATE {table} SET field_hlcs_json=? WHERE {pk}=?",
                        (_dump_field_hlcs(repaired), row[pk]),
                    )
        current_epoch = self.directory_clock_epoch()
        if current_epoch < _DIRECTORY_CLOCK_EPOCH_REPAIR:
            self.set_directory_clock_epoch(_DIRECTORY_CLOCK_EPOCH_REPAIR, commit=False)
        self.set_meta("field_hlcs_policy", "v8-pending-outbox-purge", commit=False)
    def list_devices(self) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT device_id, label, public_key, created_at FROM devices ORDER BY device_id"
        ).fetchall()
        return [dict(r) for r in rows]
    def advance_push_cursor_if_generation(
        self,
        peer: str,
        *,
        expected_cursor: str,
        new_cursor: str,
        expected_generation: int,
    ) -> bool:
        """Atomically advance a push cursor only if peer generation is unchanged.

        If the generation changed (peers add / recipient reset), force this peer's
        push cursor to ``0`` and return False so the next export is a full re-send.
        """
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            gen_row = self._conn.execute(
                "SELECT value FROM meta WHERE key=?",
                ("sync_peer_generation",),
            ).fetchone()
            gen = 0
            if gen_row is not None:
                with contextlib.suppress(ValueError):
                    gen = int(str(gen_row["value"]))
            now = _utc_now()
            if gen != expected_generation:
                self._conn.execute(
                    """
                    INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
                    VALUES (?, 'push', '0', ?)
                    ON CONFLICT(peer, direction) DO UPDATE SET
                      cursor='0',
                      updated_at=excluded.updated_at
                    """,
                    (peer, now),
                )
                self._conn.commit()
                return False
            cur_row = self._conn.execute(
                "SELECT cursor FROM sync_cursors WHERE peer=? AND direction='push'",
                (peer,),
            ).fetchone()
            current = str(cur_row["cursor"]) if cur_row else "0"
            if current != expected_cursor:
                self._conn.execute("ROLLBACK")
                return False
            self._conn.execute(
                """
                INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
                VALUES (?, 'push', ?, ?)
                ON CONFLICT(peer, direction) DO UPDATE SET
                  cursor=excluded.cursor,
                  updated_at=excluded.updated_at
                """,
                (peer, new_cursor, now),
            )
            self._conn.commit()
            return True
        except Exception:
            with contextlib.suppress(Exception):
                self._conn.execute("ROLLBACK")
            raise
    def get_sync_peer_generation(self) -> int:
        raw = self.get_meta("sync_peer_generation")
        try:
            return int(raw) if raw is not None else 0
        except ValueError:
            return 0
    def reset_push_cursors(self) -> int:
        """Reset every push cursor so the next export re-sends full history."""
        cur = self._conn.execute(
            """
            UPDATE sync_cursors SET cursor='0', updated_at=?
            WHERE direction='push'
            """,
            (_utc_now(),),
        )
        # Ensure the default folder peer exists even if never exported.
        self._conn.execute(
            """
            INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
            VALUES ('folder', 'push', '0', ?)
            ON CONFLICT(peer, direction) DO UPDATE SET
              cursor='0', updated_at=excluded.updated_at
            """,
            (_utc_now(),),
        )
        # Generation bump detects peer-add during an in-flight export even when
        # the cursor was already ``0`` / missing (CAS alone is insufficient).
        gen = self.get_sync_peer_generation() + 1
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            ("sync_peer_generation", str(gen)),
        )
        self._conn.commit()
        return int(cur.rowcount or 0)
    def max_local_hlc(self, device_id: str) -> str | None:
        row = self._conn.execute(
            "SELECT hlc FROM change_log WHERE device_id=? ORDER BY seq DESC LIMIT 1",
            (device_id,),
        ).fetchone()
        return str(row["hlc"]) if row else None
    def get_device(self, device_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT device_id, label, public_key, created_at FROM devices WHERE device_id=?",
            (device_id,),
        ).fetchone()
        return dict(row) if row else None
    def get_meta(self, key: str) -> str | None:
        row = self._conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return str(row["value"]) if row else None
    def set_meta(self, key: str, value: str, *, commit: bool = True) -> None:
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (key, value),
        )
        if commit:
            self._conn.commit()
    def get_hlc_watermark(self) -> str | None:
        return self.get_meta("hlc_watermark")
    def set_hlc_watermark(self, hlc: str, *, commit: bool = True) -> None:
        """Monotonic HLC watermark with an atomic compare-and-swap.

        ``BEGIN IMMEDIATE`` serializes concurrent snapshot/import writers on
        separate connections so a stale read cannot overwrite a newer watermark.
        """
        from slack_cache_mcp.ingest.hlc import parse_hlc

        own_tx = commit
        started = False
        if own_tx and not self._conn.in_transaction:
            self._conn.execute("BEGIN IMMEDIATE")
            started = True
        try:
            current = self.get_hlc_watermark()
            if current is not None:
                try:
                    if parse_hlc(hlc) <= parse_hlc(current):
                        if started:
                            self._conn.commit()
                        return
                except ValueError:
                    pass
            self.set_meta("hlc_watermark", hlc, commit=False)
            if started or own_tx:
                self._conn.commit()
        except Exception:
            if started or own_tx:
                with contextlib.suppress(Exception):
                    self._conn.rollback()
            raise
    def abort_unfinished_snapshots(self, *, reason: str = "superseded_by_new_cycle") -> int:
        """Mark any open snapshots as aborted. Called at the start of a new cycle."""
        snap_cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(snapshots)").fetchall()
        }
        has_status = "status" in snap_cols
        if has_status:
            cur = self._conn.execute(
                """
                UPDATE snapshots
                SET finished_at=COALESCE(finished_at, ?),
                    status='aborted',
                    stats_json=CASE
                      WHEN json_valid(stats_json)
                      THEN json_set(stats_json, '$.abort_reason', ?)
                      ELSE json_object('abort_reason', ?)
                    END
                WHERE finished_at IS NULL AND COALESCE(status, 'ok') != 'aborted'
                """,
                (_utc_now(), reason, reason),
            )
        else:
            cur = self._conn.execute(
                """
                UPDATE snapshots
                SET finished_at=COALESCE(finished_at, ?),
                    stats_json=CASE
                      WHEN json_valid(stats_json)
                      THEN json_set(
                        json_set(stats_json, '$.abort_reason', ?),
                        '$.status', 'aborted'
                      )
                      ELSE json_object('abort_reason', ?, 'status', 'aborted')
                    END
                WHERE finished_at IS NULL
                """,
                (_utc_now(), reason, reason),
            )
        self._conn.commit()
        return int(cur.rowcount or 0)
    def begin_snapshot(
        self,
        snapshot_id: str,
        source_id: str,
        trigger: str,
        *,
        cycle_id: str | None = None,
    ) -> None:
        # Close out any crashed/killed runs before opening a new snapshot row.
        self.abort_unfinished_snapshots(reason="superseded_by_new_cycle")
        stats_init_obj: dict[str, Any] = {"status": "running"}
        if cycle_id:
            stats_init_obj["cycle_id"] = cycle_id
        stats_init = json.dumps(stats_init_obj, separators=(",", ":"))
        snap_cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(snapshots)").fetchall()
        }
        if "status" in snap_cols:
            self._conn.execute(
                """
                INSERT INTO snapshots(
                  snapshot_id, source_id, started_at, trigger, stats_json, status
                ) VALUES (?, ?, ?, ?, ?, 'running')
                """,
                (snapshot_id, source_id, _utc_now(), trigger, stats_init),
            )
        else:
            self._conn.execute(
                """
                INSERT INTO snapshots(snapshot_id, source_id, started_at, trigger, stats_json)
                VALUES (?, ?, ?, ?, ?)
                """,
                (snapshot_id, source_id, _utc_now(), trigger, stats_init),
            )
        self._conn.commit()
    def finish_snapshot(
        self,
        snapshot_id: str,
        *,
        files_copied: int,
        bytes_copied: int,
        states_decoded: int,
        decode_errors: int,
        stats_json: str,
    ) -> None:
        snap_cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(snapshots)").fetchall()
        }
        # Ensure stats carry an explicit ok status for bookkeeping.
        try:
            parsed_stats = json.loads(stats_json or "{}")
            if not isinstance(parsed_stats, dict):
                parsed_stats = {}
        except (TypeError, json.JSONDecodeError):
            parsed_stats = {}
        parsed_stats.setdefault("status", "ok")
        stats_json = json.dumps(parsed_stats, separators=(",", ":"))
        if "status" in snap_cols:
            self._conn.execute(
                """
                UPDATE snapshots SET finished_at=?, files_copied=?, bytes_copied=?,
                  states_decoded=?, decode_errors=?, stats_json=?, status='ok'
                WHERE snapshot_id=?
                """,
                (
                    _utc_now(),
                    files_copied,
                    bytes_copied,
                    states_decoded,
                    decode_errors,
                    stats_json,
                    snapshot_id,
                ),
            )
        else:
            self._conn.execute(
                """
                UPDATE snapshots SET finished_at=?, files_copied=?, bytes_copied=?,
                  states_decoded=?, decode_errors=?, stats_json=?
                WHERE snapshot_id=?
                """,
                (
                    _utc_now(),
                    files_copied,
                    bytes_copied,
                    states_decoded,
                    decode_errors,
                    stats_json,
                    snapshot_id,
                ),
            )
        self._conn.commit()
    def has_state_generation(self, state_sha256: str) -> bool:
        row = self._conn.execute(
            "SELECT 1 FROM state_generations WHERE state_sha256=?",
            (state_sha256,),
        ).fetchone()
        return row is not None
    def touch_state_generation(
        self, state_sha256: str, seen_at: str, *, commit: bool = True
    ) -> None:
        self._conn.execute(
            "UPDATE state_generations SET last_seen=? WHERE state_sha256=?",
            (seen_at, state_sha256),
        )
        if commit:
            self._conn.commit()
    def insert_state_generation(
        self,
        state_sha256: str,
        workspace_key: str,
        self_user_id: str | None,
        blob_ref: str | None,
        snapshot_id: str,
        seen_at: str,
        *,
        vault_path: str | None = None,
        commit: bool = True,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO state_generations(
              state_sha256, workspace_key, self_user_id, blob_ref,
              first_seen, last_seen, first_snapshot_id, vault_path
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                state_sha256,
                workspace_key,
                self_user_id,
                blob_ref,
                seen_at,
                seen_at,
                snapshot_id,
                vault_path,
            ),
        )
        if commit:
            self._conn.commit()
    def set_state_vault_path(self, state_sha256: str, vault_path: str) -> None:
        self._conn.execute(
            "UPDATE state_generations SET vault_path=? WHERE state_sha256=?",
            (vault_path, state_sha256),
        )
        self._conn.commit()
    def upsert_coverage_range(
        self,
        channel_id: str,
        start_ts: str,
        end_ts: str,
        *,
        contiguous_to_latest: bool,
        seen_at: str,
    ) -> None:
        existing = self._conn.execute(
            "SELECT start_ts, end_ts FROM coverage_ranges WHERE channel_id=?",
            (channel_id,),
        ).fetchall()
        intervals = [(r["start_ts"], r["end_ts"]) for r in existing]
        from slack_cache_mcp.ingest.coverage import merge_coverage_interval

        merged = merge_coverage_interval(intervals, start_ts, end_ts)
        self._conn.execute("DELETE FROM coverage_ranges WHERE channel_id=?", (channel_id,))
        for s, e in merged:
            cont = 1 if contiguous_to_latest and s == merged[-1][0] and e == merged[-1][1] else 0
            self._conn.execute(
                """
                INSERT INTO coverage_ranges(
                  channel_id, start_ts, end_ts, contiguous_to_latest, first_seen, last_seen
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (channel_id, s, e, cont, seen_at, seen_at),
            )
        self._conn.commit()
    def update_channel_status(
        self,
        channel_id: str,
        *,
        newest_ts: str | None,
        oldest_ts: str | None,
        captured_count: int,
        latest_ts_reported: str | None = None,
        unread_count: int | None = None,
        seen_at: str,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO channel_status(
              channel_id, latest_ts_reported, newest_captured_ts, oldest_captured_ts,
              captured_count, unread_count, last_window_seen, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(channel_id) DO UPDATE SET
              latest_ts_reported=COALESCE(excluded.latest_ts_reported, channel_status.latest_ts_reported),
              newest_captured_ts=excluded.newest_captured_ts,
              oldest_captured_ts=excluded.oldest_captured_ts,
              captured_count=excluded.captured_count,
              unread_count=COALESCE(excluded.unread_count, channel_status.unread_count),
              last_window_seen=excluded.last_window_seen,
              updated_at=excluded.updated_at
            """,
            (
                channel_id,
                latest_ts_reported,
                newest_ts,
                oldest_ts,
                captured_count,
                unread_count,
                seen_at,
                seen_at,
            ),
        )
        self._conn.commit()
    def count_messages(self, channel_id: str) -> int:
        row = self._conn.execute(
            f"SELECT COUNT(*) AS c FROM messages WHERE channel_id=? AND {_NOT_EDIT_ARTIFACT}",
            (channel_id,),
        ).fetchone()
        return int(row["c"]) if row else 0
    def list_edge_sighted_ts(self, channel_id: str, candidates: set[str]) -> set[str]:
        """Return subset of ``candidates`` with a *live* ``edge.*`` sighting.

        Excludes historical/deleted LevelDB provenance (``%historical%``) so stale
        Edge tombstones cannot block desktop suspected-deletion.
        """
        if not candidates:
            return set()
        out: set[str] = set()
        # Chunk IN lists for SQLite variable limits.
        items = list(candidates)
        for i in range(0, len(items), 400):
            chunk = items[i : i + 400]
            placeholders = ",".join("?" for _ in chunk)
            rows = self._conn.execute(
                f"""
                SELECT DISTINCT ts FROM message_sightings
                WHERE channel_id=?
                  AND source LIKE 'edge.%'
                  AND source NOT LIKE '%historical%'
                  AND ts IN ({placeholders})
                """,
                (channel_id, *chunk),
            ).fetchall()
            out.update(str(r["ts"]) for r in rows)
        return out
    def list_known_message_ts(
        self,
        channel_id: str,
        *,
        start_ts: str | None = None,
        end_ts: str | None = None,
    ) -> set[str]:
        """Return known message ts for a channel, optionally constrained to a window."""
        sql = "SELECT ts FROM messages WHERE channel_id=?"
        params: list[Any] = [channel_id]
        if start_ts is not None:
            sql += " AND ts_num >= ?"
            params.append(_ts_num(start_ts))
        if end_ts is not None:
            sql += " AND ts_num <= ?"
            params.append(_ts_num(end_ts))
        rows = self._conn.execute(sql, params).fetchall()
        return {r["ts"] for r in rows}
    def apply_suspected_deletions(
        self,
        channel_id: str,
        missing_ts: set[str],
        *,
        state_sha256: str,
        seen_at: str,
        threshold: int = 2,
    ) -> list[str]:
        """Increment streaks for missing ts; mark suspected when streak >= threshold.

        Returns list of ts newly marked suspected. Messages already ``deleted`` stay deleted.
        """
        marked: list[str] = []
        # Clear streaks for messages present again (handled by caller passing only missing)
        # Reset streaks for ts not in missing: done below via delete of others for this channel
        # that were not missing this generation.
        existing = self._conn.execute(
            "SELECT ts, streak FROM suspected_streaks WHERE channel_id=?",
            (channel_id,),
        ).fetchall()
        existing_map = {r["ts"]: r["streak"] for r in existing}

        # Drop streaks for ts that reappeared
        for ts in list(existing_map):
            if ts not in missing_ts:
                self._conn.execute(
                    "DELETE FROM suspected_streaks WHERE channel_id=? AND ts=?",
                    (channel_id, ts),
                )
                row = self._conn.execute(
                    "SELECT deleted_state FROM messages WHERE channel_id=? AND ts=?",
                    (channel_id, ts),
                ).fetchone()
                if row and row["deleted_state"] == "suspected":
                    self._conn.execute(
                        "UPDATE messages SET deleted_state='none' WHERE channel_id=? AND ts=?",
                        (channel_id, ts),
                    )

        for ts in missing_ts:
            streak = int(existing_map.get(ts, 0)) + 1
            self._conn.execute(
                """
                INSERT INTO suspected_streaks(channel_id, ts, streak, last_state_sha256, last_seen)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(channel_id, ts) DO UPDATE SET
                  streak=excluded.streak,
                  last_state_sha256=excluded.last_state_sha256,
                  last_seen=excluded.last_seen
                """,
                (channel_id, ts, streak, state_sha256, seen_at),
            )
            if streak >= threshold:
                row = self._conn.execute(
                    "SELECT deleted_state, thread_ts FROM messages WHERE channel_id=? AND ts=?",
                    (channel_id, ts),
                ).fetchone()
                if row and row["deleted_state"] == "none":
                    self._conn.execute(
                        "UPDATE messages SET deleted_state='suspected' WHERE channel_id=? AND ts=?",
                        (channel_id, ts),
                    )
                    marked.append(ts)
                    # Drop message docs / refresh aggregates so deleted text
                    # cannot linger in thread/window ``doc_text``.
                    try:
                        from slack_cache_mcp.search.docs import SearchDocsBuilder

                        builder = SearchDocsBuilder(self)
                        builder.drop_message_doc(channel_id, ts)
                        thread_root = row["thread_ts"] or ts
                        builder.refresh_aggregates(
                            channel_id,
                            thread_root,
                            message_ts=ts,
                            previous_thread_ts=row["thread_ts"],
                        )
                        # Root deletion must clear parent previews on reply docs.
                        if thread_root == ts:
                            builder.refresh_reply_docs_after_parent_change(channel_id, ts)
                    except Exception:
                        pass
        self._conn.commit()
        return marked
    def _persist_version_reply_users_in_raw(
        self,
        channel_id: str,
        ts: str,
        content_sha256: str,
        reply_users: list[str],
    ) -> None:
        """Keep raw_json.reply_users aligned with the accepted reply pair (R12 #6)."""
        row = self._conn.execute(
            """
            SELECT raw_json FROM message_versions
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (channel_id, ts, content_sha256),
        ).fetchone()
        if row is None:
            return
        try:
            raw_obj = json.loads(row["raw_json"] or "{}")
        except (TypeError, json.JSONDecodeError):
            raw_obj = {}
        if not isinstance(raw_obj, dict):
            raw_obj = {}
        raw_obj["reply_users"] = list(reply_users)
        self._conn.execute(
            """
            UPDATE message_versions SET raw_json=?
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (
                json.dumps(raw_obj, ensure_ascii=False),
                channel_id,
                ts,
                content_sha256,
            ),
        )
    def has_message(self, channel_id: str, ts: str) -> bool:
        """Return True if a message row already exists for (channel_id, ts)."""
        row = self._conn.execute(
            "SELECT 1 FROM messages WHERE channel_id=? AND ts=?",
            (channel_id, ts),
        ).fetchone()
        return row is not None
    def resolve_workspace_key(self, workspace: str) -> str:
        """Resolve workspace key/name/domain case-insensitively; raise LookupError if unknown."""
        q = workspace.strip()
        if not q:
            raise LookupError("workspace is empty")
        row = self._conn.execute(
            """
            SELECT workspace_key FROM workspaces
            WHERE workspace_key=? COLLATE NOCASE
               OR name=? COLLATE NOCASE
               OR domain=? COLLATE NOCASE
            LIMIT 1
            """,
            (q, q, q),
        ).fetchone()
        if not row:
            raise LookupError(f"unknown workspace: {workspace!r}")
        return str(row["workspace_key"])
    def list_workspaces(self) -> list[dict[str, Any]]:
        rows = self._conn.execute("SELECT * FROM workspaces ORDER BY name").fetchall()
        out = []
        for r in rows:
            msg_count = self._conn.execute(
                f"SELECT COUNT(*) AS c FROM messages WHERE workspace_key=? AND {_NOT_EDIT_ARTIFACT}",
                (r["workspace_key"],),
            ).fetchone()["c"]
            ch_count = self._conn.execute(
                "SELECT COUNT(*) AS c FROM channels WHERE workspace_key=?",
                (r["workspace_key"],),
            ).fetchone()["c"]
            out.append(
                {
                    "key": r["workspace_key"],
                    "name": r["name"],
                    "domain": r["domain"],
                    "self_is_guest": bool(r["self_is_guest"]),
                    "channels_known": ch_count,
                    "messages": msg_count,
                }
            )
        return out
    def list_channels(
        self,
        *,
        workspace: str | None = None,
        query: str | None = None,
        kinds: list[str] | None = None,
        only_with_messages: bool = False,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = "SELECT c.* FROM channels c WHERE 1=1"
        params: list[Any] = []
        if workspace:
            wk = self.resolve_workspace_key(workspace)
            # Primary row or any channel_workspaces association (Slack Connect).
            sql += (
                " AND (c.workspace_key=? OR EXISTS ("
                "SELECT 1 FROM channel_workspaces cw "
                "WHERE cw.channel_id=c.channel_id AND cw.workspace_key=?))"
            )
            params.extend([wk, wk])
        if kinds:
            sql += f" AND c.kind IN ({','.join('?' for _ in kinds)})"
            params.extend(kinds)
        if query:
            sql += " AND (c.name LIKE ? OR c.channel_id=?)"
            params.extend([f"%{query}%", query])
        if only_with_messages:
            sql += (
                " AND EXISTS (SELECT 1 FROM messages m WHERE m.channel_id=c.channel_id"
                f" AND {_NOT_EDIT_ARTIFACT_M})"
            )
        sql += " ORDER BY c.name LIMIT ?"
        params.append(limit)
        rows = self._conn.execute(sql, params).fetchall()
        return [
            {
                "id": r["channel_id"],
                "name": r["name"],
                "kind": r["kind"],
                "workspace_key": r["workspace_key"],
                "is_ext_shared": bool(r["is_ext_shared"]),
            }
            for r in rows
        ]
    def _msg_dict(self, r: sqlite3.Row) -> dict[str, Any]:
        keys = set(r.keys())
        out: dict[str, Any] = {
            "channel_id": r["channel_id"],
            "ts": r["ts"],
            "workspace_key": r["workspace_key"],
            "user_id": r["user_id"],
            "thread_ts": r["thread_ts"],
            "text": r["text"],
            "subtype": r["subtype"],
            "edited_ts": r["edited_ts"],
            "deleted_state": r["deleted_state"],
            "version_count": r["version_count"],
            "ref": f"slk://{r['workspace_key']}/{r['channel_id']}/{r['ts']}",
        }
        if "bot_id" in keys and r["bot_id"]:
            out["bot_id"] = r["bot_id"]
        if "username" in keys and r["username"]:
            out["username"] = r["username"]
        if "content_kind" in keys and r["content_kind"]:
            out["content_kind"] = r["content_kind"]
        if "file_ids_json" in keys and r["file_ids_json"]:
            with contextlib.suppress(json.JSONDecodeError, TypeError):
                out["file_ids"] = json.loads(r["file_ids_json"])
        if "search_text" in keys and r["search_text"] and not r["text"]:
            # Surface blocks/attachments text when bare text was empty.
            out["text"] = r["search_text"]
        return out
    def get_message(
        self,
        *,
        channel: str,
        ts: str,
        versions: bool = False,
        include_edit_artifacts: bool = False,
    ) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM messages WHERE channel_id=? AND ts=?",
            (channel, ts),
        ).fetchone()
        if not row:
            return None
        if not include_edit_artifacts and int(row["is_edit_artifact"] or 0) == 1:
            return None
        out = self._msg_dict(row)
        if versions:
            vers = self._conn.execute(
                """
                SELECT content_sha256, edited_ts, is_deletion, source_rank, first_seen, last_seen, text
                FROM message_versions WHERE channel_id=? AND ts=?
                ORDER BY last_seen
                """,
                (channel, ts),
            ).fetchall()
            sights = self._conn.execute(
                """
                SELECT content_sha256, device_id, source, first_seen, last_seen, sightings
                FROM message_sightings WHERE channel_id=? AND ts=?
                """,
                (channel, ts),
            ).fetchall()
            out["versions"] = [dict(v) for v in vers]
            out["sightings"] = [dict(s) for s in sights]
        return out
    def read_channel(
        self,
        channel: str,
        *,
        after: str | float | None = None,
        before: str | float | None = None,
        since: str | float | None = None,
        until: str | float | None = None,
        cursor: str | None = None,
        limit: int = 50,
        order: str = "newest",
        include_replies: bool = False,
        tz: str | None = None,
    ) -> dict[str, Any]:
        """Paginated channel read with keyset cursor (issue #12 P0-2/P0-3).

        Bounds: since/after inclusive, until/before exclusive.
        Max ``limit`` is 200.
        """
        from slack_cache_mcp.timeparse import parse_time_param, resolved_bounds_dict

        lim = max(1, min(int(limit), _READ_CHANNEL_MAX_LIMIT))
        # Prefer since/until; after/before are deprecated aliases with same semantics.
        lower_raw = since if since is not None else after
        upper_raw = until if until is not None else before
        since_b = parse_time_param(lower_raw, tz=tz, end=False) if lower_raw is not None else None
        until_b = parse_time_param(upper_raw, tz=tz, end=False) if upper_raw is not None else None

        sql = f"SELECT * FROM messages WHERE channel_id=? AND {_NOT_EDIT_ARTIFACT}"
        params: list[Any] = [channel]
        if not include_replies:
            sql += " AND (thread_ts IS NULL OR thread_ts=ts)"
        if since_b is not None:
            sql += " AND ts_num >= ?"
            params.append(since_b.epoch)
        if until_b is not None:
            sql += " AND ts_num < ?"
            params.append(until_b.epoch)
        if cursor:
            cur_ts = _decode_ts_cursor(cursor)
            cur_num = _ts_num(cur_ts)
            if order == "newest":
                sql += " AND ts_num < ?"
            else:
                sql += " AND ts_num > ?"
            params.append(cur_num)
        sql += " ORDER BY ts_num " + ("DESC" if order == "newest" else "ASC")
        sql += " LIMIT ?"
        params.append(lim + 1)
        rows = list(self._conn.execute(sql, params).fetchall())
        has_more = len(rows) > lim
        page = rows[:lim]
        next_cursor = _encode_ts_cursor(page[-1]["ts"]) if has_more and page else None
        truncated = has_more or lim >= _READ_CHANNEL_MAX_LIMIT
        return {
            "messages": [self._msg_dict(r) for r in page],
            "next_cursor": next_cursor,
            "has_more": has_more,
            "truncated": truncated and has_more,
            "limit": lim,
            "resolved": resolved_bounds_dict(since=since_b, until=until_b, tz=tz),
        }
    def get_thread(
        self,
        channel: str,
        thread_ts: str,
        *,
        limit: int = 200,
        max_observations: int = 20,
    ) -> dict[str, Any]:
        root = self.get_message(channel=channel, ts=thread_ts)
        lim = max(0, int(limit))
        # lim=0: metadata-only (empty page). lim>0: fetch lim+1 for has_more.
        fetch_n = 0 if lim == 0 else lim + 1
        reply_rows = list(
            self._conn.execute(
                f"""
                SELECT * FROM messages
                WHERE channel_id=? AND thread_ts=? AND ts!=?
                  AND {_NOT_EDIT_ARTIFACT}
                ORDER BY ts_num ASC LIMIT ?
                """,
                (channel, thread_ts, thread_ts, fetch_n),
            ).fetchall()
        )
        if lim == 0:
            replies = []
            # has_more decided after COUNT below.
            replies_has_more = False
        else:
            replies_has_more = len(reply_rows) > lim
            replies = reply_rows[:lim]
        captured_total = int(
            self._conn.execute(
                f"""
                SELECT COUNT(*) AS c FROM messages
                WHERE channel_id=? AND thread_ts=? AND ts!=?
                  AND {_NOT_EDIT_ARTIFACT}
                """,
                (channel, thread_ts, thread_ts),
            ).fetchone()["c"]
        )
        if lim == 0:
            replies_has_more = captured_total > 0
        meta = self._conn.execute(
            "SELECT * FROM threads WHERE channel_id=? AND thread_ts=?",
            (channel, thread_ts),
        ).fetchone()
        obs_lim = max(0, int(max_observations))
        observations = self._fetch_thread_observations(
            channel, thread_ts, limit=obs_lim
        )
        reported = meta["reply_count_reported"] if meta else None
        count_source = meta["count_source"] if meta else None
        coverage = (
            meta["coverage_state"]
            if meta and meta["coverage_state"]
            else _compute_coverage_state(
                reported,
                captured_total,
                last_reply_ts=meta["last_reply_ts"] if meta else None,
                reply_users=_parse_reply_users_json(
                    meta["reply_users_json"] if meta else None
                ),
            )
        )
        count_verified = _is_count_verified(
            coverage_state=coverage,
            count_source=count_source,
            reply_count_reported=reported,
            replies_captured=captured_total,
        )
        return {
            "root": root,
            "replies": [self._msg_dict(r) for r in replies],
            "missing_parent": root is None,
            "replies_captured": captured_total,
            "replies_returned": len(replies),
            "replies_has_more": replies_has_more,
            "reply_count_reported": reported,
            "reply_count_reported_source": (
                meta["reply_count_reported_source"] if meta else None
            ),
            "count_source": count_source,
            "count_verified": count_verified,
            "coverage_state": coverage,
            "reply_count_observed_at": (
                _pad_bare_iso_z(str(meta["reply_count_observed_at"]))
                if meta and meta["reply_count_observed_at"]
                else None
            ),
            "reply_count_last_seen": (
                _pad_bare_iso_z(str(meta["reply_count_last_seen"]))
                if meta and meta["reply_count_last_seen"]
                else None
            ),
            "observations": observations,
        }
    def get_context(
        self,
        channel: str,
        ts: str,
        *,
        before: int = 5,
        after: int = 5,
    ) -> dict[str, Any]:
        anchor = self.get_message(channel=channel, ts=ts)
        earlier = self._conn.execute(
            f"""
            SELECT * FROM messages WHERE channel_id=? AND ts_num < ?
              AND {_NOT_EDIT_ARTIFACT}
            ORDER BY ts_num DESC LIMIT ?
            """,
            (channel, _ts_num(ts), before),
        ).fetchall()
        later = self._conn.execute(
            f"""
            SELECT * FROM messages WHERE channel_id=? AND ts_num > ?
              AND {_NOT_EDIT_ARTIFACT}
            ORDER BY ts_num ASC LIMIT ?
            """,
            (channel, _ts_num(ts), after),
        ).fetchall()
        msgs = list(reversed([self._msg_dict(r) for r in earlier]))
        if anchor:
            msgs.append(anchor)
        msgs.extend(self._msg_dict(r) for r in later)
        return {
            "messages": msgs,
            "has_more_before": len(earlier) == before,
            "has_more_after": len(later) == after,
        }
    def resolve(
        self,
        name_or_id: str,
        *,
        kind: str = "any",
        workspace: str | None = None,
    ) -> list[dict[str, Any]]:
        raw = name_or_id.strip()
        q = raw.lstrip("#@")
        wants_dm = raw.startswith("@") or kind == "im"
        out: list[dict[str, Any]] = []
        if kind in ("any", "channel", "im"):
            sql = "SELECT * FROM channels WHERE channel_id=? OR name=? OR name LIKE ?"
            params: list[Any] = [q, q, f"%{q}%"]
            if workspace:
                sql += " AND workspace_key=?"
                params.append(workspace)
            for r in self._conn.execute(sql + " LIMIT 20", params).fetchall():
                conf = 1.0 if r["channel_id"] == q or r["name"] == q else 0.7
                out.append(
                    {
                        "id": r["channel_id"],
                        "kind": "channel",
                        "name": r["name"],
                        "workspace": r["workspace_key"],
                        "confidence": conf,
                    }
                )
            # PLAN §10.5: in:@user resolves to IM channel via im_user_id
            if wants_dm or kind in ("any", "im"):
                user_hits = self._conn.execute(
                    "SELECT user_id FROM users WHERE user_id=? OR name=? OR display_name=?",
                    (q, q, q),
                ).fetchall()
                user_ids = [r["user_id"] for r in user_hits] or ([q] if q.startswith("U") else [])
                for uid in user_ids:
                    im_sql = "SELECT * FROM channels WHERE kind='im' AND im_user_id=?"
                    im_params: list[Any] = [uid]
                    if workspace:
                        im_sql += " AND workspace_key=?"
                        im_params.append(workspace)
                    for r in self._conn.execute(im_sql + " LIMIT 5", im_params).fetchall():
                        out.append(
                            {
                                "id": r["channel_id"],
                                "kind": "channel",
                                "name": r["name"] or f"@{uid}",
                                "workspace": r["workspace_key"],
                                "confidence": 0.95,
                            }
                        )
        if kind in ("any", "user"):
            sql = "SELECT * FROM users WHERE user_id=? OR name=? OR display_name=? OR real_name LIKE ?"
            params = [q, q, q, f"%{q}%"]
            for r in self._conn.execute(sql + " LIMIT 20", params).fetchall():
                conf = 1.0 if r["user_id"] == q or r["name"] == q else 0.6
                out.append(
                    {
                        "id": r["user_id"],
                        "kind": "user",
                        "name": r["display_name"] or r["name"],
                        "workspace": workspace,
                        "confidence": conf,
                    }
                )
        if kind in ("any", "workspace"):
            for r in self._conn.execute(
                "SELECT * FROM workspaces WHERE workspace_key=? OR name=? OR domain=?",
                (q, q, q),
            ).fetchall():
                out.append(
                    {
                        "id": r["workspace_key"],
                        "kind": "workspace",
                        "name": r["name"],
                        "workspace": r["workspace_key"],
                        "confidence": 1.0,
                    }
                )
        out.sort(key=lambda x: -x["confidence"])
        return out
    def get_user(self, user: str, workspace: str | None = None) -> dict[str, Any] | None:
        row = self._conn.execute("SELECT * FROM users WHERE user_id=?", (user,)).fetchone()
        if not row:
            # try name
            row = self._conn.execute(
                "SELECT * FROM users WHERE name=? OR display_name=?",
                (user, user),
            ).fetchone()
        if not row:
            return None
        wss = [
            r["workspace_key"]
            for r in self._conn.execute(
                "SELECT workspace_key FROM user_workspaces WHERE user_id=?",
                (row["user_id"],),
            ).fetchall()
        ]
        return {
            "id": row["user_id"],
            "name": row["name"],
            "real_name": row["real_name"],
            "display_name": row["display_name"],
            "is_bot": bool(row["is_bot"]),
            "is_restricted": bool(row["is_restricted"]),
            "is_ultra_restricted": bool(row["is_ultra_restricted"]),
            "is_external": bool(row["is_external"]),
            "workspaces": wss,
        }
    def cache_status(
        self, workspace: str | None = None, channel: str | None = None
    ) -> dict[str, Any]:
        snap = self._conn.execute(
            "SELECT * FROM snapshots ORDER BY started_at DESC LIMIT 1"
        ).fetchone()
        msg_sql = f"SELECT COUNT(*) AS c FROM messages WHERE {_NOT_EDIT_ARTIFACT}"
        params: list[Any] = []
        wk: str | None = None
        if workspace:
            try:
                wk = self.resolve_workspace_key(workspace)
            except LookupError:
                wk = workspace
            msg_sql += " AND workspace_key=?"
            params.append(wk)
        count = self._conn.execute(msg_sql, params).fetchone()["c"]
        ea_sql = "SELECT COUNT(*) AS c FROM messages WHERE COALESCE(is_edit_artifact,0)=1"
        ea_params: list[Any] = []
        if wk is not None:
            ea_sql += " AND workspace_key=?"
            ea_params.append(wk)
        edit_artifacts = self._conn.execute(ea_sql, ea_params).fetchone()["c"]
        gens = self._conn.execute("SELECT COUNT(*) AS c FROM state_generations").fetchone()["c"]
        suspected = self._conn.execute(
            f"SELECT COUNT(*) AS c FROM messages WHERE deleted_state='suspected' AND {_NOT_EDIT_ARTIFACT}"
        ).fetchone()["c"]
        deleted = self._conn.execute(
            f"SELECT COUNT(*) AS c FROM messages WHERE deleted_state='deleted' AND {_NOT_EDIT_ARTIFACT}"
        ).fetchone()["c"]
        coverage_n = self._conn.execute("SELECT COUNT(*) AS c FROM coverage_ranges").fetchone()["c"]
        # Change metrics: recent snapshot stats
        recent = self._conn.execute(
            """
            SELECT trigger, COUNT(*) AS c,
                   SUM(states_decoded) AS states,
                   SUM(COALESCE(json_extract(stats_json, '$.generations_new'), 0)) AS gens_new
            FROM snapshots
            WHERE finished_at IS NOT NULL
            GROUP BY trigger
            """
        ).fetchall()
        by_trigger = {
            r["trigger"]: {
                "snapshots": r["c"],
                "states_decoded": r["states"],
            }
            for r in recent
        }
        channel_block: dict[str, Any] | None = None
        if channel:
            st = self._conn.execute(
                "SELECT * FROM channel_status WHERE channel_id=?", (channel,)
            ).fetchone()
            ranges = self._conn.execute(
                "SELECT start_ts, end_ts, contiguous_to_latest FROM coverage_ranges WHERE channel_id=?",
                (channel,),
            ).fetchall()
            channel_block = {
                "status": dict(st) if st else None,
                "coverage_ranges": [dict(r) for r in ranges],
            }
        devices = []
        for d in self.list_devices():
            sightings = self._conn.execute(
                "SELECT COUNT(*) AS c FROM message_sightings WHERE device_id=?",
                (d["device_id"],),
            ).fetchone()["c"]
            changes = self._conn.execute(
                "SELECT COUNT(*) AS c FROM change_log WHERE device_id=?",
                (d["device_id"],),
            ).fetchone()["c"]
            devices.append(
                {
                    "device_id": d["device_id"],
                    "label": d["label"],
                    "has_public_key": bool(d.get("public_key")),
                    "sightings": sightings,
                    "change_log_rows": changes,
                }
            )
        from slack_cache_mcp.sync.state_hash import compute_state_hash

        try:
            state_hash = compute_state_hash(self)
        except Exception:
            state_hash = None
        sources = [
            {
                "source_id": r["source_id"],
                "kind": r["kind"],
                "path_hint": r["path_hint"],
                "first_seen": r["first_seen"],
                "last_seen": r["last_seen"],
            }
            for r in self._conn.execute(
                """
                SELECT source_id, kind, path_hint, first_seen, last_seen
                FROM sources
                ORDER BY kind, path_hint
                """
            ).fetchall()
        ]
        hist_errors = self._historical_error_classes()
        hist_errors_last_run = self._historical_error_classes_last_run()
        yield_report = self.source_yield_report()
        hist_sources = [
            y
            for y in yield_report
            if "historical" in str(y.get("source_name") or "")
        ]
        # Distinct historical records (not the sum of per-run totals).
        hist_distinct = self._conn.execute(
            """
            SELECT COUNT(DISTINCT channel_id || '|' || ts) AS c
            FROM message_sightings
            WHERE source LIKE '%historical%'
            """
        ).fetchone()
        hist_distinct_n = int(hist_distinct["c"] or 0) if hist_distinct else 0
        errors_lifetime = sum(int(y.get("errors_lifetime") or 0) for y in hist_sources)
        classified_lifetime = sum(int(c.get("count") or 0) for c in hist_errors)
        if errors_lifetime > classified_lifetime:
            hist_errors = list(hist_errors) + [
                {
                    "class": "unclassified",
                    "count": errors_lifetime - classified_lifetime,
                }
            ]
        historical_metrics = {
            "messages": hist_distinct_n,
            "messages_sum_of_runs": sum(int(y.get("messages") or 0) for y in hist_sources),
            "messages_new": sum(int(y.get("messages_new") or 0) for y in hist_sources),
            "messages_matched": sum(int(y.get("messages_matched") or 0) for y in hist_sources),
            "messages_last_run": sum(int(y.get("messages_last_run") or 0) for y in hist_sources),
            "messages_new_last_run": sum(
                int(y.get("messages_new_last_run") or 0) for y in hist_sources
            ),
            "messages_matched_last_run": sum(
                int(y.get("messages_matched_last_run") or 0) for y in hist_sources
            ),
            "errors_last_run": sum(int(y.get("errors_last_run") or 0) for y in hist_sources),
            "errors_lifetime": errors_lifetime,
            "hard_errors_last_run": sum(
                int(y.get("hard_errors_last_run") or 0) for y in hist_sources
            ),
            "hard_errors_lifetime": sum(
                int(y.get("hard_errors_lifetime") or 0) for y in hist_sources
            ),
            "error_classes_last_run": hist_errors_last_run,
            "error_classes_lifetime": hist_errors,
        }
        # Per-workspace last_new_generation_at + staleness warning.
        gen_rows = self._conn.execute(
            """
            SELECT workspace_key, MAX(first_seen) AS last_new_generation_at
            FROM state_generations
            GROUP BY workspace_key
            """
        ).fetchall()
        last_new_by_ws = {
            str(r["workspace_key"]): str(r["last_new_generation_at"])
            for r in gen_rows
            if r["last_new_generation_at"]
        }
        latest_gen_at = max(last_new_by_ws.values()) if last_new_by_ws else None
        staleness_warning: str | None = None
        if latest_gen_at:
            try:
                latest_dt = datetime.fromisoformat(latest_gen_at.replace("Z", "+00:00"))
                age_h = (datetime.now(UTC) - latest_dt).total_seconds() / 3600.0
                if age_h >= 24:
                    staleness_warning = (
                        f"No new state generation since {latest_gen_at} "
                        f"({age_h:.1f}h ago)"
                    )
            except ValueError:
                pass
        scoped_gen = last_new_by_ws.get(wk) if wk is not None else latest_gen_at
        return {
            "messages": count,
            "edit_artifacts": edit_artifacts,
            "workspaces": len(self.list_workspaces()),
            "state_generations": gens,
            "deleted": deleted,
            "suspected": suspected,
            "coverage_ranges": coverage_n,
            "snapshots_by_trigger": by_trigger,
            "last_snapshot": dict(snap) if snap else None,
            # Keep channel as the caller-provided channel id (stable type: str|None)
            "channel": channel,
            # Provide structured per-channel info separately (stable type: dict|None)
            "channel_status": channel_block,
            "devices": devices,
            "sources": sources,
            "state_hash": state_hash,
            "schema_version": SCHEMA_VERSION,
            "source_yield": yield_report,
            "historical_error_classes": hist_errors,
            "historical_error_classes_last_run": hist_errors_last_run,
            "historical_metrics": historical_metrics,
            "last_new_generation_at": scoped_gen,
            "last_new_generation_by_workspace": last_new_by_ws,
            "staleness_warning": staleness_warning,
        }
    def _latest_cycle_snapshot_ids(self) -> set[str]:
        """Return all snapshot_ids belonging to the most recent snapshot cycle."""
        # Exclude auto_sighting and recovered_orphan placeholders so they never
        # outrank a real capture cycle in last-run metrics (issue #25 R6).
        latest = self._conn.execute(
            """
            SELECT snapshot_id, stats_json
            FROM snapshots
            WHERE COALESCE(trigger, '') NOT IN ('auto_sighting', 'recovered_orphan')
            ORDER BY COALESCE(started_at, '') DESC, rowid DESC
            LIMIT 1
            """
        ).fetchone()
        if latest is None:
            return set()
        latest_id = str(latest["snapshot_id"])
        latest_cycle: str | None = None
        with contextlib.suppress(TypeError, json.JSONDecodeError):
            parsed = json.loads(str(latest["stats_json"] or "{}"))
            if isinstance(parsed, dict) and parsed.get("cycle_id"):
                latest_cycle = str(parsed["cycle_id"])
        if not latest_cycle:
            return {latest_id}
        rows = self._conn.execute(
            """
            SELECT snapshot_id
            FROM snapshots
            WHERE COALESCE(trigger, '') NOT IN ('auto_sighting', 'recovered_orphan')
              AND json_valid(stats_json)
              AND json_extract(stats_json, '$.cycle_id') = ?
            """,
            (latest_cycle,),
        ).fetchall()
        return {str(r["snapshot_id"]) for r in rows} or {latest_id}
    def _rank_error_classes(
        self, totals: dict[str, int], *, limit: int = 10
    ) -> list[dict[str, Any]]:
        """Return top classes plus an ``other`` bucket so residuals stay classified."""
        ranked = sorted(totals.items(), key=lambda kv: -kv[1])
        top = ranked[:limit]
        rest = sum(v for _, v in ranked[limit:])
        out = [{"class": k, "count": v} for k, v in top]
        if rest:
            out.append({"class": "other", "count": rest})
        return out
    def _historical_error_classes(self, *, limit: int = 10) -> list[dict[str, Any]]:
        """Top decode-error classes from source_yield extras (lifetime)."""
        totals: dict[str, int] = {}
        for row in self._conn.execute(
            """
            SELECT extras_json FROM source_yield
            WHERE source_name LIKE '%historical%'
               OR source_name LIKE 'idb.%'
               OR source_name LIKE 'edge.idb.%'
            """
        ).fetchall():
            with contextlib.suppress(TypeError, json.JSONDecodeError):
                extras = json.loads(row["extras_json"] or "{}")
                classes = extras.get("error_classes") if isinstance(extras, dict) else None
                if isinstance(classes, dict):
                    for k, v in classes.items():
                        with contextlib.suppress(TypeError, ValueError):
                            totals[str(k)] = totals.get(str(k), 0) + int(v)
        return self._rank_error_classes(totals, limit=limit)
    def _historical_error_classes_last_run(
        self, *, limit: int = 10
    ) -> list[dict[str, Any]]:
        """Top decode-error classes across all snapshots in the latest cycle."""
        cycle_snaps = sorted(self._latest_cycle_snapshot_ids())
        if not cycle_snaps:
            return []
        placeholders = ",".join("?" for _ in cycle_snaps)
        totals: dict[str, int] = {}
        for row in self._conn.execute(
            f"""
            SELECT extras_json FROM source_yield
            WHERE snapshot_id IN ({placeholders})
              AND (
                source_name LIKE '%historical%'
                OR source_name LIKE 'idb.%'
                OR source_name LIKE 'edge.idb.%'
              )
            """,
            cycle_snaps,
        ).fetchall():
            with contextlib.suppress(TypeError, json.JSONDecodeError):
                extras = json.loads(row["extras_json"] or "{}")
                classes = extras.get("error_classes") if isinstance(extras, dict) else None
                if isinstance(classes, dict):
                    for k, v in classes.items():
                        with contextlib.suppress(TypeError, ValueError):
                            totals[str(k)] = totals.get(str(k), 0) + int(v)
        return self._rank_error_classes(totals, limit=limit)
    def search_fts(
        self,
        match_sql: str,
        *,
        limit: int,
        filters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        filt = dict(filters or {})
        if "deleted_mode" not in filt:
            filt["deleted_mode"] = "include" if filt.get("include_deleted") else "exclude"
        clause, fparams = _filter_clause(filt)
        sql = f"""
        SELECT m.*, bm25(messages_fts) AS rank
        FROM messages_fts
        JOIN messages m ON m.rowid = messages_fts.rowid
        WHERE messages_fts MATCH ?
        {clause}
        ORDER BY rank LIMIT ?
        """
        params: list[Any] = [match_sql, *fparams, limit]
        try:
            rows = self._conn.execute(sql, params).fetchall()
        except sqlite3.OperationalError:
            return []
        return [{**self._msg_dict(r), "score": -float(r["rank"])} for r in rows]
    def search_trigram(
        self,
        needle: str,
        *,
        limit: int,
        filters: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        filt = dict(filters or {})
        if "deleted_mode" not in filt:
            filt["deleted_mode"] = "include" if filt.get("include_deleted") else "exclude"
        clause, fparams = _filter_clause(filt)
        q = '"' + needle.replace('"', "") + '"'
        sql = f"""
        SELECT m.*
        FROM messages_trigram
        JOIN messages m ON m.rowid = messages_trigram.rowid
        WHERE messages_trigram MATCH ?
        {clause}
        LIMIT ?
        """
        params: list[Any] = [q, *fparams, limit]
        try:
            rows = self._conn.execute(sql, params).fetchall()
        except sqlite3.OperationalError:
            return []
        return [self._msg_dict(r) for r in rows]
    def search_filtered(
        self,
        *,
        limit: int,
        filters: dict[str, Any] | None = None,
        order: str = "DESC",
    ) -> list[dict[str, Any]]:
        """Filter-only search when the query has operators but no free text."""
        filt = dict(filters or {})
        if "deleted_mode" not in filt:
            filt["deleted_mode"] = "include" if filt.get("include_deleted") else "exclude"
        clause, fparams = _filter_clause(filt)
        direction = "ASC" if str(order).upper() == "ASC" else "DESC"
        sql = f"""
        SELECT m.*
        FROM messages m
        WHERE 1=1
        {clause}
        ORDER BY m.ts_num {direction}
        LIMIT ?
        """
        rows = self._conn.execute(sql, [*fparams, limit]).fetchall()
        return [self._msg_dict(r) for r in rows]
    def _nonstub_channel_payloads(self, channel_id: str) -> list[dict[str, Any]]:
        """Return non-stub channel change_log payloads ordered by row HLC (desc).

        ``seq`` is local arrival order and is not used — sync can insert an older
        peer fact after a newer one.

        Association-repair rows (``workspace_keys_reset``) are excluded: they
        snapshot the current primary and must not rank as directory evidence
        when that primary was still stub-poisoned.
        """
        from slack_cache_mcp.ingest.hlc import parse_hlc

        scored: list[tuple[tuple[int, int, str], dict[str, Any]]] = []
        for log in self._conn.execute(
            """
            SELECT hlc, payload_json FROM change_log
            WHERE entity='channel' AND entity_key=?
            """,
            (channel_id,),
        ):
            try:
                payload = json.loads(log["payload_json"] or "{}")
            except json.JSONDecodeError:
                continue
            if not isinstance(payload, dict):
                continue
            # Ignore association-repair snapshots — they may re-emit a wrong
            # primary after stub field-LWW; original observations stay below.
            if payload.get("workspace_keys_reset"):
                continue
            raw_candidate = payload.get("raw")
            praw: dict[str, Any] = raw_candidate if isinstance(raw_candidate, dict) else {}
            if praw.get("isNonExistent") or praw.get("is_non_existent"):
                continue
            if not payload.get("name") and str(payload.get("kind") or "unknown") == "unknown":
                continue
            hlc_s = str(log["hlc"] or "")
            try:
                score = parse_hlc(hlc_s)
            except ValueError:
                score = (0, 0, hlc_s)
            scored.append((score, payload))
        scored.sort(key=lambda item: item[0], reverse=True)
        return [payload for _score, payload in scored]
    @staticmethod
    def _payload_observed_workspace(payload: dict[str, Any]) -> str | None:
        """Workspace that extracted the channel; fall back for older log rows.

        Prefer ``observed_workspace_key`` over merged ``workspace_key``: after stub
        field-LWW, a real upsert can log observed=EHOME with workspace_key still
        poisoned (EOTHER). Treating the merged key as observation evidence would
        keep the poison in ``allowed`` and skip primary restore.
        """
        observed = payload.get("observed_workspace_key")
        if isinstance(observed, str) and observed:
            return observed
        primary = payload.get("workspace_key")
        if isinstance(primary, str) and primary:
            return primary
        return None
    def _stub_observed_workspaces(self, channel_id: str) -> set[str]:
        """Workspaces that only appeared via isNonExistent stub channel facts."""
        out: set[str] = set()
        for log in self._conn.execute(
            """
            SELECT payload_json FROM change_log
            WHERE entity='channel' AND entity_key=?
            """,
            (channel_id,),
        ):
            try:
                payload = json.loads(log["payload_json"] or "{}")
            except json.JSONDecodeError:
                continue
            if not isinstance(payload, dict):
                continue
            raw_candidate = payload.get("raw")
            praw: dict[str, Any] = raw_candidate if isinstance(raw_candidate, dict) else {}
            if not (praw.get("isNonExistent") or praw.get("is_non_existent")):
                continue
            key = self._payload_observed_workspace(payload)
            if key:
                out.add(key)
        return out
    def _workspace_keys_from_payloads(
        self, payloads: list[dict[str, Any]], *, stub_workspaces: set[str] | None = None
    ) -> list[str]:
        """Collect workspaces from non-stub sightings.

        Prefer ``observed_workspace_key`` (the workspace that extracted the channel).
        Fall back to primary ``workspace_key`` for older log rows. Also keep
        ``workspace_keys`` entries that are not known stub-only workspaces so
        legitimate shared-channel memberships from backfill survive rebuild.
        """
        banned = stub_workspaces or set()
        keys: list[str] = []
        seen: set[str] = set()

        def _add(wk: object) -> None:
            if isinstance(wk, str) and wk and wk not in seen and wk not in banned:
                seen.add(wk)
                keys.append(wk)

        for payload in payloads:
            _add(self._payload_observed_workspace(payload))
            for item in payload.get("workspace_keys") or []:
                _add(item)
        return keys
    def _replace_channel_workspaces(self, channel_id: str, workspace_keys: list[str]) -> None:
        self._conn.execute("DELETE FROM channel_workspaces WHERE channel_id=?", (channel_id,))
        for wk in workspace_keys:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO channel_workspaces(channel_id, workspace_key)
                VALUES (?, ?)
                """,
                (channel_id, wk),
            )
    def _force_restore_channel_from_payload(
        self,
        *,
        channel_id: str,
        good: dict[str, Any],
        hlc: str,
        device_id: str,
        allowed: list[str],
    ) -> list[str]:
        """Overwrite directory fields from ``good`` and reset associations."""
        seen_at = str(good.get("last_seen") or good.get("first_seen") or _utc_now())
        raw_candidate = good.get("raw")
        raw_obj: dict[str, Any] = raw_candidate if isinstance(raw_candidate, dict) else {}
        # Prefer observation provenance: merged workspace_key may still be stub-
        # poisoned after a real upsert that lost field-LWW on that column.
        restore_wk = self._payload_observed_workspace(good) or str(good.get("workspace_key") or "")
        ch = Channel(
            channel_id=channel_id,
            workspace_key=restore_wk,
            context_team_id=good.get("context_team_id"),
            name=good.get("name"),
            kind=str(good.get("kind") or "unknown"),
            is_ext_shared=bool(good.get("is_ext_shared")),
            is_archived=bool(good.get("is_archived")),
            is_member=bool(good.get("is_member")),
            topic=good.get("topic"),
            purpose=good.get("purpose"),
            im_user_id=good.get("im_user_id"),
            raw=raw_obj,
        )
        field_hlcs = {
            "workspace_key": hlc,
            "name": hlc,
            "topic": hlc,
            "purpose": hlc,
            "im_user_id": hlc,
            "context_team_id": hlc,
            _REPAIR_HLC_KEY: hlc,
        }
        self.upsert_channel(
            ch,
            hlc,
            seen_at,
            device_id=device_id,
            write_change_log=False,
            hlc_lww=True,
            commit=False,
            incoming_field_hlcs=field_hlcs,
            force_fields=True,
        )
        keys = list(allowed)
        if ch.workspace_key and ch.workspace_key not in keys:
            keys.append(ch.workspace_key)
        self._replace_channel_workspaces(channel_id, keys)
        self._emit_channel_association_repair(
            channel_id=channel_id,
            device_id=device_id,
            hlc=hlc,
            workspace_keys=keys,
        )
        return keys
    def _emit_channel_association_repair(
        self,
        *,
        channel_id: str,
        device_id: str,
        hlc: str,
        workspace_keys: list[str],
    ) -> None:
        stored = self._conn.execute(
            "SELECT * FROM channels WHERE channel_id=?", (channel_id,)
        ).fetchone()
        if stored is None:
            return
        # Persist association-repair marker so older peer repairs / legacy unions
        # cannot undo this reset (distinct from directory clock_repair).
        field_hlcs = _load_field_hlcs(stored["field_hlcs_json"])
        prev_assoc = field_hlcs.get(_ASSOC_REPAIR_HLC_KEY)
        if not prev_assoc or _hlc_dominates(hlc, prev_assoc):
            field_hlcs[_ASSOC_REPAIR_HLC_KEY] = hlc
            field_hlcs[_REPAIR_HLC_KEY] = hlc
            self._conn.execute(
                "UPDATE channels SET field_hlcs_json=? WHERE channel_id=?",
                (_dump_field_hlcs(field_hlcs), channel_id),
            )
            stored = self._conn.execute(
                "SELECT * FROM channels WHERE channel_id=?", (channel_id,)
            ).fetchone()
            if stored is None:
                return
        aliases = [
            {"name": row["name"], "first_seen": row["first_seen"]}
            for row in self._conn.execute(
                "SELECT name, first_seen FROM channel_aliases WHERE channel_id=?",
                (channel_id,),
            ).fetchall()
        ]
        try:
            raw_obj = json.loads(stored["raw_json"] or "{}")
        except json.JSONDecodeError:
            raw_obj = {}
        if not isinstance(raw_obj, dict):
            raw_obj = {}
        self.append_entity_change(
            hlc=hlc,
            device_id=device_id,
            entity="channel",
            entity_key=channel_id,
            payload={
                "channel_id": channel_id,
                "workspace_key": stored["workspace_key"],
                "workspace_keys": workspace_keys,
                "workspace_keys_reset": True,
                "aliases": [a["name"] for a in aliases],
                "alias_records": aliases,
                "context_team_id": stored["context_team_id"],
                "name": stored["name"],
                "kind": stored["kind"],
                "is_ext_shared": bool(stored["is_ext_shared"]),
                "is_archived": bool(stored["is_archived"]),
                "is_member": bool(stored["is_member"]),
                "topic": stored["topic"],
                "purpose": stored["purpose"],
                "im_user_id": stored["im_user_id"],
                "raw": raw_obj,
                "first_seen": stored["first_seen"],
                "last_seen": stored["last_seen"],
                "field_hlcs": {
                    k: v
                    for k, v in _load_field_hlcs(stored["field_hlcs_json"]).items()
                    if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
                },
                "clock_epoch": self.directory_clock_epoch(),
                "clock_repair": True,
            },
        )
    def repair_nonexistent_channel_stubs(
        self,
        *,
        device_id: str | None = None,
        commit: bool = True,
    ) -> dict[str, int]:
        """Restore stub-poisoned channels and drop stub-only workspace associations.

        Prefers the latest non-stub ``channel`` change_log payload for directory
        fields (association-repair snapshots excluded). Stub-only rows with no
        messages are deleted. Non-stub rows whose primary ``workspace_key`` is
        outside allowed evidence (stub field-LWW residue) are restored the same
        way. ``channel_workspaces`` is reset from non-stub evidence and peers
        receive ``workspace_keys_reset`` + ``clock_repair``.
        """
        from slack_cache_mcp.ingest.hlc import HLC

        restored = 0
        deleted = 0
        skipped = 0
        associations_fixed = 0
        if device_id is None:
            raise ValueError(
                "repair_nonexistent_channel_stubs requires the local device_id "
                "(pass ensure_local_device(...).device_id) so clock_repair outbox exports"
            )
        clock = HLC(device_id)
        # Dominate recent log HLCs and every channel row clock (sync can reorder seq).
        for row in self._conn.execute("SELECT hlc FROM change_log ORDER BY seq DESC LIMIT 256"):
            if row["hlc"]:
                clock.observe(str(row["hlc"]))
        for row in self._conn.execute("SELECT updated_hlc FROM channels"):
            if row["updated_hlc"]:
                clock.observe(str(row["updated_hlc"]))

        for crow in self._conn.execute("SELECT * FROM channels").fetchall():
            cid = crow["channel_id"]
            try:
                raw_obj = json.loads(crow["raw_json"] or "{}")
            except json.JSONDecodeError:
                raw_obj = {}
            if not isinstance(raw_obj, dict):
                raw_obj = {}
            is_stub = bool(raw_obj.get("isNonExistent") or raw_obj.get("is_non_existent"))
            payloads = self._nonstub_channel_payloads(cid)
            good = payloads[0] if payloads else None
            stub_ws = self._stub_observed_workspaces(cid)
            # Only ban workspaces that never appear as a real non-stub observation.
            # Use observation provenance only — merged workspace_key can still be
            # stub-poisoned after a real upsert (see _payload_observed_workspace).
            nonstub_observed: set[str] = set()
            for payload in payloads:
                key = self._payload_observed_workspace(payload)
                if key:
                    nonstub_observed.add(key)
            stub_only = stub_ws - nonstub_observed
            allowed = self._workspace_keys_from_payloads(payloads, stub_workspaces=stub_only)
            if not allowed and crow["workspace_key"] and not is_stub:
                allowed = [str(crow["workspace_key"])]

            if is_stub:
                if good is None:
                    msg_n = self._conn.execute(
                        "SELECT COUNT(*) AS c FROM messages WHERE channel_id=?",
                        (cid,),
                    ).fetchone()["c"]
                    if msg_n == 0:
                        self._conn.execute(
                            "DELETE FROM channel_workspaces WHERE channel_id=?", (cid,)
                        )
                        self._conn.execute("DELETE FROM channel_aliases WHERE channel_id=?", (cid,))
                        self._conn.execute("DELETE FROM channel_status WHERE channel_id=?", (cid,))
                        self._conn.execute("DELETE FROM channels WHERE channel_id=?", (cid,))
                        deleted += 1
                    else:
                        skipped += 1
                    continue

                if crow["updated_hlc"]:
                    clock.observe(str(crow["updated_hlc"]))
                hlc = clock.now()
                allowed = self._force_restore_channel_from_payload(
                    channel_id=cid,
                    good=good,
                    hlc=hlc,
                    device_id=device_id,
                    allowed=allowed,
                )
                restored += 1
                continue

            # Non-stub row: restore primary if stub field-LWW left workspace_key
            # outside allowed evidence, then drop stub-only associations.
            if not payloads:
                continue
            primary = str(crow["workspace_key"] or "")
            primary_bad = bool(primary) and (primary not in allowed or primary in stub_only)
            if primary_bad and good is not None:
                if crow["updated_hlc"]:
                    clock.observe(str(crow["updated_hlc"]))
                hlc = clock.now()
                allowed = self._force_restore_channel_from_payload(
                    channel_id=cid,
                    good=good,
                    hlc=hlc,
                    device_id=device_id,
                    allowed=allowed,
                )
                restored += 1
                continue

            current = {
                row["workspace_key"]
                for row in self._conn.execute(
                    "SELECT workspace_key FROM channel_workspaces WHERE channel_id=?",
                    (cid,),
                )
            }
            if crow["updated_hlc"]:
                clock.observe(str(crow["updated_hlc"]))
            hlc = clock.now()
            if current != set(allowed):
                self._replace_channel_workspaces(cid, allowed)
                associations_fixed += 1
            elif not stub_ws:
                continue
            # Associations already clean, but stub history exists: still stamp
            # _assoc_repair_hlc so later legacy workspace_keys unions cannot re-add stubs.
            self._emit_channel_association_repair(
                channel_id=cid,
                device_id=device_id,
                hlc=hlc,
                workspace_keys=allowed,
            )

        if commit:
            self._conn.commit()
        return {
            "restored": restored,
            "deleted": deleted,
            "skipped": skipped,
            "associations_fixed": associations_fixed,
        }
    def rebuild_fts(self) -> dict[str, int]:
        """Rebuild messages_fts and messages_trigram from the current messages view."""
        self._conn.execute("DELETE FROM messages_fts")
        self._conn.execute("DELETE FROM messages_trigram")
        rows = self._conn.execute(
            "SELECT rowid, search_text, user_id, channel_id FROM messages"
        ).fetchall()
        n = 0
        for r in rows:
            chan = r["channel_id"]
            crow = self._conn.execute(
                "SELECT name FROM channels WHERE channel_id=?", (chan,)
            ).fetchone()
            chan_name = crow["name"] if crow and crow["name"] else chan
            self._conn.execute(
                "INSERT INTO messages_fts(rowid, search_text, author, channel) VALUES (?, ?, ?, ?)",
                (r["rowid"], r["search_text"], r["user_id"] or "", chan_name),
            )
            self._conn.execute(
                "INSERT INTO messages_trigram(rowid, search_text) VALUES (?, ?)",
                (r["rowid"], r["search_text"]),
            )
            n += 1
        self._conn.commit()
        return {"rows": n}
    def embedding_coverage(self) -> dict[str, Any]:
        from slack_cache_mcp.store.sqlite.vec import try_load_sqlite_vec

        vec_ok = try_load_sqlite_vec(self._conn)
        has_docs = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='search_docs'"
        ).fetchone()
        has_vec = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='docs_vec'"
        ).fetchone()
        has_blob = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='doc_embeddings'"
        ).fetchone()
        pending = embedded = 0
        if has_docs:
            pending = int(
                self._conn.execute(
                    "SELECT COUNT(*) AS c FROM search_docs WHERE embedded_model IS NULL"
                ).fetchone()["c"]
            )
            embedded = int(
                self._conn.execute(
                    "SELECT COUNT(*) AS c FROM search_docs WHERE embedded_model IS NOT NULL"
                ).fetchone()["c"]
            )
        return {
            "vec_available": bool(has_docs and (has_blob or (vec_ok and has_vec))),
            "sqlite_vec": bool(vec_ok and has_vec),
            "pending": pending,
            "embedded": embedded,
        }
    def _merge_file_raw(self, file_id: str, incoming: dict[str, Any]) -> dict[str, Any]:
        """Merge a (possibly ID-only) file payload into any stored raw_json."""
        row = self._conn.execute(
            "SELECT raw_json FROM files WHERE file_id=?", (file_id,)
        ).fetchone()
        if not row or not row["raw_json"]:
            out = dict(incoming)
            out.setdefault("id", file_id)
            return out
        try:
            prev = json.loads(row["raw_json"])
        except (TypeError, json.JSONDecodeError):
            prev = {}
        if not isinstance(prev, dict):
            prev = {}
        merged = dict(prev)
        for k, v in incoming.items():
            if v is not None:
                merged[k] = v
        merged.setdefault("id", file_id)
        return merged
    def _upsert_file_row(
        self, f: FileMeta, hlc: str, seen_at: str, *, commit: bool = False
    ) -> None:
        # Preserve richer stored raw when the incoming object is a bare id stub.
        merged_raw = self._merge_file_raw(f.file_id, f.raw if isinstance(f.raw, dict) else {})
        raw = json.dumps(merged_raw, ensure_ascii=False)
        self._conn.execute(
            """
            INSERT INTO files(
              file_id, workspace_key, user_id, name, title, mimetype, filetype, size,
              created, preview_text, local_path, local_sha256, ocr_text, raw_json,
              first_seen, last_seen, updated_hlc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(file_id) DO UPDATE SET
              user_id=COALESCE(excluded.user_id, files.user_id),
              name=COALESCE(excluded.name, files.name),
              title=COALESCE(excluded.title, files.title),
              mimetype=COALESCE(excluded.mimetype, files.mimetype),
              filetype=COALESCE(excluded.filetype, files.filetype),
              size=COALESCE(excluded.size, files.size),
              preview_text=COALESCE(excluded.preview_text, files.preview_text),
              created=COALESCE(excluded.created, files.created),
              local_path=COALESCE(excluded.local_path, files.local_path),
              local_sha256=COALESCE(excluded.local_sha256, files.local_sha256),
              ocr_text=COALESCE(excluded.ocr_text, files.ocr_text),
              raw_json=excluded.raw_json,
              last_seen=excluded.last_seen,
              updated_hlc=excluded.updated_hlc
            """,
            (
                f.file_id,
                f.workspace_key,
                f.user_id,
                f.name,
                f.title,
                f.mimetype,
                f.filetype,
                f.size,
                f.created,
                f.preview_text,
                f.local_path,
                f.local_sha256,
                f.ocr_text,
                raw,
                seen_at,
                seen_at,
                hlc,
            ),
        )
        if commit:
            self._conn.commit()
    def upsert_file(
        self, f: FileMeta, hlc: str, seen_at: str, *, commit: bool = True
    ) -> None:
        self._upsert_file_row(f, hlc, seen_at, commit=commit)
    def upsert_reaction(
        self, rx: ReactionSet, hlc: str, *, commit: bool = True
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO reactions(channel_id, ts, emoji, count, users_json, observed_hlc)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(channel_id, ts, emoji) DO UPDATE SET
              count=excluded.count,
              users_json=excluded.users_json,
              observed_hlc=excluded.observed_hlc
            """,
            (rx.channel_id, rx.ts, rx.emoji, rx.count, json.dumps(rx.users), hlc),
        )
        if commit:
            self._conn.commit()
    def upsert_saved_item(
        self, item: SavedItem, seen_at: str, *, commit: bool = True
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO saved_items(
              workspace_key, item_type, item_id, channel_id, ts, state,
              date_created, date_due, raw_json, first_seen, last_seen
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(workspace_key, item_type, item_id) DO UPDATE SET
              channel_id=COALESCE(excluded.channel_id, saved_items.channel_id),
              ts=COALESCE(excluded.ts, saved_items.ts),
              state=COALESCE(excluded.state, saved_items.state),
              raw_json=excluded.raw_json,
              last_seen=excluded.last_seen
            """,
            (
                item.workspace_key,
                item.item_type,
                item.item_id,
                item.channel_id,
                item.ts,
                item.state,
                item.date_created,
                item.date_due,
                json.dumps(item.raw, ensure_ascii=False),
                seen_at,
                seen_at,
            ),
        )
        if commit:
            self._conn.commit()
    def upsert_canvas(self, doc: CanvasDoc, seen_at: str) -> None:
        self._conn.execute(
            """
            INSERT INTO canvases(
              canvas_id, workspace_key, channel_id, title, text, raw_json,
              content_sha256, first_seen, last_seen
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(canvas_id) DO UPDATE SET
              title=COALESCE(excluded.title, canvases.title),
              text=excluded.text,
              raw_json=excluded.raw_json,
              content_sha256=excluded.content_sha256,
              last_seen=excluded.last_seen
            """,
            (
                doc.canvas_id,
                doc.workspace_key,
                doc.channel_id,
                doc.title,
                doc.text,
                json.dumps(doc.raw, ensure_ascii=False),
                doc.content_sha256,
                seen_at,
                seen_at,
            ),
        )
        self._conn.execute(
            """
            INSERT OR IGNORE INTO canvas_versions(canvas_id, content_sha256, text, first_seen)
            VALUES (?, ?, ?, ?)
            """,
            (doc.canvas_id, doc.content_sha256, doc.text, seen_at),
        )
        self._conn.commit()
    def upsert_draft(self, draft: Draft, seen_at: str) -> None:
        self._conn.execute(
            """
            INSERT INTO drafts(
              workspace_key, draft_id, channel_id, thread_ts, text, last_updated,
              raw_json, first_seen, last_seen
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(workspace_key, draft_id) DO UPDATE SET
              text=excluded.text,
              raw_json=excluded.raw_json,
              last_seen=excluded.last_seen
            """,
            (
                draft.workspace_key,
                draft.draft_id,
                draft.channel_id,
                draft.thread_ts,
                draft.text,
                draft.last_updated,
                json.dumps(draft.raw, ensure_ascii=False),
                seen_at,
                seen_at,
            ),
        )
        self._conn.commit()
    def record_source_yield(
        self,
        snapshot_id: str,
        source_name: str,
        *,
        messages: int = 0,
        files: int = 0,
        canvases: int = 0,
        reactions: int = 0,
        saved_items: int = 0,
        drafts: int = 0,
        cache_entries: int = 0,
        errors: int = 0,
        extras: dict[str, Any] | None = None,
    ) -> None:
        self._conn.execute(
            """
            INSERT INTO source_yield(
              snapshot_id, source_name, messages, files, canvases, reactions,
              saved_items, drafts, cache_entries, errors, extras_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(snapshot_id, source_name) DO UPDATE SET
              messages=excluded.messages,
              files=excluded.files,
              canvases=excluded.canvases,
              reactions=excluded.reactions,
              saved_items=excluded.saved_items,
              drafts=excluded.drafts,
              cache_entries=excluded.cache_entries,
              errors=excluded.errors,
              extras_json=excluded.extras_json
            """,
            (
                snapshot_id,
                source_name,
                messages,
                files,
                canvases,
                reactions,
                saved_items,
                drafts,
                cache_entries,
                errors,
                json.dumps(extras or {}),
            ),
        )
        self._conn.commit()
    @staticmethod
    def _canonical_yield_source(source_name: str) -> str:
        if source_name == "idb.historical":
            return "idb.leveldb.historical"
        if source_name == "edge.idb.historical":
            return "edge.idb.leveldb.historical"
        return source_name
    def source_yield_report(self, *, limit: int = 50) -> list[dict[str, Any]]:
        canon_expr = """
            CASE
              WHEN sy.source_name IN ('idb.historical', 'idb.leveldb.historical')
                THEN 'idb.leveldb.historical'
              WHEN sy.source_name = 'edge.idb.historical'
                THEN 'edge.idb.leveldb.historical'
              ELSE sy.source_name
            END
        """
        agg_rows = self._conn.execute(
            f"""
            SELECT
              {canon_expr} AS canon,
              SUM(sy.messages) AS messages,
              SUM(
                CASE WHEN json_valid(sy.extras_json)
                  THEN COALESCE(CAST(json_extract(sy.extras_json, '$.messages_new') AS INTEGER), 0)
                  ELSE 0
                END
              ) AS messages_new,
              SUM(
                CASE WHEN json_valid(sy.extras_json)
                  THEN COALESCE(CAST(json_extract(sy.extras_json, '$.messages_matched') AS INTEGER), 0)
                  ELSE 0
                END
              ) AS messages_matched,
              SUM(sy.files) AS files,
              SUM(sy.canvases) AS canvases,
              SUM(sy.reactions) AS reactions,
              SUM(sy.saved_items) AS saved_items,
              SUM(sy.drafts) AS drafts,
              SUM(sy.cache_entries) AS cache_entries,
              SUM(sy.errors) AS errors,
              SUM(
                CASE WHEN json_valid(sy.extras_json)
                  THEN COALESCE(CAST(json_extract(sy.extras_json, '$.hard_errors') AS INTEGER), 0)
                  ELSE 0
                END
              ) AS hard_errors_lifetime
            FROM source_yield sy
            GROUP BY canon
            ORDER BY messages DESC, errors DESC, canon ASC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        if not agg_rows:
            return []

        canons = [str(r["canon"]) for r in agg_rows]
        canon_placeholders = ",".join("?" for _ in canons)
        latest_snap_rows = self._conn.execute(
            f"""
            SELECT canon, snapshot_id
            FROM (
              SELECT
                {canon_expr} AS canon,
                sy.snapshot_id AS snapshot_id,
                ROW_NUMBER() OVER (
                  PARTITION BY {canon_expr}
                  ORDER BY COALESCE(s.started_at, '') DESC, s.rowid DESC, sy.rowid DESC
                ) AS rn
              FROM source_yield sy
              LEFT JOIN snapshots s ON s.snapshot_id = sy.snapshot_id
              WHERE {canon_expr} IN ({canon_placeholders})
            )
            WHERE rn = 1
            """,
            canons,
        ).fetchall()
        last_snap_by_canon = {str(r["canon"]): str(r["snapshot_id"]) for r in latest_snap_rows}

        by_source: dict[str, dict[str, Any]] = {}
        for r in agg_rows:
            canon = str(r["canon"])
            err_n = int(r["errors"] or 0)
            by_source[canon] = {
                "source_name": canon,
                "messages": int(r["messages"] or 0),
                "messages_new": int(r["messages_new"] or 0),
                "messages_matched": int(r["messages_matched"] or 0),
                "files": int(r["files"] or 0),
                "canvases": int(r["canvases"] or 0),
                "reactions": int(r["reactions"] or 0),
                "saved_items": int(r["saved_items"] or 0),
                "drafts": int(r["drafts"] or 0),
                "cache_entries": int(r["cache_entries"] or 0),
                "errors": err_n,
                "errors_lifetime": err_n,
                "hard_errors_lifetime": int(r["hard_errors_lifetime"] or 0),
                "last_snapshot_id": last_snap_by_canon.get(canon, ""),
                "messages_last_run": 0,
                "messages_new_last_run": 0,
                "messages_matched_last_run": 0,
                "errors_last_run": 0,
                "hard_errors_last_run": 0,
                "skipped_unchanged_last_run": False,
            }

        latest_cycle_snaps = sorted(self._latest_cycle_snapshot_ids())
        if latest_cycle_snaps:
            snap_placeholders = ",".join("?" for _ in latest_cycle_snaps)
            cycle_rows = self._conn.execute(
                f"""
                SELECT source_name, messages, errors, extras_json
                FROM source_yield
                WHERE snapshot_id IN ({snap_placeholders})
                """,
                latest_cycle_snaps,
            ).fetchall()
            cycle_seen: dict[str, int] = {}
            cycle_skipped: dict[str, int] = {}
            for r in cycle_rows:
                canon = self._canonical_yield_source(str(r["source_name"]))
                bucket = by_source.get(canon)
                if bucket is None:
                    continue
                extras: dict[str, Any] = {}
                with contextlib.suppress(TypeError, json.JSONDecodeError):
                    parsed = json.loads(r["extras_json"] or "{}")
                    if isinstance(parsed, dict):
                        extras = parsed
                bucket["messages_last_run"] += int(r["messages"] or 0)
                bucket["messages_new_last_run"] += int(extras.get("messages_new") or 0)
                bucket["messages_matched_last_run"] += int(extras.get("messages_matched") or 0)
                bucket["errors_last_run"] += int(r["errors"] or 0)
                bucket["hard_errors_last_run"] += int(extras.get("hard_errors") or 0)
                cycle_seen[canon] = cycle_seen.get(canon, 0) + 1
                if extras.get("skipped_unchanged"):
                    cycle_skipped[canon] = cycle_skipped.get(canon, 0) + 1
            for canon, seen_n in cycle_seen.items():
                by_source[canon]["skipped_unchanged_last_run"] = (
                    seen_n > 0 and cycle_skipped.get(canon, 0) == seen_n
                )

        return list(by_source.values())
    def list_files(
        self,
        *,
        workspace: str | None = None,
        query: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM files WHERE 1=1"
        params: list[Any] = []
        if workspace:
            wk = self.resolve_workspace_key(workspace)
            sql += " AND workspace_key=?"
            params.append(wk)
        if query:
            sql += " AND (file_id = ? OR name LIKE ? OR title LIKE ? OR preview_text LIKE ?)"
            q = f"%{query}%"
            params.extend([query, q, q, q])
        sql += " ORDER BY last_seen DESC LIMIT ?"
        params.append(limit)
        rows = [dict(r) for r in self._conn.execute(sql, params).fetchall()]
        if not rows:
            return rows
        fids = [str(r["file_id"]) for r in rows]
        placeholders = ",".join("?" for _ in fids)
        link_rows = self._conn.execute(
            f"""
            SELECT mf.file_id, mf.channel_id, mf.ts,
                   COALESCE(m.workspace_key, c.workspace_key, f.workspace_key) AS workspace_key
            FROM message_files mf
            JOIN files f ON f.file_id = mf.file_id
            LEFT JOIN messages m ON m.channel_id = mf.channel_id AND m.ts = mf.ts
            LEFT JOIN channels c ON c.channel_id = mf.channel_id
            WHERE mf.file_id IN ({placeholders})
              AND COALESCE(m.is_edit_artifact, 0) = 0
            ORDER BY mf.ts DESC
            """,
            fids,
        ).fetchall()
        refs_by_file: dict[str, list[str]] = {}
        for lr in link_rows:
            wk_val = str(lr["workspace_key"] or "unknown")
            ref = f"slk://{wk_val}/{lr['channel_id']}/{lr['ts']}"
            bucket = refs_by_file.setdefault(str(lr["file_id"]), [])
            if ref not in bucket:
                bucket.append(ref)
        for r in rows:
            r["message_refs"] = refs_by_file.get(str(r["file_id"]), [])
        return rows
    def list_saved(
        self,
        *,
        workspace: str | None = None,
        state: str = "any",
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM saved_items WHERE 1=1"
        params: list[Any] = []
        if workspace:
            sql += " AND workspace_key=?"
            params.append(workspace)
        if state != "any":
            sql += " AND state=?"
            params.append(state)
        sql += " ORDER BY last_seen DESC LIMIT ?"
        params.append(limit)
        return [dict(r) for r in self._conn.execute(sql, params).fetchall()]
    def list_canvases(
        self,
        *,
        workspace: str | None = None,
        query: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        sql = "SELECT canvas_id, workspace_key, channel_id, title, content_sha256, first_seen, last_seen, length(text) AS text_len FROM canvases WHERE 1=1"
        params: list[Any] = []
        if workspace:
            sql += " AND workspace_key=?"
            params.append(workspace)
        if query:
            sql += " AND (title LIKE ? OR text LIKE ?)"
            q = f"%{query}%"
            params.extend([q, q])
        sql += " ORDER BY last_seen DESC LIMIT ?"
        params.append(limit)
        return [dict(r) for r in self._conn.execute(sql, params).fetchall()]
    def get_canvas(self, canvas_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM canvases WHERE canvas_id=?", (canvas_id,)
        ).fetchone()
        return dict(row) if row else None
    def list_messages_for_export(
        self,
        *,
        workspace: str | None = None,
        include_deleted: bool = False,
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM messages WHERE COALESCE(is_edit_artifact,0)=0"
        params: list[Any] = []
        if workspace:
            sql += " AND workspace_key=?"
            params.append(workspace)
        if not include_deleted:
            sql += " AND deleted_state='none'"
        sql += " ORDER BY channel_id, ts_num"
        return [dict(r) for r in self._conn.execute(sql, params).fetchall()]
    def upsert_search_doc(
        self,
        *,
        kind: str,
        workspace_key: str,
        channel_id: str | None,
        anchor_ts: str | None,
        start_ts: str | None,
        end_ts: str | None,
        text: str,
        message_rowid: int | None = None,
    ) -> int:
        text_sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
        existing = self._conn.execute(
            """
            SELECT doc_id, text_sha256 FROM search_docs
            WHERE kind=? AND workspace_key=?
              AND channel_id IS ?
              AND anchor_ts IS ?
              AND start_ts IS ?
              AND end_ts IS ?
            """,
            (kind, workspace_key, channel_id, anchor_ts, start_ts, end_ts),
        ).fetchone()
        if existing:
            if existing["text_sha256"] == text_sha:
                return int(existing["doc_id"])
            self._conn.execute(
                """
                UPDATE search_docs SET
                  text=?, text_sha256=?, embedded_model=NULL, embedded_at=NULL,
                  message_rowid=COALESCE(?, message_rowid)
                WHERE doc_id=?
                """,
                (text, text_sha, message_rowid, int(existing["doc_id"])),
            )
            with contextlib.suppress(sqlite3.OperationalError):
                self._conn.execute(
                    "DELETE FROM docs_vec WHERE doc_id=?", (int(existing["doc_id"]),)
                )
            return int(existing["doc_id"])
        cur = self._conn.execute(
            """
            INSERT INTO search_docs(
              kind, workspace_key, channel_id, anchor_ts, start_ts, end_ts,
              text, text_sha256, message_rowid
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                kind,
                workspace_key,
                channel_id,
                anchor_ts,
                start_ts,
                end_ts,
                text,
                text_sha,
                message_rowid,
            ),
        )
        return int(cur.lastrowid or 0)
    def _hit_passes_filters(
        self,
        hit: dict[str, Any],
        filt: dict[str, Any],
        *,
        kinds: list[str] | None,
        doc_kind: str | None,
    ) -> bool:
        if kinds and doc_kind and doc_kind not in kinds:
            return False
        if filt.get("channel_ids") and hit.get("channel_id") not in filt["channel_ids"]:
            return False
        if filt.get("workspace_key") and hit.get("workspace_key") != filt["workspace_key"]:
            return False
        deleted_mode = filt.get("deleted_mode", "exclude")
        ds = hit.get("deleted_state") or "none"
        if deleted_mode == "exclude" and ds != "none":
            return False
        if deleted_mode == "only" and ds == "none":
            return False
        if filt.get("user_ids") and hit.get("user_id") not in filt["user_ids"]:
            return False
        if filt.get("after") is not None:
            try:
                if float(hit.get("ts") or 0) < float(filt["after"]):
                    return False
            except (TypeError, ValueError):
                return False
        if filt.get("before") is not None:
            try:
                if float(hit.get("ts") or 0) >= float(filt["before"]):
                    return False
            except (TypeError, ValueError):
                return False
        # Re-check message-level predicates via a lightweight SQL probe when possible.
        if hit.get("channel_id") and hit.get("ts"):
            clause, params = _filter_clause(filt)
            row = self._conn.execute(
                f"SELECT 1 FROM messages m WHERE m.channel_id=? AND m.ts=? {clause}",
                [hit["channel_id"], hit["ts"], *params],
            ).fetchone()
            if not row:
                return False
        return True
    def search_vector(
        self,
        query_vec: Any,
        *,
        limit: int,
        filters: dict[str, Any] | None = None,
        kinds: list[str] | None = None,
        model_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """KNN over docs_vec or numpy ``doc_embeddings`` fallback."""
        from slack_cache_mcp.store.sqlite.vec import knn_docs, knn_docs_numpy, try_load_sqlite_vec

        has_docs = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='search_docs'"
        ).fetchone()
        if not has_docs:
            return []

        filt = dict(filters or {})
        if kinds and len(kinds) == 1:
            filt["kind"] = kinds[0]
        if model_id:
            filt["model_id"] = model_id

        has_vec = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='docs_vec'"
        ).fetchone()
        use_vec = bool(has_vec and try_load_sqlite_vec(self._conn))
        blob_n = 0
        with contextlib.suppress(sqlite3.OperationalError):
            blob_n = int(
                self._conn.execute("SELECT COUNT(*) AS c FROM doc_embeddings").fetchone()["c"]
            )

        def _consume(
            pairs: list[tuple[int, float]], *, out: list[dict[str, Any]], seen: set[int]
        ) -> None:
            for doc_id, distance in pairs:
                if doc_id in seen:
                    continue
                seen.add(doc_id)
                # Prefer authoritative blob distance when present.
                if blob_n > 0:
                    brow = self._conn.execute(
                        "SELECT embedding FROM doc_embeddings WHERE doc_id=?",
                        (doc_id,),
                    ).fetchone()
                    if brow is not None:
                        import numpy as np

                        from slack_cache_mcp.search.embedder import cosine_similarity

                        emb = np.frombuffer(brow["embedding"], dtype=np.float32)
                        distance = 1.0 - float(
                            cosine_similarity(np.asarray(query_vec, dtype=np.float32), emb)
                        )
                doc = self._conn.execute(
                    "SELECT * FROM search_docs WHERE doc_id=?", (doc_id,)
                ).fetchone()
                if not doc:
                    continue
                if model_id and doc["embedded_model"] != model_id:
                    continue
                hit = self._doc_to_search_hit(dict(doc), distance=distance)
                if hit is None:
                    continue
                if not self._hit_passes_filters(hit, filt, kinds=kinds, doc_kind=doc["kind"]):
                    continue
                out.append(hit)
                if len(out) >= limit:
                    return

        def _eligible_count(candidates: dict[int, float], *, need: int) -> int:
            n = 0
            for doc_id, distance in sorted(candidates.items(), key=lambda x: x[1]):
                doc = self._conn.execute(
                    "SELECT * FROM search_docs WHERE doc_id=?", (doc_id,)
                ).fetchone()
                if not doc:
                    continue
                if model_id and doc["embedded_model"] != model_id:
                    continue
                hit = self._doc_to_search_hit(dict(doc), distance=distance)
                if hit is None:
                    continue
                if not self._hit_passes_filters(hit, filt, kinds=kinds, doc_kind=doc["kind"]):
                    continue
                n += 1
                if n >= need:
                    return n
            return n

        best: dict[int, float] = {}
        vec_k_max = 4096
        if use_vec:
            k_pool = min(max(limit * 20, 200), vec_k_max)
            while True:
                pairs = knn_docs(self._conn, query_vec, k=k_pool, filters=filt)
                for doc_id, distance in pairs:
                    prev = best.get(doc_id)
                    if prev is None or distance < prev:
                        best[doc_id] = distance
                # Expand until enough *eligible* hits (post author/date filters).
                if (
                    _eligible_count(best, need=limit) >= limit
                    or k_pool >= vec_k_max
                    or len(pairs) < k_pool
                ):
                    break
                k_pool = min(k_pool * 2, vec_k_max)
            # Rescore vec candidates with authoritative blob distance (O(k)).
            if blob_n > 0 and best:
                import numpy as np

                from slack_cache_mcp.search.embedder import cosine_similarity

                q = np.asarray(query_vec, dtype=np.float32)
                for doc_id in list(best):
                    brow = self._conn.execute(
                        "SELECT embedding FROM doc_embeddings WHERE doc_id=?",
                        (doc_id,),
                    ).fetchone()
                    if brow is not None:
                        emb = np.frombuffer(brow["embedding"], dtype=np.float32)
                        best[doc_id] = 1.0 - float(cosine_similarity(q, emb))

        # Blob scan when vec is unavailable, blob-only/divergent docs exist, or
        # vec+filters still cannot fill the limit. Expand until eligible hits
        # satisfy ``limit`` (author/date/has:* filters apply after distance rank).
        from slack_cache_mcp.store.sqlite.vec import docs_vec_needs_reconcile

        need_blob_scan = False
        divergent = False
        if blob_n > 0:
            if not use_vec:
                need_blob_scan = True
            else:
                blob_only = 0
                with contextlib.suppress(sqlite3.OperationalError):
                    blob_only = int(
                        self._conn.execute(
                            """
                            SELECT COUNT(*) AS c FROM doc_embeddings e
                            WHERE NOT EXISTS (
                              SELECT 1 FROM docs_vec v WHERE v.doc_id = e.doc_id
                            )
                            """
                        ).fetchone()["c"]
                    )
                divergent = docs_vec_needs_reconcile(self._conn)
                if blob_only > 0 or divergent or _eligible_count(best, need=limit) < limit:
                    need_blob_scan = True
        if need_blob_scan:
            # Any predicate not pushed into knn SQL can hide nearer blobs.
            sql_keys = {
                "workspace_key",
                "channel_ids",
                "kind",
                "model_id",
                "deleted_mode",
                "include_deleted",
            }
            post_filter = any(
                k not in sql_keys and v not in (None, False, [], "") for k, v in filt.items()
            )
            # Unrestricted when no vec, post-filters, or known divergence;
            # otherwise expand a bounded pool until eligible hits fill.
            if not use_vec or post_filter or divergent:
                pairs = knn_docs_numpy(
                    self._conn,
                    query_vec,
                    k=None,
                    filters=filt,
                    kinds=kinds,
                    model_id=model_id,
                )
                for doc_id, distance in pairs:
                    prev = best.get(doc_id)
                    if prev is None or distance < prev:
                        best[doc_id] = distance
            else:
                blob_k = max(limit * 20, 200)
                while True:
                    pairs = knn_docs_numpy(
                        self._conn,
                        query_vec,
                        k=blob_k,
                        filters=filt,
                        kinds=kinds,
                        model_id=model_id,
                    )
                    for doc_id, distance in pairs:
                        prev = best.get(doc_id)
                        if prev is None or distance < prev:
                            best[doc_id] = distance
                    if (
                        _eligible_count(best, need=limit) >= limit
                        or blob_k >= blob_n
                        or len(pairs) < blob_k
                    ):
                        break
                    blob_k = min(blob_k * 2, blob_n)
        out: list[dict[str, Any]] = []
        seen: set[int] = set()
        ranked = sorted(best.items(), key=lambda x: x[1])
        _consume(ranked, out=out, seen=seen)
        return out
    def _doc_to_search_hit(self, doc: dict[str, Any], *, distance: float) -> dict[str, Any] | None:
        score = 1.0 / (1.0 + max(0.0, float(distance)))
        if doc["kind"] == "message" and doc.get("channel_id") and doc.get("anchor_ts"):
            msg = self.get_message(channel=doc["channel_id"], ts=doc["anchor_ts"])
            if not msg:
                return None
            return {**msg, "score": score, "doc_kind": "message", "doc_id": doc["doc_id"]}
        # Non-message docs: surface as synthetic hits anchored when possible.
        if (
            doc.get("channel_id")
            and doc.get("anchor_ts")
            and doc["kind"]
            in {
                "thread",
                "window",
            }
        ):
            msg = self.get_message(channel=doc["channel_id"], ts=doc["anchor_ts"])
            if msg:
                return {
                    **msg,
                    "score": score,
                    "doc_kind": doc["kind"],
                    "doc_id": doc["doc_id"],
                    "doc_text": doc["text"][:500],
                }
        return {
            "channel_id": doc.get("channel_id") or "",
            "ts": doc.get("anchor_ts") or "",
            "workspace_key": doc["workspace_key"],
            "user_id": None,
            "thread_ts": None,
            "text": doc["text"][:500],
            "subtype": None,
            "edited_ts": None,
            "deleted_state": "none",
            "version_count": 1,
            "ref": f"slk://{doc['workspace_key']}/{doc.get('channel_id') or '-'}/{doc.get('anchor_ts') or '-'}",
            "score": score,
            "doc_kind": doc["kind"],
            "doc_id": doc["doc_id"],
        }
    def list_threads(
        self,
        *,
        workspace: str | None = None,
        channel: str | None = None,
        subscribed_only: bool = False,
        active_after: str | None = None,
        limit: int = 50,
        tz: str | None = None,
        include_observations: bool = False,
        max_observations: int = 20,
    ) -> list[dict[str, Any]]:
        from slack_cache_mcp.timeparse import parse_time_param

        sql = """
            SELECT t.*,
                   COALESCE(m.workspace_key, c.workspace_key) AS workspace_key,
                   m.text AS root_text,
                   m.user_id,
                   (
                     SELECT COUNT(*) FROM messages r
                     WHERE r.channel_id=t.channel_id
                       AND r.thread_ts=t.thread_ts
                       AND r.ts!=t.thread_ts
                       AND COALESCE(r.is_edit_artifact, 0)=0
                   ) AS replies_captured_live
            FROM threads t
            LEFT JOIN messages m ON m.channel_id=t.channel_id AND m.ts=t.thread_ts
              AND COALESCE(m.is_edit_artifact, 0)=0
            LEFT JOIN channels c ON c.channel_id=t.channel_id
            WHERE 1=1
        """
        params: list[Any] = []
        if workspace:
            wk = self.resolve_workspace_key(workspace)
            sql += " AND COALESCE(m.workspace_key, c.workspace_key)=?"
            params.append(wk)
        if channel:
            sql += " AND t.channel_id=?"
            params.append(channel)
        if subscribed_only:
            sql += " AND t.subscribed=1"
        if active_after:
            sql += " AND CAST(COALESCE(t.last_reply_ts, t.thread_ts) AS REAL) >= ?"
            params.append(parse_time_param(active_after, tz=tz, end=False).epoch)
        sql += " ORDER BY CAST(COALESCE(t.last_reply_ts, t.thread_ts) AS REAL) DESC LIMIT ?"
        params.append(limit)
        out: list[dict[str, Any]] = []
        obs_lim = max(0, int(max_observations))
        for r in self._conn.execute(sql, params).fetchall():
            d = dict(r)
            captured = int(d.pop("replies_captured_live") or 0)
            d["replies_captured"] = captured
            reported = d.get("reply_count_reported")
            if not d.get("coverage_state"):
                d["coverage_state"] = _compute_coverage_state(
                    reported,
                    captured,
                    last_reply_ts=d.get("last_reply_ts"),
                    reply_users=_parse_reply_users_json(d.get("reply_users_json")),
                )
            d["count_verified"] = _is_count_verified(
                coverage_state=str(d["coverage_state"]),
                count_source=d.get("count_source"),
                reply_count_reported=reported,
                replies_captured=captured,
            )
            if include_observations:
                d["observations"] = self._fetch_thread_observations(
                    str(d["channel_id"]), str(d["thread_ts"]), limit=obs_lim
                )
            out.append(d)
        return out
    def whats_new(
        self,
        *,
        since: str | None = None,
        workspace: str | None = None,
        limit: int = 50,
        watermark_store: Path | None = None,
    ) -> dict[str, Any]:
        """Messages ingested since watermark; advances a scoped cursor.

        Filters on ``ingested_at`` (write time) or ``change_log.seq`` / rowid —
        never on ``first_seen`` (source capture time), so vault/IDB backfills are
        visible to incremental clients (issue #23 P1-3).
        """
        meta_key = "whats_new_watermark" + (f":{workspace}" if workspace else "")
        if not since:
            since = self._read_whats_new_cursor(meta_key, watermark_store)
        lim = min(limit, 200)
        use_seq = since.startswith("seq:")
        use_rowid = (not use_seq) and (since.startswith("rowid:") or since.isdigit())
        insert_bound: int | None = None
        if use_seq:
            after_seq = 0
            with contextlib.suppress(ValueError):
                after_seq = int(since.split(":", 1)[1])
            sql = f"""
                SELECT m.*, cl.seq AS change_seq
                FROM change_log cl
                JOIN messages m
                  ON m.channel_id = json_extract(cl.payload_json, '$.channel_id')
                 AND m.ts = json_extract(cl.payload_json, '$.ts')
                WHERE cl.entity='message_version' AND cl.seq > ?
                  AND m.deleted_state='none' AND {_NOT_EDIT_ARTIFACT_M}
            """
            params: list[Any] = [after_seq]
            order = " ORDER BY cl.seq ASC LIMIT ?"
        elif use_rowid:
            after_rowid = 0
            if since.startswith("rowid:"):
                with contextlib.suppress(ValueError):
                    after_rowid = int(since.split(":", 1)[1])
            else:
                after_rowid = int(since)
            sql = f"""
                SELECT * FROM messages
                WHERE deleted_state='none' AND rowid > ?
                  AND {_NOT_EDIT_ARTIFACT}
            """
            params = [after_rowid]
            order = " ORDER BY rowid ASC LIMIT ?"
        else:
            # ingested_at order (with ch/ts tie-break). Accept legacy:/ingested: prefixes
            # and bare ISO timestamps. Never filter on first_seen.
            body = since
            for prefix in ("legacy:", "ingested:"):
                if body.startswith(prefix):
                    body = body[len(prefix) :]
                    break
            bound_parts = body.split("#rowbound:")
            body_main = bound_parts[0]
            if len(bound_parts) == 2:
                with contextlib.suppress(ValueError):
                    insert_bound = int(bound_parts[1])
            if insert_bound is None:
                insert_bound = self._max_message_rowid()
            chunks = body_main.split("|")
            cur_ing = chunks[0]
            ingested_expr = "COALESCE(NULLIF(ingested_at, ''), first_seen)"
            if len(chunks) >= 3:
                sql = f"""
                    SELECT * FROM messages
                    WHERE deleted_state='none'
                      AND {_NOT_EDIT_ARTIFACT}
                      AND rowid <= ?
                      AND (
                        {ingested_expr} > ?
                        OR ({ingested_expr} = ? AND channel_id > ?)
                        OR ({ingested_expr} = ? AND channel_id = ? AND ts > ?)
                      )
                """
                params = [
                    insert_bound,
                    cur_ing,
                    cur_ing,
                    chunks[1],
                    cur_ing,
                    chunks[1],
                    chunks[2],
                ]
            else:
                sql = f"""
                    SELECT * FROM messages
                    WHERE {ingested_expr} >= ? AND deleted_state='none' AND rowid <= ?
                      AND {_NOT_EDIT_ARTIFACT}
                """
                params = [cur_ing, insert_bound]
            order = (
                f" ORDER BY {ingested_expr} ASC, channel_id ASC, ts ASC LIMIT ?"
            )
        if workspace:
            try:
                wk = self.resolve_workspace_key(workspace)
            except LookupError:
                wk = workspace
            sql += " AND workspace_key=?"
            params.append(wk)
        sql += order
        params.append(lim + 1)
        raw = list(self._conn.execute(sql, params).fetchall())
        has_more = len(raw) > lim
        page = raw[:lim]
        def _row_ingested(r: sqlite3.Row) -> str:
            # Must match SQL COALESCE(NULLIF(ingested_at,''), first_seen).
            with contextlib.suppress(IndexError, KeyError):
                raw_ing = r["ingested_at"]
                if raw_ing:
                    return str(raw_ing)
            return str(r["first_seen"])

        rows = [
            self._msg_dict(r)
            | {
                "first_seen": r["first_seen"],
                "ingested_at": _row_ingested(r),
            }
            for r in page
        ]
        grouped: dict[str, list[dict[str, Any]]] = {}
        for r in rows:
            grouped.setdefault(r["channel_id"], []).append(r)
        cursor_out: str | None = None
        if page:
            last = page[-1]
            if use_seq:
                new_mark = f"seq:{int(last['change_seq'])}"
                cursor_out = new_mark
            elif use_rowid:
                new_mark = f"rowid:{int(last['rowid'])}"
                cursor_out = new_mark
            elif has_more:
                last_ing = _row_ingested(last)
                new_mark = (
                    f"ingested:{last_ing}|{last['channel_id']}|{last['ts']}"
                    f"#rowbound:{insert_bound}"
                )
            else:
                # Timestamp order drained — hand off to insertion-order (rowid) cursor.
                new_mark = f"rowid:{int(insert_bound or 0)}"
                cursor_out = new_mark
                post_sql = (
                    f"SELECT 1 FROM messages WHERE deleted_state='none' "
                    f"AND {_NOT_EDIT_ARTIFACT} AND rowid > ?"
                )
                post_params: list[Any] = [insert_bound]
                if workspace:
                    try:
                        post_wk = self.resolve_workspace_key(workspace)
                    except LookupError:
                        post_wk = workspace
                    post_sql += " AND workspace_key=?"
                    post_params.append(post_wk)
                post_sql += " LIMIT 1"
                if self._conn.execute(post_sql, post_params).fetchone():
                    has_more = True
        else:
            # Empty page on timestamp cursor: switch to rowid immediately.
            new_mark = since if use_seq or use_rowid else f"rowid:{int(insert_bound or 0)}"
            cursor_out = new_mark
            if not use_seq and not use_rowid and insert_bound is not None:
                post_sql = (
                    f"SELECT 1 FROM messages WHERE deleted_state='none' "
                    f"AND {_NOT_EDIT_ARTIFACT} AND rowid > ?"
                )
                post_params = [insert_bound]
                if workspace:
                    try:
                        post_wk = self.resolve_workspace_key(workspace)
                    except LookupError:
                        post_wk = workspace
                    post_sql += " AND workspace_key=?"
                    post_params.append(post_wk)
                post_sql += " LIMIT 1"
                if self._conn.execute(post_sql, post_params).fetchone():
                    has_more = True
        if rows or not (use_rowid or use_seq):
            self._write_whats_new_cursor(meta_key, new_mark, watermark_store)
        return {
            "since": since,
            "watermark": new_mark,
            "cursor": cursor_out or new_mark,
            "has_more": has_more,
            "messages": rows,
            "by_channel": grouped,
        }
    def _max_message_rowid(self) -> int:
        row = self._conn.execute("SELECT MAX(rowid) AS r FROM messages").fetchone()
        return int(row["r"] or 0)
    def _dirty_window_map(self) -> dict[str, int]:
        """channel_id -> dirty generation (list form treated as generation 1)."""
        key = "window_dirty_channels"
        row = self._conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        if not row:
            return {}
        with contextlib.suppress(json.JSONDecodeError, TypeError):
            parsed = json.loads(row["value"])
            if isinstance(parsed, dict):
                out: dict[str, int] = {}
                for k, v in parsed.items():
                    with contextlib.suppress(TypeError, ValueError):
                        out[str(k)] = int(v)
                return out
            if isinstance(parsed, list):
                return {str(c): 1 for c in parsed}
        return {}
    def _write_dirty_window_map(self, data: dict[str, int]) -> None:
        key = "window_dirty_channels"
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (key, json.dumps(data)),
        )
    @contextmanager
    def read_txn(self) -> Iterator[None]:
        """Snapshot-isolated read transaction for MCP tools (issue #12 P1-6).

        Uses BEGIN DEFERRED so concurrent writers (WAL) cannot tear multi-statement
        reads. Overlapping readers on the shared connection are serialized with an
        RLock held for the entire outer transaction lifetime; nested same-thread
        calls share the lock and one outer TX (refcount) so an inner exit cannot
        COMMIT while an outer reader is still active.
        """
        self._read_txn_lock.acquire()
        started = False
        try:
            depth = self._read_txn_depth
            if depth == 0:
                try:
                    self._conn.execute("BEGIN DEFERRED")
                    started = True
                except sqlite3.OperationalError as exc:
                    if "within a transaction" not in str(exc).lower():
                        raise
                    # Already in a writer TX — share it without committing on exit.
                    started = False
            self._read_txn_depth = depth + 1
            try:
                yield
            finally:
                self._read_txn_depth = max(0, self._read_txn_depth - 1)
                if started and self._read_txn_depth == 0:
                    with contextlib.suppress(sqlite3.Error):
                        self._conn.execute("COMMIT")
        finally:
            self._read_txn_lock.release()
    def ensure_wal(self) -> str:
        """Confirm WAL journal mode is active; return the mode string."""
        row = self._conn.execute("PRAGMA journal_mode").fetchone()
        mode = str(row[0] if row else "")
        if mode.lower() != "wal" and not self.read_only:
            row2 = self._conn.execute("PRAGMA journal_mode=WAL").fetchone()
            mode = str(row2[0] if row2 else mode)
        return mode
    def stats(
        self,
        workspace: str,
        *,
        channel: str | None = None,
        since: str | None = None,
        until: str | None = None,
        tz: str | None = None,
        exclude_system_subtypes: bool = False,
        detail: bool = False,
    ) -> dict[str, Any]:
        """Period statistics for a workspace (issue #12 P1-7 / #15)."""
        from slack_cache_mcp.timeparse import parse_time_param, resolved_bounds_dict

        wk = self.resolve_workspace_key(workspace)
        since_b = parse_time_param(since, tz=tz, end=False) if since is not None else None
        until_b = parse_time_param(until, tz=tz, end=False) if until is not None else None

        where = f"workspace_key=? AND {_NOT_EDIT_ARTIFACT}"
        params: list[Any] = [wk]
        if channel:
            where += " AND channel_id=?"
            params.append(channel)
        if since_b is not None:
            where += " AND ts_num >= ?"
            params.append(since_b.epoch)
        if until_b is not None:
            where += " AND ts_num < ?"
            params.append(until_b.epoch)

        system_where = where
        system_params = list(params)
        if exclude_system_subtypes:
            placeholders = ",".join("?" for _ in _SYSTEM_SUBTYPES)
            where += f" AND (subtype IS NULL OR subtype NOT IN ({placeholders}))"
            params.extend(sorted(_SYSTEM_SUBTYPES))

        def _count(extra: str = "", extra_params: list[Any] | None = None) -> int:
            sql = f"SELECT COUNT(*) AS c FROM messages WHERE {where}{extra}"
            return int(self._conn.execute(sql, params + (extra_params or [])).fetchone()["c"])

        messages = _count()
        top_level = _count(" AND (thread_ts IS NULL OR thread_ts=ts)")
        replies = _count(" AND thread_ts IS NOT NULL AND thread_ts!=ts")

        # Always compute system subtype count against the unfiltered message set.
        placeholders = ",".join("?" for _ in _SYSTEM_SUBTYPES)
        system_count = int(
            self._conn.execute(
                f"SELECT COUNT(*) AS c FROM messages WHERE {system_where}"
                f" AND subtype IN ({placeholders})",
                system_params + sorted(_SYSTEM_SUBTYPES),
            ).fetchone()["c"]
        )

        ea_where = "workspace_key=? AND COALESCE(is_edit_artifact,0)=1"
        ea_params: list[Any] = [wk]
        if channel:
            ea_where += " AND channel_id=?"
            ea_params.append(channel)
        if since_b is not None:
            ea_where += " AND ts_num >= ?"
            ea_params.append(since_b.epoch)
        if until_b is not None:
            ea_where += " AND ts_num < ?"
            ea_params.append(until_b.epoch)
        excluded_edit_artifacts = int(
            self._conn.execute(
                f"SELECT COUNT(*) AS c FROM messages WHERE {ea_where}", ea_params
            ).fetchone()["c"]
        )

        # Threads started in period (root ts in bounds)
        thr_where = "1=1"
        thr_params: list[Any] = []
        if channel:
            thr_where += " AND t.channel_id=?"
            thr_params.append(channel)
        thr_where += " AND COALESCE(m.workspace_key, c.workspace_key)=?"
        thr_params.append(wk)
        if since_b is not None:
            thr_where += " AND CAST(t.thread_ts AS REAL) >= ?"
            thr_params.append(since_b.epoch)
        if until_b is not None:
            thr_where += " AND CAST(t.thread_ts AS REAL) < ?"
            thr_params.append(until_b.epoch)
        if exclude_system_subtypes:
            # Keep roots with no message row; filter known system subtypes.
            thr_where += (
                f" AND (m.ts IS NULL OR m.subtype IS NULL"
                f" OR m.subtype NOT IN ({placeholders}))"
            )
            thr_params.extend(sorted(_SYSTEM_SUBTYPES))

        since_epoch = since_b.epoch if since_b is not None else None
        until_epoch = until_b.epoch if until_b is not None else None

        win_cond = ""
        win_params: list[Any] = []
        if since_epoch is not None:
            win_cond += " AND r.ts_num >= ?"
            win_params.append(since_epoch)
        if until_epoch is not None:
            win_cond += " AND r.ts_num < ?"
            win_params.append(until_epoch)

        started_rows = self._conn.execute(
            f"""
            SELECT t.channel_id, t.thread_ts, t.coverage_state, t.count_source,
                   t.last_reply_ts, t.reply_users_json,
                   t.reply_count_reported AS reported_raw,
                   COALESCE(t.reply_count_reported, 0) AS reported,
                   (
                     SELECT COUNT(*) FROM messages r
                     WHERE r.channel_id=t.channel_id AND r.thread_ts=t.thread_ts
                       AND r.ts!=t.thread_ts AND COALESCE(r.is_edit_artifact,0)=0
                   ) AS captured,
                   (
                     SELECT COUNT(*) FROM messages r
                     WHERE r.channel_id=t.channel_id AND r.thread_ts=t.thread_ts
                       AND r.ts!=t.thread_ts AND COALESCE(r.is_edit_artifact,0)=0
                       {win_cond}
                   ) AS captured_in_window
            FROM threads t
            LEFT JOIN messages m ON m.channel_id=t.channel_id AND m.ts=t.thread_ts
              AND COALESCE(m.is_edit_artifact, 0)=0
            LEFT JOIN channels c ON c.channel_id=t.channel_id
            WHERE {thr_where}
            """,
            win_params + thr_params,
        ).fetchall()

        def _is_last_reply_uncaptured(
            cid: str, tts: str, last_reply: str | None
        ) -> bool:
            if not last_reply:
                return False
            found = self._conn.execute(
                """
                SELECT 1 FROM messages
                WHERE channel_id=? AND thread_ts=? AND ts=?
                  AND COALESCE(is_edit_artifact,0)=0
                """,
                (cid, tts, last_reply),
            ).fetchone()
            return found is None

        def _obs_pair_at_or_before(cid: str, tts: str, edge_epoch: float | None) -> tuple[int | None, str | None]:
            """Highest raw observation (rc, lr) at or before a window edge."""
            if edge_epoch is None:
                row = self._conn.execute(
                    """
                    SELECT reply_count, latest_reply
                    FROM thread_observations
                    WHERE channel_id=? AND thread_ts=?
                      AND source NOT IN ('captured_floor','recovered_backup')
                      AND source NOT LIKE 'derived.%'
                      AND reply_count IS NOT NULL AND latest_reply IS NOT NULL
                    ORDER BY reply_count DESC, CAST(latest_reply AS REAL) DESC
                    LIMIT 1
                    """,
                    (cid, tts),
                ).fetchone()
            else:
                row = self._conn.execute(
                    """
                    SELECT reply_count, latest_reply
                    FROM thread_observations
                    WHERE channel_id=? AND thread_ts=?
                      AND source NOT IN ('captured_floor','recovered_backup')
                      AND source NOT LIKE 'derived.%'
                      AND reply_count IS NOT NULL AND latest_reply IS NOT NULL
                      AND CAST(latest_reply AS REAL) < ?
                    ORDER BY reply_count DESC, CAST(latest_reply AS REAL) DESC
                    LIMIT 1
                    """,
                    (cid, tts, edge_epoch),
                ).fetchone()
            if row is None:
                return None, None
            return int(row["reply_count"]), str(row["latest_reply"])

        def _window_missing_bounds(
            *,
            cid: str,
            tts: str,
            reported_n: int,
            captured_n: int,
            captured_in_win: int,
            last_reply: str | None,
        ) -> tuple[int, int]:
            miss = max(0, reported_n - captured_n)
            last_in_win = False
            last_out_win = False
            if last_reply:
                lr_num = _ts_num(str(last_reply))
                in_since = since_epoch is None or lr_num >= since_epoch
                in_until = until_epoch is None or lr_num < until_epoch
                last_in_win = in_since and in_until
                last_out_win = not last_in_win
            last_uncap = (
                _is_last_reply_uncaptured(cid, tts, last_reply)
                if last_reply
                else False
            )
            has_cap_out = captured_in_win < captured_n
            tts_num = _ts_num(str(tts))
            root_in_win = (since_epoch is None or tts_num >= since_epoch) and (
                until_epoch is None or tts_num < until_epoch
            )
            bounded_until_ok = (until_epoch is None) or last_in_win
            all_in_win = (
                root_in_win
                and bounded_until_ok
                and (not last_out_win)
                and (not has_cap_out)
            )
            if all_in_win:
                min_c = miss
                if last_in_win and last_uncap:
                    min_c = max(min_c, 1)
            elif last_in_win and last_uncap:
                min_c = 1
            else:
                min_c = 0
            max_c = max(0, miss - 1) if last_uncap and last_out_win else miss
            # Observed count growth is not a safe upper bound on missing replies:
            # deletions can offset additions and tips can omit earlier captures
            # (issue #25 Copilot R4). Keep the inventory-derived conservative max.
            max_c = max(max_c, min_c)
            return min_c, max_c

        threads_started = {
            "complete": 0,
            "complete_unverified": 0,
            "partial": 0,
            "never_opened": 0,
            "stale": 0,
            "no_replies": 0,
            "total": 0,
        }
        reported_sum = 0
        captured_sum = 0
        missing_min = 0
        missing_max = 0
        missing_detail: list[dict[str, Any]] = []
        for r in started_rows:
            state = r["coverage_state"] or _compute_coverage_state(
                r["reported_raw"],
                r["captured"],
                last_reply_ts=r["last_reply_ts"],
                reply_users=_parse_reply_users_json(r["reply_users_json"]),
            )
            if state not in threads_started or state == "complete_unverified":
                state = "partial"
            threads_started[state] = threads_started.get(state, 0) + 1
            if state == "no_replies":
                continue
            threads_started["total"] += 1
            reported_n = int(r["reported"] or 0)
            captured_n = int(r["captured"] or 0)
            captured_win_n = int(r["captured_in_window"] or 0)
            verified = _is_count_verified(
                coverage_state=state,
                count_source=r["count_source"],
                reply_count_reported=r["reported_raw"],
                replies_captured=captured_n,
            )
            if state == "complete" and not verified:
                threads_started["complete_unverified"] += 1
            reported_sum += reported_n
            captured_sum += captured_n
            miss = max(0, reported_n - captured_n)
            min_contrib, max_contrib = _window_missing_bounds(
                cid=str(r["channel_id"]),
                tts=str(r["thread_ts"]),
                reported_n=reported_n,
                captured_n=captured_n,
                captured_in_win=captured_win_n,
                last_reply=r["last_reply_ts"],
            )
            missing_min += min_contrib
            missing_max += max_contrib
            if detail and (miss > 0 or min_contrib > 0 or max_contrib > 0 or not verified):
                missing_detail.append(
                    {
                        "channel_id": r["channel_id"],
                        "thread_ts": r["thread_ts"],
                        "kind": "started",
                        "coverage_state": state,
                        "count_source": r["count_source"],
                        "count_verified": verified,
                        "reported": reported_n,
                        "captured": captured_n,
                        "missing": miss,
                        "missing_min_contrib": min_contrib,
                        "missing_max_contrib": max_contrib,
                        "last_reply_ts": r["last_reply_ts"],
                    }
                )

        # Older threads active: captured reply in window OR last_reply_ts in window.
        older_active = 0
        older_captured_replies = 0
        older_missing_replies = 0
        if since_b is not None:
            older_where = "COALESCE(m.workspace_key, c.workspace_key)=?"
            older_params: list[Any] = [wk]
            if channel:
                older_where += " AND t.channel_id=?"
                older_params.append(channel)
            older_where += " AND CAST(t.thread_ts AS REAL) < ?"
            older_params.append(since_b.epoch)
            if exclude_system_subtypes:
                older_where += (
                    f" AND (m.ts IS NULL OR m.subtype IS NULL"
                    f" OR m.subtype NOT IN ({placeholders}))"
                )
                older_params.extend(sorted(_SYSTEM_SUBTYPES))
            activity_parts: list[str] = []
            if until_b is not None:
                activity_parts.append(
                    """EXISTS (
                         SELECT 1 FROM messages r
                         WHERE r.channel_id=t.channel_id AND r.thread_ts=t.thread_ts
                           AND r.ts!=t.thread_ts AND COALESCE(r.is_edit_artifact,0)=0
                           AND r.ts_num >= ? AND r.ts_num < ?
                       )"""
                )
                older_params.extend([since_b.epoch, until_b.epoch])
                activity_parts.append(
                    """(
                         t.last_reply_ts IS NOT NULL AND t.last_reply_ts != ''
                         AND CAST(t.last_reply_ts AS REAL) >= ?
                         AND CAST(t.last_reply_ts AS REAL) < ?
                       )"""
                )
                older_params.extend([since_b.epoch, until_b.epoch])
            else:
                activity_parts.append(
                    """EXISTS (
                         SELECT 1 FROM messages r
                         WHERE r.channel_id=t.channel_id AND r.thread_ts=t.thread_ts
                           AND r.ts!=t.thread_ts AND COALESCE(r.is_edit_artifact,0)=0
                           AND r.ts_num >= ?
                       )"""
                )
                older_params.append(since_b.epoch)
                activity_parts.append(
                    """(
                         t.last_reply_ts IS NOT NULL AND t.last_reply_ts != ''
                         AND CAST(t.last_reply_ts AS REAL) >= ?
                       )"""
                )
                older_params.append(since_b.epoch)
            older_where += " AND (" + " OR ".join(activity_parts) + ")"
            older_rows = self._conn.execute(
                f"""
                SELECT t.channel_id, t.thread_ts, t.coverage_state, t.count_source,
                       t.last_reply_ts, t.reply_users_json,
                       t.reply_count_reported AS reported_raw,
                       COALESCE(t.reply_count_reported, 0) AS reported,
                       (
                         SELECT COUNT(*) FROM messages r
                         WHERE r.channel_id=t.channel_id AND r.thread_ts=t.thread_ts
                           AND r.ts!=t.thread_ts AND COALESCE(r.is_edit_artifact,0)=0
                       ) AS captured,
                       (
                         SELECT COUNT(*) FROM messages r
                         WHERE r.channel_id=t.channel_id AND r.thread_ts=t.thread_ts
                           AND r.ts!=t.thread_ts AND COALESCE(r.is_edit_artifact,0)=0
                           AND r.ts_num >= ?
                           {("AND r.ts_num < ?" if until_b is not None else "")}
                       ) AS captured_in_window
                FROM threads t
                LEFT JOIN messages m ON m.channel_id=t.channel_id AND m.ts=t.thread_ts
                  AND COALESCE(m.is_edit_artifact, 0)=0
                LEFT JOIN channels c ON c.channel_id=t.channel_id
                WHERE {older_where}
                """,
                (
                    [since_b.epoch]
                    + ([until_b.epoch] if until_b is not None else [])
                    + older_params
                ),
            ).fetchall()
            older_active = len(older_rows)
            for r in older_rows:
                reported_n = int(r["reported"] or 0)
                captured_n = int(r["captured"] or 0)
                captured_win_n = int(r["captured_in_window"] or 0)
                state = r["coverage_state"] or _compute_coverage_state(
                    r["reported_raw"],
                    captured_n,
                    last_reply_ts=r["last_reply_ts"],
                    reply_users=_parse_reply_users_json(r["reply_users_json"]),
                )
                verified = _is_count_verified(
                    coverage_state=state,
                    count_source=r["count_source"],
                    reply_count_reported=r["reported_raw"],
                    replies_captured=captured_n,
                )
                miss = max(0, reported_n - captured_n)
                older_captured_replies += captured_win_n
                min_contrib, max_contrib = _window_missing_bounds(
                    cid=str(r["channel_id"]),
                    tts=str(r["thread_ts"]),
                    reported_n=reported_n,
                    captured_n=captured_n,
                    captured_in_win=captured_win_n,
                    last_reply=r["last_reply_ts"],
                )
                missing_min += min_contrib
                missing_max += max_contrib
                older_missing_replies += max_contrib
                if detail and (miss > 0 or min_contrib > 0 or max_contrib > 0 or not verified):
                    missing_detail.append(
                        {
                            "channel_id": r["channel_id"],
                            "thread_ts": r["thread_ts"],
                            "kind": "older",
                            "coverage_state": state,
                            "count_source": r["count_source"],
                            "count_verified": verified,
                            "reported": reported_n,
                            "captured": captured_n,
                            "missing": miss,
                            "missing_min_contrib": min_contrib,
                            "missing_max_contrib": max_contrib,
                            "last_reply_ts": r["last_reply_ts"],
                        }
                    )

        missing_replies: dict[str, Any] = {"min": missing_min, "max": missing_max}
        if detail:
            missing_replies["detail"] = missing_detail

        snap_row = self._conn.execute(
            "SELECT MAX(finished_at) AS as_of FROM snapshots WHERE finished_at IS NOT NULL"
        ).fetchone()
        as_of = str(snap_row["as_of"]) if snap_row and snap_row["as_of"] else None

        chan_rows = self._conn.execute(
            """
            SELECT DISTINCT channel_id FROM (
              SELECT channel_id FROM channels WHERE workspace_key=?
              UNION
              SELECT channel_id FROM channel_workspaces WHERE workspace_key=?
              UNION
              SELECT channel_id FROM messages WHERE workspace_key=?
            )
            ORDER BY channel_id
            """,
            (wk, wk, wk),
        ).fetchall()
        chan_ids = [str(cr["channel_id"]) for cr in chan_rows]
        if channel:
            chan_ids = [cid for cid in chan_ids if cid == channel]

        channels_freshness: dict[str, dict[str, Any]] = {}
        for cid in chan_ids:
            cap_row = self._conn.execute(
                """
                SELECT ts FROM messages
                WHERE channel_id=? AND COALESCE(is_edit_artifact,0)=0
                ORDER BY ts_num DESC LIMIT 1
                """,
                (cid,),
            ).fetchone()
            cs_row = self._conn.execute(
                """
                SELECT latest_ts_reported, newest_captured_ts
                FROM channel_status WHERE channel_id=?
                """,
                (cid,),
            ).fetchone()
            newest_captured: str | None = (
                str(cap_row["ts"])
                if cap_row and cap_row["ts"]
                else (
                    str(cs_row["newest_captured_ts"])
                    if cs_row and cs_row["newest_captured_ts"]
                    else None
                )
            )
            candidates: list[str] = []
            if newest_captured:
                candidates.append(newest_captured)
            if cs_row and cs_row["latest_ts_reported"]:
                candidates.append(str(cs_row["latest_ts_reported"]))
            thr_max = self._conn.execute(
                """
                SELECT
                  (
                    SELECT last_reply_ts FROM threads
                    WHERE channel_id=? AND last_reply_ts IS NOT NULL AND last_reply_ts!=''
                    ORDER BY CAST(last_reply_ts AS REAL) DESC LIMIT 1
                  ) AS max_lr,
                  (
                    SELECT thread_ts FROM threads
                    WHERE channel_id=?
                    ORDER BY CAST(thread_ts AS REAL) DESC LIMIT 1
                  ) AS max_tts
                """,
                (cid, cid),
            ).fetchone()
            if thr_max:
                if thr_max["max_lr"]:
                    candidates.append(str(thr_max["max_lr"]))
                if thr_max["max_tts"]:
                    candidates.append(str(thr_max["max_tts"]))
            newest_known = (
                max(candidates, key=_ts_num) if candidates else None
            )
            if not channel and newest_captured is None and newest_known is None:
                continue
            possibly_incomplete = bool(
                newest_known
                and (
                    not newest_captured
                    or _ts_num(newest_known) > _ts_num(newest_captured)
                )
            )
            channels_freshness[cid] = {
                "newest_captured_ts": newest_captured,
                "newest_known_ts": newest_known,
                "possibly_incomplete": possibly_incomplete,
            }

        return {
            "workspace": wk,
            "channel": channel,
            "as_of": as_of,
            "channels": channels_freshness,
            "messages": messages,
            "top_level": top_level,
            "replies": replies,
            "excluded_edit_artifacts": excluded_edit_artifacts,
            "system_subtype_messages": system_count,
            "threads_started": threads_started,
            "reported_replies": reported_sum,
            "captured_replies": captured_sum,
            "missing_replies": missing_replies,
            "older_threads_active": older_active,
            "older_threads_captured_replies": older_captured_replies,
            "older_threads_missing_replies": older_missing_replies,
            "resolved": resolved_bounds_dict(since=since_b, until=until_b, tz=tz),
            "exclude_system_subtypes": exclude_system_subtypes,
        }
    def _begin_immediate(self) -> bool:
        """Start BEGIN IMMEDIATE. True if we opened it (caller may commit).

        Only treats 'within a transaction' as already-locked; lock timeouts raise.
        """
        try:
            self._conn.execute("BEGIN IMMEDIATE")
            return True
        except sqlite3.OperationalError as exc:
            if "within a transaction" in str(exc).lower():
                return False
            raise
    @staticmethod
    def _process_alive(pid: int) -> bool:
        """Best-effort liveness for legacy-only meta holders during upgrades."""
        if pid <= 0:
            return False
        if sys.platform == "win32":
            import ctypes

            process_query_limited_information = 0x1000
            handle = ctypes.windll.kernel32.OpenProcess(
                process_query_limited_information, False, int(pid)
            )
            if not handle:
                # Distinguish access-denied (live) from missing (dead).
                err = ctypes.GetLastError()
                return err == 5  # ERROR_ACCESS_DENIED
            ctypes.windll.kernel32.CloseHandle(handle)
            return True
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError:
            return False
        return True
    def _embed_lock_paths(self) -> list[Path]:
        """Sidecar paths deduplicated by file identity (not string equality).

        Includes an inode-keyed lock, path-string sidecars, and any existing
        ``*embedding_op*.lock`` already in the DB directory (so an older build
        holding a symlink alias sidecar blocks us instead of overlapping).
        """
        resolved_db = self.path.resolve()
        parent = resolved_db.parent
        candidates: list[Path] = []
        with contextlib.suppress(OSError):
            st = resolved_db.stat()
            candidates.append(parent / f".embedding_op.{st.st_dev}-{st.st_ino}.lock")
        candidates.append(Path(str(resolved_db) + ".embedding_op.lock"))
        candidates.append(Path(str(self.path) + ".embedding_op.lock"))
        # Only this archive's basename sidecars — never other DBs in the dir.
        stem = resolved_db.name
        with contextlib.suppress(OSError):
            direct = parent / f"{stem}.embedding_op.lock"
            candidates.append(direct)
        unique: list[Path] = []
        for p in candidates:
            p.parent.mkdir(parents=True, exist_ok=True)
            if not p.exists():
                with contextlib.suppress(OSError):
                    p.write_text("0", encoding="utf-8")
            dup = False
            for u in unique:
                try:
                    if os.path.samefile(p, u):
                        dup = True
                        break
                except OSError:
                    if p.resolve() == u.resolve():
                        dup = True
                        break
            if not dup:
                unique.append(p)
        return unique
    def _lock_embed_file(self, fh: TextIO) -> None:
        """Exclusive, non-blocking byte-range / flock; raises OSError if busy."""
        fh.seek(0)
        if fh.read(1) == "":
            fh.write("0")
            fh.flush()
        fh.seek(0)
        if sys.platform == "win32":
            import msvcrt

            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    def _unlock_embed_file(self, fh: TextIO) -> None:
        fh.seek(0)
        if sys.platform == "win32":
            import msvcrt

            with contextlib.suppress(OSError):
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            with contextlib.suppress(OSError):
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    def _probe_file_locks_busy(self) -> bool:
        """True if any dual-path sidecar is currently held by another process."""
        for path in self._embed_lock_paths():
            try:
                fh = path.open("a+")
            except OSError:
                continue
            try:
                self._lock_embed_file(fh)
            except OSError:
                fh.close()
                return True
            with contextlib.suppress(Exception):
                self._unlock_embed_file(fh)
            with contextlib.suppress(Exception):
                fh.close()
        return False
    def _parse_legacy_embed_meta(
        self, raw: str | None
    ) -> tuple[str, int | None, str | None] | None:
        """Return ``(owner, pid, protocol)`` for a dual-protocol meta lock row."""
        if not raw:
            return None
        with contextlib.suppress(json.JSONDecodeError, TypeError, ValueError):
            data = json.loads(raw)
            if isinstance(data, dict) and data.get("owner"):
                pid_raw = data.get("pid")
                pid = int(pid_raw) if pid_raw is not None else None
                if pid is None:
                    m = self._LEGACY_EMBED_OP_OWNER_RE.match(str(data["owner"]))
                    if m:
                        pid = int(m.group(1))
                protocol = str(data["protocol"]) if data.get("protocol") else None
                return str(data["owner"]), pid, protocol
        m = self._LEGACY_EMBED_OP_OWNER_RE.match(raw)
        if m:
            return raw, int(m.group(1)), None
        return raw, None, None
    def _legacy_meta_blocks(self, owner: str, *, holding_files: bool) -> bool:
        """True if another live holder still owns the meta lock row.

        ``file+meta`` claims are authoritative only while the OS file lock is
        held. When we already hold the files, prior ``file+meta`` rows are
        superseded. Legacy-only rows still use PID liveness.
        """
        row = self._conn.execute(
            "SELECT value FROM meta WHERE key=?", (self._EMBED_OP_LOCK_META_KEY,)
        ).fetchone()
        parsed = self._parse_legacy_embed_meta(str(row["value"]) if row else None)
        if not parsed:
            return False
        other, pid, protocol = parsed
        if other == owner:
            return False
        if protocol == "file+meta":
            if holding_files:
                return False
            return self._probe_file_locks_busy()
        if pid is not None:
            return self._process_alive(pid)
        # Opaque legacy row without PID: preserve exclusion.
        return True
    def _claim_legacy_meta(
        self, owner: str, *, holding_files: bool, lease_s: float | None = None
    ) -> bool:
        """Claim/refresh the meta lock under IMMEDIATE; False if blocked."""
        lease = self._EMBED_OP_LOCK_LEASE_S if lease_s is None else float(lease_s)
        started = self._begin_immediate()
        try:
            if self._legacy_meta_blocks(owner, holding_files=holding_files):
                if started:
                    self._conn.commit()
                return False
            # Short renewable expires_at so 918c1ec-era lease readers can
            # recover after a crash; renew_embedding_op_lock refreshes it.
            payload = json.dumps(
                {
                    "owner": owner,
                    "pid": os.getpid(),
                    "expires_at": time.time() + max(lease, 1.0),
                    "protocol": "file+meta",
                }
            )
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (self._EMBED_OP_LOCK_META_KEY, payload),
            )
            if started:
                self._conn.commit()
            return True
        except Exception:
            if started:
                with contextlib.suppress(sqlite3.Error):
                    self._conn.rollback()
            raise
    def _clear_legacy_meta(self, owner: str) -> None:
        started = self._begin_immediate()
        try:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key=?",
                (self._EMBED_OP_LOCK_META_KEY,),
            ).fetchone()
            parsed = self._parse_legacy_embed_meta(str(row["value"]) if row else None)
            if parsed and parsed[0] == owner:
                self._conn.execute(
                    "DELETE FROM meta WHERE key=?",
                    (self._EMBED_OP_LOCK_META_KEY,),
                )
            if started:
                self._conn.commit()
        except Exception:
            if started:
                with contextlib.suppress(sqlite3.Error):
                    self._conn.rollback()
            raise
    def _release_embed_file_lock(self) -> None:
        owner = self._embed_lock_owner
        fhs = list(self._embed_lock_fhs)
        self._embed_lock_fhs = []
        self._embed_lock_owner = None
        for fh in fhs:
            with contextlib.suppress(Exception):
                self._unlock_embed_file(fh)
            with contextlib.suppress(Exception):
                fh.close()
        if owner is not None:
            with contextlib.suppress(Exception):
                self._clear_legacy_meta(owner)
    def embedding_op_lock_held(self) -> bool:
        """True when the OS file lock or a live legacy meta holder is present."""
        if self._embed_lock_fhs:
            return True
        with contextlib.suppress(Exception):
            if self._legacy_meta_blocks(owner="", holding_files=False):
                return True
        return self._probe_file_locks_busy()
    def embedding_op_lock_owned(self, owner: str) -> bool:
        """True if this repository instance holds the lock for ``owner``."""
        return bool(self._embed_lock_fhs) and self._embed_lock_owner == owner
    def acquire_embedding_op_lock(self, owner: str, *, lease_s: float | None = None) -> bool:
        """Acquire crash-released OS file locks, then dual-protocol meta claim.

        File locks are taken first so claim/steal races cannot leave an active
        file holder without metadata. ``lease_s`` is ignored.
        """
        del lease_s
        if self._embed_lock_fhs:
            return self._embed_lock_owner == owner
        fhs: list[TextIO] = []
        claimed_meta = False
        try:
            for path in self._embed_lock_paths():
                path.parent.mkdir(parents=True, exist_ok=True)
                fh: TextIO = path.open("a+")
                fhs.append(fh)
                self._lock_embed_file(fh)
            if not self._claim_legacy_meta(owner, holding_files=True):
                raise OSError("embedding_op_meta_blocked")
            claimed_meta = True
            self._embed_lock_fhs = fhs
            self._embed_lock_owner = owner
            return True
        except Exception:
            for fh in fhs:
                with contextlib.suppress(Exception):
                    self._unlock_embed_file(fh)
                with contextlib.suppress(Exception):
                    fh.close()
            if claimed_meta:
                with contextlib.suppress(Exception):
                    self._clear_legacy_meta(owner)
            return False
    def renew_embedding_op_lock(self, owner: str, *, lease_s: float | None = None) -> bool:
        """Fence + refresh short meta lease while the OS lock is held.

        Ownership check and lease write happen under one IMMEDIATE transaction
        so a legacy worker cannot slip in between.
        """
        if not self.embedding_op_lock_owned(owner):
            return False
        lease = self._EMBED_OP_LOCK_LEASE_S if lease_s is None else float(lease_s)
        started = self._begin_immediate()
        try:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key=?",
                (self._EMBED_OP_LOCK_META_KEY,),
            ).fetchone()
            parsed = self._parse_legacy_embed_meta(str(row["value"]) if row else None)
            # Missing or foreign row = lost ownership (do not recreate).
            if not parsed or parsed[0] != owner:
                if started:
                    self._conn.commit()
                return False
            payload = json.dumps(
                {
                    "owner": owner,
                    "pid": os.getpid(),
                    "expires_at": time.time() + max(lease, 1.0),
                    "protocol": "file+meta",
                }
            )
            self._conn.execute(
                """
                INSERT INTO meta(key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """,
                (self._EMBED_OP_LOCK_META_KEY, payload),
            )
            if started:
                self._conn.commit()
            return True
        except Exception:
            if started:
                with contextlib.suppress(sqlite3.Error):
                    self._conn.rollback()
            raise
    def heartbeat_embedding_op_lock(self) -> bool:
        """Renew the short meta lease if this instance holds the op lock.

        Called from long rebuild/embed loops so 918c1ec-era lease readers
        cannot steal mid-operation.
        """
        owner = self._embed_lock_owner
        if not owner or not self._embed_lock_fhs:
            return True
        return self.renew_embedding_op_lock(owner)
    def release_embedding_op_lock(self, owner: str) -> None:
        """Release the OS file locks and dual-protocol meta row if owned."""
        if self._embed_lock_owner != owner:
            return
        self._release_embed_file_lock()
    def _ensure_dirty_seq_initialized(self) -> None:
        """Seed ``window_dirty_seq`` above legacy map gens; never overwrite."""
        key = "window_dirty_seq"
        row = self._conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        if row:
            return
        existing_max = max(self._dirty_window_map().values(), default=0)
        # INSERT OR IGNORE — a concurrent mark must not be clobbered by a
        # stale legacy seed computed before that mark committed.
        self._conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES (?, ?)",
            (key, str(existing_max)),
        )
    def _next_dirty_generation(self) -> int:
        """Monotonic generation that never restarts after acknowledgements."""
        self._ensure_dirty_seq_initialized()
        key = "window_dirty_seq"
        row = self._conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        current = int(row["value"]) if row else 0
        existing_max = max(self._dirty_window_map().values(), default=0)
        n = max(current, existing_max) + 1
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (key, str(n)),
        )
        return n
    def mark_windows_dirty(self, channel_id: str) -> None:
        """Queue a channel for deferred window-doc rebuild (bump generation)."""
        started = self._begin_immediate()
        try:
            data = self._dirty_window_map()
            data[channel_id] = self._next_dirty_generation()
            self._write_dirty_window_map(data)
            if started:
                self._conn.commit()
        except Exception:
            if started:
                with contextlib.suppress(sqlite3.Error):
                    self._conn.rollback()
            raise
    def peek_dirty_window_channels(self) -> list[tuple[str, int]]:
        """Return (channel_id, generation) without clearing."""
        started = self._begin_immediate()
        try:
            self._ensure_dirty_seq_initialized()
            out = list(self._dirty_window_map().items())
            if started:
                self._conn.commit()
            return out
        except Exception:
            if started:
                with contextlib.suppress(sqlite3.Error):
                    self._conn.rollback()
            raise
    def ack_dirty_window_channel(self, channel_id: str, generation: int) -> None:
        """Ack only if ``generation`` still matches (newer marks stay dirty)."""
        started = self._begin_immediate()
        try:
            self._ensure_dirty_seq_initialized()
            data = self._dirty_window_map()
            cur = data.get(channel_id)
            if cur is not None and int(cur) == int(generation):
                del data[channel_id]
                self._write_dirty_window_map(data)
            if started:
                self._conn.commit()
        except Exception:
            if started:
                with contextlib.suppress(sqlite3.Error):
                    self._conn.rollback()
            raise
    def _read_whats_new_cursor(self, meta_key: str, store: Path | None) -> str:
        default = "1970-01-01T00:00:00Z"
        if store is not None:
            try:
                data = json.loads(store.read_text(encoding="utf-8"))
                val = data.get(meta_key)
                if isinstance(val, str) and val:
                    return val
            except (OSError, json.JSONDecodeError):
                pass
        if not self.read_only:
            row = self._conn.execute("SELECT value FROM meta WHERE key=?", (meta_key,)).fetchone()
            if row:
                return str(row["value"])
        return default
    def _write_whats_new_cursor(self, meta_key: str, value: str, store: Path | None) -> None:
        if store is not None:
            data: dict[str, Any] = {}
            with contextlib.suppress(OSError, json.JSONDecodeError):
                data = json.loads(store.read_text(encoding="utf-8"))
            data[meta_key] = value
            store.parent.mkdir(parents=True, exist_ok=True)
            store.write_text(json.dumps(data, indent=2), encoding="utf-8")
            return
        if self.read_only:
            return
        self._conn.execute(
            """
            INSERT INTO meta(key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """,
            (meta_key, value),
        )
        self._conn.commit()
    def scan_for_token_leak(self) -> list[str]:
        """Return table names where xox* bytes appear (should be empty)."""
        offenders: list[str] = []
        for table in (
            "message_versions",
            "messages",
            "workspaces",
            "channels",
            "users",
            "change_log",
            "files",
            "saved_items",
            "canvases",
            "drafts",
            "search_docs",
        ):
            try:
                rows = self._conn.execute(f"SELECT * FROM {table}").fetchall()
            except sqlite3.Error:
                continue
            for r in rows:
                blob = " ".join("" if v is None else str(v) for v in r).encode("utf-8", "replace")
                if _XOX_RE.search(blob):
                    offenders.append(table)
                    break
        return offenders
