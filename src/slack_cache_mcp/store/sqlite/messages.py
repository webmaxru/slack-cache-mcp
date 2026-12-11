"""SqliteRepository mixin: MessagesMixin."""
from __future__ import annotations

# Star-imported helpers keep mixin bodies readable.
# ruff: noqa: F403, F405
import contextlib
import json
import sqlite3
from typing import Any

from slack_cache_mcp.domain.models import (
    FileMeta,
    MessageObservation,
)
from slack_cache_mcp.ingest.projection import (
    VersionCandidate,
    choose_current,
    deleted_state_for,
    max_merge_thread_meta,
)
from slack_cache_mcp.store.sqlite.helpers import *  # noqa: F403


class MessagesMixin:
    _conn: sqlite3.Connection
    def _ensure_content_sha_aliases_table(self) -> None:
        """Persist old→canonical content hashes across sync imports (issue #15)."""
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS content_sha_aliases (
              channel_id TEXT NOT NULL,
              ts TEXT NOT NULL,
              old_sha TEXT NOT NULL,
              new_sha TEXT NOT NULL,
              PRIMARY KEY (channel_id, ts, old_sha)
            ) STRICT
            """
        )

    def record_content_sha_alias(
        self, channel_id: str, ts: str, old_sha: str, new_sha: str
    ) -> None:
        """Remember a legacy→canonical content hash mapping."""
        if not channel_id or not ts or not old_sha or not new_sha or old_sha == new_sha:
            return
        self._ensure_content_sha_aliases_table()
        self._conn.execute(
            """
            INSERT INTO content_sha_aliases(channel_id, ts, old_sha, new_sha)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(channel_id, ts, old_sha) DO UPDATE SET new_sha=excluded.new_sha
            """,
            (channel_id, ts, old_sha, new_sha),
        )

    def _delete_chimera_thread_observations_v10(self) -> int:
        """Delete raw-source observation rows that fail inventory chimera invariants.

        Tip-only cross-observation deletes (older higher-rc vs newer lower-rc, or
        tip behind ``threads.last_reply_ts``) are unsafe: genuine reply deletions
        produce valid ``(5,150)`` then ``(4,200)`` history that v11 must still see.
        Only inventory-backed lag/under-cover on complete threads are removed here
        (same evidence as v11; issue #25 Copilot R5).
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
        for channel_id, thread_ts in touched:
            self._reresolve_thread_reply_meta(
                channel_id,
                thread_ts,
                cleanup=True,
                cleared_tips=cleared_by_thread.get((channel_id, thread_ts)),
            )
        return deleted

    def _rebackfill_ingested_at_min_v11(self) -> int:
        """Force ingested_at to the earliest *local* version HLC / first_seen (issue #25 P1-4).

        Peer change_log HLCs record the peer's write clock, not this archive's
        ingestion time, so they are excluded from the MIN walk.
        """
        updated = 0
        # Seed empty from first_seen.
        for table in ("messages", "message_versions", "message_sightings"):
            cols = {
                row[1] for row in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
            }
            if "ingested_at" not in cols or "first_seen" not in cols:
                continue
            self._conn.execute(
                f"""
                UPDATE {table}
                SET ingested_at=CASE
                  WHEN ingested_at IS NULL OR ingested_at='' THEN first_seen
                  WHEN first_seen IS NOT NULL AND first_seen!='' AND first_seen < ingested_at
                  THEN first_seen
                  ELSE ingested_at
                END
                """
            )
        # Walk local message_version change_log in seq order; keep MIN wall time.
        # Iterate the cursor (no fetchall) so large outboxes do not load every
        # payload into memory at once (issue #25 Copilot R7).
        earliest: dict[tuple[str, str], str] = {}
        version_earliest: dict[tuple[str, str, str], str] = {}
        # Positive local-capture filter: devices with real Slack profile kinds.
        # Negative peer filters miss peers that never got kind='peer'.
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
        )
        for r in rows:
            iso = _hlc_wall_to_iso(str(r["hlc"] or ""))
            if iso is None:
                continue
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
            msg_key = (channel_id, ts)
            prev = earliest.get(msg_key)
            if prev is None or iso < prev:
                earliest[msg_key] = iso
            if sha:
                vkey = (channel_id, ts, sha)
                vprev = version_earliest.get(vkey)
                if vprev is None or iso < vprev:
                    version_earliest[vkey] = iso
        for (channel_id, ts), iso in earliest.items():
            cur = self._conn.execute(
                """
                UPDATE messages SET ingested_at=?
                WHERE channel_id=? AND ts=?
                  AND (ingested_at='' OR ingested_at IS NULL OR ingested_at > ?)
                """,
                (iso, channel_id, ts, iso),
            )
            updated += int(cur.rowcount or 0)
        for (channel_id, ts, sha), iso in version_earliest.items():
            self._conn.execute(
                """
                UPDATE message_versions SET ingested_at=?
                WHERE channel_id=? AND ts=? AND content_sha256=?
                  AND (ingested_at='' OR ingested_at IS NULL OR ingested_at > ?)
                """,
                (iso, channel_id, ts, sha, iso),
            )
        return updated

    def _mark_edit_artifact(self, channel_id: str, ts: str) -> None:
        """Sticky soft-exclude: mark message + all versions as edit artifacts."""
        self._conn.execute(
            "UPDATE messages SET is_edit_artifact=1 WHERE channel_id=? AND ts=?",
            (channel_id, ts),
        )
        self._conn.execute(
            """
            UPDATE message_versions SET is_edit_artifact=1
            WHERE channel_id=? AND ts=?
            """,
            (channel_id, ts),
        )
        self._purge_search_docs_after_edit_artifact(channel_id, ts)

    def _purge_search_docs_after_edit_artifact(self, channel_id: str, ts: str) -> None:
        """Drop retrieval docs that could still surface a newly marked phantom.

        Narrow scope: message doc for this ts, thread doc anchored at this ts
        *or* the message's parent ``thread_ts``, and window docs whose
        [start_ts, end_ts] span this ts. Unrelated thread/window docs in the
        channel are left intact; windows are marked dirty so the daemon
        rebuilds them without the artifact.
        """
        row = self._conn.execute(
            "SELECT rowid, thread_ts FROM messages WHERE channel_id=? AND ts=?",
            (channel_id, ts),
        ).fetchone()
        message_rowid = int(row["rowid"]) if row else None
        thread_ts = str(row["thread_ts"]) if row and row["thread_ts"] else None
        # Parent thread anchor (reply phantoms) OR the artifact ts itself.
        thread_anchors = [ts]
        if thread_ts and thread_ts != ts:
            thread_anchors.append(thread_ts)
        thread_placeholders = ",".join("?" for _ in thread_anchors)
        if message_rowid is not None:
            docs = self._conn.execute(
                f"""
                SELECT doc_id FROM search_docs
                WHERE channel_id=? AND (
                  (kind='message' AND (anchor_ts=? OR message_rowid=?))
                  OR (kind='thread' AND anchor_ts IN ({thread_placeholders}))
                  OR (
                    kind='window'
                    AND start_ts IS NOT NULL AND end_ts IS NOT NULL
                    AND CAST(start_ts AS REAL) <= CAST(? AS REAL)
                    AND CAST(end_ts AS REAL) >= CAST(? AS REAL)
                  )
                )
                """,
                (channel_id, ts, message_rowid, *thread_anchors, ts, ts),
            ).fetchall()
        else:
            docs = self._conn.execute(
                f"""
                SELECT doc_id FROM search_docs
                WHERE channel_id=? AND (
                  (kind='message' AND anchor_ts=?)
                  OR (kind='thread' AND anchor_ts IN ({thread_placeholders}))
                  OR (
                    kind='window'
                    AND start_ts IS NOT NULL AND end_ts IS NOT NULL
                    AND CAST(start_ts AS REAL) <= CAST(? AS REAL)
                    AND CAST(end_ts AS REAL) >= CAST(? AS REAL)
                  )
                )
                """,
                (channel_id, ts, *thread_anchors, ts, ts),
            ).fetchall()
        self._delete_search_doc_ids([int(d["doc_id"]) for d in docs])
        # Rebuild legitimate parent thread docs (daemon only drains windows).
        for anchor in thread_anchors:
            if anchor == ts and thread_ts and thread_ts != ts:
                # Skip rebuilding a thread doc anchored on the phantom itself.
                continue
            self._rebuild_thread_search_doc(channel_id, anchor)
        with contextlib.suppress(Exception):
            self.mark_windows_dirty(channel_id)

    def _purge_already_marked_edit_artifact_search_docs(self) -> None:
        """One-shot: purge message/thread/window docs for already-marked artifacts.

        v8: after dropping phantom message docs and parent thread docs, rebuild
        each legitimate parent thread doc (daemon only drains dirty windows, not
        deleted thread docs). Windows stay dirty for daemon rebuild.
        """
        if self.get_meta("edit_artifact_search_docs_purged_v8") == "1":
            return
        # Table may be absent on very old schemas mid-migrate.
        has_docs = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='search_docs'"
        ).fetchone()
        if has_docs:
            rows = self._conn.execute(
                """
                SELECT channel_id, ts, thread_ts, rowid AS m_rowid
                FROM messages
                WHERE COALESCE(is_edit_artifact, 0)=1
                """
            ).fetchall()
            dirty_channels: set[str] = set()
            rebuild_threads: set[tuple[str, str]] = set()
            for row in rows:
                channel_id = str(row["channel_id"])
                ts = str(row["ts"])
                m_rowid = int(row["m_rowid"])
                # Parent thread anchor: COALESCE(thread_ts, ts).
                thread_anchor = str(row["thread_ts"]) if row["thread_ts"] else ts
                thread_anchors = [ts] if thread_anchor == ts else [ts, thread_anchor]
                thread_ph = ",".join("?" for _ in thread_anchors)
                docs = self._conn.execute(
                    f"""
                    SELECT doc_id FROM search_docs
                    WHERE channel_id=? AND (
                      (kind='message' AND (anchor_ts=? OR message_rowid=?))
                      OR (kind='thread' AND anchor_ts IN ({thread_ph}))
                      OR (
                        kind='window'
                        AND start_ts IS NOT NULL AND end_ts IS NOT NULL
                        AND CAST(start_ts AS REAL) <= CAST(? AS REAL)
                        AND CAST(end_ts AS REAL) >= CAST(? AS REAL)
                      )
                    )
                    """,
                    (channel_id, ts, m_rowid, *thread_anchors, ts, ts),
                ).fetchall()
                self._delete_search_doc_ids([int(d["doc_id"]) for d in docs])
                dirty_channels.add(channel_id)
                # Queue parent thread rebuild (not the phantom ts itself).
                if thread_anchor != ts:
                    rebuild_threads.add((channel_id, thread_anchor))
                elif thread_anchor == ts:
                    # Top-level phantom: only rebuild if a real root still exists.
                    real = self._conn.execute(
                        """
                        SELECT 1 FROM messages
                        WHERE channel_id=? AND ts=? AND COALESCE(is_edit_artifact,0)=0
                        """,
                        (channel_id, ts),
                    ).fetchone()
                    if real:
                        rebuild_threads.add((channel_id, ts))
            for channel_id, anchor in sorted(rebuild_threads):
                self._rebuild_thread_search_doc(channel_id, anchor)
            for channel_id in sorted(dirty_channels):
                with contextlib.suppress(Exception):
                    self.mark_windows_dirty(channel_id)
        self._conn.execute(
            """
            INSERT INTO meta(key, value)
            VALUES ('edit_artifact_search_docs_purged_v8', '1')
            ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """
        )

    def _coalesce_or_insert_thread_observation(
        self,
        *,
        channel_id: str,
        thread_ts: str,
        reply_count: int | None,
        latest_reply: str | None,
        reply_users_json: str | None,
        observed_at: str,
        source: str,
        max_merge_on_conflict: bool = False,
        generation_id: str | None = None,
    ) -> str:
        """Coalesce adjacent identical observations in O(1) or split runs losslessly.

        ``generation_id`` (issue #29) is a stable IDB record/generation fingerprint.
        Re-harvests of the same generation merge into the existing run without
        inventing new µs watermarks; distinct generations stay distinct even for
        A→B→A signature returns.
        """
        observed_at = _pad_bare_iso_z(observed_at)
        generation_id = (generation_id or "").strip() or None

        def _norm_sig(
            rc: int | None, lr: str | None, ru: str | None
        ) -> tuple[int | None, str | None, str | None]:
            nlr = lr if lr else None
            nru = None if ru in (None, "", "[]") else ru
            nrc = (
                None
                if rc == 0
                and _reply_count_is_unknown(
                    0,
                    thread_ts=thread_ts,
                    latest_reply=nlr,
                    reply_users_json=nru,
                )
                else rc
            )
            return (nrc, nlr, nru)

        def _row_sig(r: sqlite3.Row) -> tuple[int | None, str | None, str | None]:
            return _norm_sig(r["reply_count"], r["latest_reply"], r["reply_users_json"])

        def _record_sighting(run_oa: str, sighting_at: str, count: int = 1) -> None:
            self._conn.execute(
                """
                INSERT INTO thread_observation_sightings(
                  channel_id, thread_ts, source, run_observed_at, sighting_at, sighting_count
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(channel_id, thread_ts, source, run_observed_at, sighting_at)
                DO UPDATE SET sighting_count = sighting_count + excluded.sighting_count
                """,
                (channel_id, thread_ts, source, run_oa, sighting_at, count),
            )

        def _ensure_run_seeded(r: sqlite3.Row) -> None:
            run_oa = str(r["observed_at"])
            has_child = self._conn.execute(
                """
                SELECT 1 FROM thread_observation_sightings
                WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                LIMIT 1
                """,
                (channel_id, thread_ts, source, run_oa),
            ).fetchone()
            if has_child is not None:
                return
            fs = str(r["first_seen"] or run_oa)
            ls = str(r["last_seen"] or run_oa)
            sg = max(1, int(r["sightings"] or 1))
            if ls > fs and sg >= 2:
                _record_sighting(run_oa, fs, sg - 1)
                _record_sighting(run_oa, ls, 1)
            else:
                _record_sighting(run_oa, run_oa, sg)

        def _load_sightings(r: sqlite3.Row) -> list[tuple[str, int]]:
            run_oa = str(r["observed_at"])
            rows = self._conn.execute(
                """
                SELECT sighting_at, sighting_count
                FROM thread_observation_sightings
                WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                ORDER BY sighting_at ASC
                """,
                (channel_id, thread_ts, source, run_oa),
            ).fetchall()
            if rows:
                return [(str(s["sighting_at"]), max(1, int(s["sighting_count"] or 1))) for s in rows]
            fs = str(r["first_seen"] or run_oa)
            ls = str(r["last_seen"] or run_oa)
            sg = max(1, int(r["sightings"] or 1))
            if ls > fs and sg >= 2:
                return [(fs, sg - 1), (ls, 1)]
            return [(run_oa, sg)]

        def _merge_sigs(
            old_sig: tuple[int | None, str | None, str | None],
            new_sig: tuple[int | None, str | None, str | None],
        ) -> tuple[int | None, str | None, str | None]:
            o_rc, o_lr, o_ru = old_sig
            n_rc, n_lr, n_ru = new_sig
            if max_merge_on_conflict:
                if o_rc is None:
                    m_rc = n_rc
                elif n_rc is None:
                    m_rc = o_rc
                else:
                    m_rc = max(o_rc, n_rc)
                if not o_lr:
                    m_lr = n_lr
                elif not n_lr:
                    m_lr = o_lr
                else:
                    m_lr = n_lr if _ts_num(n_lr) > _ts_num(o_lr) else o_lr
                m_ru = n_ru or o_ru
                return _norm_sig(m_rc, m_lr, m_ru)
            # Non-max: prefer new concrete fields, but never invent a chimera
            # (rc, lr) pair by filling rc from one signature and lr from another
            # — including when one side omits lr entirely (None).
            m_rc = n_rc if n_rc is not None else o_rc
            m_lr = n_lr if n_lr is not None else o_lr
            m_ru = n_ru if n_ru is not None else o_ru
            cross_rc = (o_rc is not None and n_rc is None) or (n_rc is not None and o_rc is None)
            cross_lr = (o_lr is not None and n_lr is None) or (n_lr is not None and o_lr is None)
            conflicting_lr = (
                o_lr is not None and n_lr is not None and o_lr != n_lr
            )
            if cross_rc and (cross_lr or conflicting_lr):
                # Keep the side that carries reply_count; do not adopt the other lr.
                if o_rc is not None and n_rc is None:
                    return _norm_sig(o_rc, o_lr, n_ru if n_ru is not None else o_ru)
                return _norm_sig(n_rc, n_lr, n_ru if n_ru is not None else o_ru)
            return _norm_sig(m_rc, m_lr, m_ru)

        def _bump_obs_at(stamp: str, micros: int = 1) -> str:
            """Advance a padded ISO stamp by ``micros`` microseconds."""
            from datetime import datetime, timedelta

            try:
                dt = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
            except ValueError:
                return stamp
            bumped = dt + timedelta(microseconds=max(1, int(micros)))
            return _pad_bare_iso_z(bumped.strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z")

        def _insert_run(
            run_sig: tuple[int | None, str | None, str | None],
            pairs: list[tuple[str, int]],
            *,
            gen_id: str | None = None,
        ) -> str:
            ordered = sorted(pairs, key=lambda p: p[0])
            oa = ordered[0][0]
            last = ordered[-1][0]
            total_sg = sum(c for _, c in ordered)
            # PK is (channel, thread, observed_at, source). Distinct profile-scoped
            # generation ids can share a dense-rank wall-clock stamp in one cycle
            # (issue #29 Copilot R2 #1) — bump until the PK is free or the
            # colliding row is the same generation (then treat as merge).
            if gen_id:
                for _ in range(10_000):
                    hit = self._conn.execute(
                        """
                        SELECT generation_id FROM thread_observations
                        WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                        """,
                        (channel_id, thread_ts, oa, source),
                    ).fetchone()
                    if hit is None:
                        break
                    if str(hit["generation_id"] or "") == gen_id:
                        # Same generation already owns this stamp — merge.
                        _record_sighting(oa, oa, total_sg)
                        self._conn.execute(
                            """
                            UPDATE thread_observations
                            SET sightings=COALESCE(sightings, 1) + ?,
                                last_seen=MAX(COALESCE(NULLIF(last_seen, ''), observed_at), ?)
                            WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                            """,
                            (total_sg, last, channel_id, thread_ts, oa, source),
                        )
                        return oa
                    oa = _bump_obs_at(oa, 1)
                    if last < oa:
                        last = oa
                else:
                    raise RuntimeError(
                        "thread_observations PK exhausted while uniquifying "
                        f"generation_id={gen_id}"
                    )
            self._conn.execute(
                """
                INSERT INTO thread_observations(
                  channel_id, thread_ts, reply_count, latest_reply,
                  reply_users_json, observed_at, source,
                  first_seen, last_seen, sightings, generation_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    channel_id,
                    thread_ts,
                    run_sig[0],
                    run_sig[1],
                    run_sig[2],
                    oa,
                    source,
                    oa,
                    last,
                    total_sg,
                    gen_id,
                ),
            )
            for sa, cnt in ordered:
                seed = sa if sa >= oa else oa
                _record_sighting(oa, seed, cnt)
            return oa

        def _stamp_generation(run_oa: str) -> None:
            """Attach generation_id to a keeper run when still unset."""
            if not generation_id:
                return
            self._conn.execute(
                """
                UPDATE thread_observations
                SET generation_id=?
                WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                  AND (generation_id IS NULL OR generation_id='')
                """,
                (generation_id, channel_id, thread_ts, run_oa, source),
            )

        def _merge_adjacent_runs() -> dict[str, str]:
            runs = self._conn.execute(
                """
                SELECT reply_count, latest_reply, reply_users_json, observed_at,
                       COALESCE(NULLIF(first_seen, ''), observed_at) AS first_seen,
                       COALESCE(NULLIF(last_seen, ''), observed_at) AS last_seen,
                       COALESCE(sightings, 1) AS sightings,
                       generation_id
                FROM thread_observations
                WHERE channel_id=? AND thread_ts=? AND source=?
                ORDER BY COALESCE(NULLIF(first_seen, ''), observed_at) ASC, observed_at ASC
                """,
                (channel_id, thread_ts, source),
            ).fetchall()
            remap: dict[str, str] = {}
            keeper: dict[str, Any] | None = None

            def _flush(k: dict[str, Any] | None) -> None:
                if k is not None and k["dirty"]:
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
                            channel_id,
                            thread_ts,
                            k["observed_at"],
                            source,
                        ),
                    )

            def _gen_key(r: sqlite3.Row) -> str | None:
                g = str(r["generation_id"] or "") or None
                return g

            for r in runs:
                r_sig = _row_sig(r)
                r_oa = str(r["observed_at"])
                r_fs = str(r["first_seen"] or r_oa)
                r_ls = str(r["last_seen"] or r_oa)
                r_sg = max(1, int(r["sightings"] or 1))
                r_gen = _gen_key(r)
                # Distinct generation identities must never collapse — including
                # generated vs NULL-legacy neighbours (issue #29 Copilot R3 #3).
                incompatible_gen = keeper is not None and (
                    (keeper["gen"] is not None and r_gen is not None and keeper["gen"] != r_gen)
                    or ((keeper["gen"] is None) != (r_gen is None))
                )
                if keeper is None or r_sig != keeper["sig"] or incompatible_gen:
                    _flush(keeper)
                    keeper = {
                        "observed_at": r_oa,
                        "first_seen": r_fs,
                        "last_seen": r_ls,
                        "sightings": r_sg,
                        "sig": r_sig,
                        "gen": r_gen,
                        "dirty": False,
                    }
                    continue
                for sa, cnt in _load_sightings(r):
                    _record_sighting(keeper["observed_at"], sa, cnt)
                self._conn.execute(
                    """
                    DELETE FROM thread_observation_sightings
                    WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                    """,
                    (channel_id, thread_ts, source, r_oa),
                )
                self._conn.execute(
                    """
                    DELETE FROM thread_observations
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (channel_id, thread_ts, r_oa, source),
                )
                if r_fs < keeper["first_seen"]:
                    keeper["first_seen"] = r_fs
                if r_ls > keeper["last_seen"]:
                    keeper["last_seen"] = r_ls
                keeper["sightings"] += r_sg
                if keeper["gen"] is None and r_gen is not None:
                    keeper["gen"] = r_gen
                    self._conn.execute(
                        """
                        UPDATE thread_observations SET generation_id=?
                        WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                          AND (generation_id IS NULL OR generation_id='')
                        """,
                        (r_gen, channel_id, thread_ts, keeper["observed_at"], source),
                    )
                keeper["dirty"] = True
                remap[r_oa] = keeper["observed_at"]
            _flush(keeper)
            return remap

        def _remap_thread_provenance(remap: dict[str, str]) -> None:
            if not remap:
                return
            tr = self._conn.execute(
                """
                SELECT reply_count_reported_source FROM threads
                WHERE channel_id=? AND thread_ts=?
                """,
                (channel_id, thread_ts),
            ).fetchone()
            if not tr or not tr["reply_count_reported_source"]:
                return
            with contextlib.suppress(TypeError, json.JSONDecodeError):
                parsed = json.loads(str(tr["reply_count_reported_source"]))
                if isinstance(parsed, dict) and str(parsed.get("source") or "") == source:
                    old_oa = str(parsed.get("observed_at") or "")
                    if old_oa in remap:
                        new_src = json.dumps(
                            {"source": source, "observed_at": remap[old_oa]},
                            separators=(",", ":"),
                        )
                        self._conn.execute(
                            """
                            UPDATE threads SET reply_count_reported_source=?
                            WHERE channel_id=? AND thread_ts=?
                            """,
                            (new_src, channel_id, thread_ts),
                        )

        sig = _norm_sig(reply_count, latest_reply, reply_users_json)
        existing = self._conn.execute(
            """
            SELECT reply_count, latest_reply, reply_users_json, observed_at,
                   COALESCE(NULLIF(first_seen, ''), observed_at) AS first_seen,
                   COALESCE(NULLIF(last_seen, ''), observed_at) AS last_seen,
                   COALESCE(sightings, 1) AS sightings,
                   generation_id
            FROM thread_observations
            WHERE channel_id=? AND thread_ts=? AND source=?
            ORDER BY COALESCE(NULLIF(first_seen, ''), observed_at) ASC, observed_at ASC
            """,
            (channel_id, thread_ts, source),
        ).fetchall()

        def _is_edge_or_historical(src: str) -> bool:
            s = str(src or "")
            return s.startswith("edge.") or "historical" in s

        def _is_historical_replay(src: str) -> bool:
            # Live edge.redux captures may advance last_seen; only historical
            # replays clamp to the producing generation (issue #25 Copilot R3).
            return "historical" in str(src or "")

        def _merge_into_existing_run(r: sqlite3.Row, *, extend_last: bool) -> str:
            """Merge a re-sight into an existing same-signature run (issue #25 P1-3)."""
            _ensure_run_seeded(r)
            keeper_oa = str(r["observed_at"])
            if extend_last and not _is_historical_replay(source):
                self._conn.execute(
                    """
                    UPDATE thread_observations
                    SET first_seen=MIN(COALESCE(NULLIF(first_seen, ''), observed_at), ?),
                        last_seen=MAX(COALESCE(NULLIF(last_seen, ''), observed_at), ?),
                        sightings=COALESCE(sightings, 1) + 1
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (observed_at, observed_at, channel_id, thread_ts, keeper_oa, source),
                )
                _record_sighting(keeper_oa, observed_at, 1)
            elif _is_historical_replay(source):
                # Historical: never move last_seen past the producing generation.
                self._conn.execute(
                    """
                    UPDATE thread_observations
                    SET first_seen=MIN(COALESCE(NULLIF(first_seen, ''), observed_at), ?),
                        sightings=COALESCE(sightings, 1) + 1
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (observed_at, channel_id, thread_ts, keeper_oa, source),
                )
                keeper_last = str(r["last_seen"] or keeper_oa)
                seed_at = observed_at if observed_at <= keeper_last else keeper_last
                _record_sighting(keeper_oa, seed_at, 1)
            else:
                # Live edge / ordinary succ merge: preserve earlier observed_at;
                # allow last_seen to advance on real later captures.
                self._conn.execute(
                    """
                    UPDATE thread_observations
                    SET first_seen=MIN(COALESCE(NULLIF(first_seen, ''), observed_at), ?),
                        last_seen=MAX(COALESCE(NULLIF(last_seen, ''), observed_at), ?),
                        sightings=COALESCE(sightings, 1) + 1
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (observed_at, observed_at, channel_id, thread_ts, keeper_oa, source),
                )
                _record_sighting(keeper_oa, observed_at, 1)
            _stamp_generation(keeper_oa)
            return keeper_oa

        # Issue #29: stable IDB generation identity merges re-harvests before
        # time-window coalesce, so fresh wall-clock µs cannot grow A→B→A into
        # A→B→A→B→A. Do NOT claim NULL-generation same-sig legacy runs — that
        # can erase a genuine new A after compacted A→B history (Copilot R1 #3).
        if generation_id:
            gen_hit = next(
                (
                    r
                    for r in existing
                    if str(r["generation_id"] or "") == generation_id
                ),
                None,
            )
            if gen_hit is not None:
                # Same generation always absorbs, even if extracted sig drifted —
                # never mint a parallel run that shares generation_id (issue #29).
                return _merge_into_existing_run(gen_hit, extend_last=True)

        covering = next(
            (
                r
                for r in existing
                if str(r["observed_at"]) == observed_at
                or str(r["first_seen"]) <= observed_at <= str(r["last_seen"])
            ),
            None,
        )
        if covering is not None:
            cov_sig = _row_sig(covering)
            cov_oa = str(covering["observed_at"])
            cov_gen = str(covering["generation_id"] or "") or None
            # Distinct generation identities must not absorb or split each
            # other's time window — including when the covering row is a
            # NULL-generation legacy run (issue #29 R2 #1 / R3 #2).
            distinct_gen_cover = bool(
                generation_id
                and (cov_gen is None or cov_gen != generation_id)
            )
            if not distinct_gen_cover and cov_sig == sig:
                _ensure_run_seeded(covering)
                if _is_historical_replay(source):
                    # Historical re-sight: bump count only; clamp later µs replays.
                    self._conn.execute(
                        """
                        UPDATE thread_observations
                        SET first_seen=MIN(COALESCE(NULLIF(first_seen, ''), observed_at), ?),
                            sightings=COALESCE(sightings, 1) + 1
                        WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                        """,
                        (observed_at, channel_id, thread_ts, cov_oa, source),
                    )
                    cov_last = str(covering["last_seen"] or cov_oa)
                    seed_at = observed_at if observed_at <= cov_last else cov_last
                    _record_sighting(cov_oa, seed_at, 1)
                else:
                    self._conn.execute(
                        """
                        UPDATE thread_observations
                        SET first_seen=MIN(COALESCE(NULLIF(first_seen, ''), observed_at), ?),
                            last_seen=MAX(COALESCE(NULLIF(last_seen, ''), observed_at), ?),
                            sightings=COALESCE(sightings, 1) + 1
                        WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                        """,
                        (
                            observed_at,
                            observed_at,
                            channel_id,
                            thread_ts,
                            cov_oa,
                            source,
                        ),
                    )
                    _record_sighting(cov_oa, observed_at, 1)
                _stamp_generation(cov_oa)
                return cov_oa

            if not distinct_gen_cover:
                # Rare delayed change inside/at covering run: split using child
                # sighting table. Preserve covering generation on left/right
                # fragments (issue #29 Copilot R1 #4); mid takes incoming id.
                pairs = _load_sightings(covering)
                left_pairs = [(sa, cnt) for sa, cnt in pairs if sa < observed_at]
                same_count = sum(cnt for sa, cnt in pairs if sa == observed_at)
                right_pairs = [(sa, cnt) for sa, cnt in pairs if sa > observed_at]
                self._conn.execute(
                    """
                    DELETE FROM thread_observation_sightings
                    WHERE channel_id=? AND thread_ts=? AND source=? AND run_observed_at=?
                    """,
                    (channel_id, thread_ts, source, cov_oa),
                )
                self._conn.execute(
                    """
                    DELETE FROM thread_observations
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (channel_id, thread_ts, cov_oa, source),
                )
                if left_pairs:
                    _insert_run(cov_sig, left_pairs, gen_id=cov_gen)
                mid_sig = _merge_sigs(cov_sig, sig) if same_count > 0 else sig
                mid_oa = _insert_run(
                    mid_sig, [(observed_at, same_count + 1)], gen_id=generation_id
                )
                if right_pairs:
                    _insert_run(cov_sig, right_pairs, gen_id=cov_gen)
                remap = _merge_adjacent_runs()
                surviving_cov = self._conn.execute(
                    """
                    SELECT 1 FROM thread_observations
                    WHERE channel_id=? AND thread_ts=? AND observed_at=? AND source=?
                    """,
                    (channel_id, thread_ts, cov_oa, source),
                ).fetchone()
                final_mid = remap.get(mid_oa, mid_oa)
                if surviving_cov is None and cov_oa not in remap:
                    remap[cov_oa] = final_mid
                _remap_thread_provenance(remap)
                _stamp_generation(final_mid)
                return final_mid

        # Strictly between existing runs: coalesce only with an adjacent identical run in O(1).
        pred: sqlite3.Row | None = None
        succ: sqlite3.Row | None = None
        for r in existing:
            if str(r["last_seen"]) < observed_at:
                pred = r
            elif succ is None and str(r["first_seen"]) > observed_at:
                succ = r

        def _same_generation(r: sqlite3.Row) -> bool:
            """Adjacent merge is safe only when generation identity agrees.

            Distinct IDB generations that share a reply signature (genuine
            cross-generation A after A→B→A) must insert, not fold into the tip.
            When an incoming generation_id is present, NULL legacy rows are
            *not* compatible — claiming them via adjacent merge would erase a
            genuine transition (issue #29 Copilot R2 #2).
            """
            if not generation_id:
                return True
            other = str(r["generation_id"] or "") or None
            return other == generation_id

        if pred is not None and _row_sig(pred) == sig and _same_generation(pred):
            return _merge_into_existing_run(pred, extend_last=True)
        if succ is not None and _row_sig(succ) == sig and _same_generation(succ):
            return _merge_into_existing_run(succ, extend_last=False)

        # Non-adjacent same-signature runs stay distinct: a later return to an
        # earlier (rc, lr) is a real transition (issue #19 P3-2 / #25 R6),
        # including within one historical harvest (A→B→A). Covering + adjacent
        # merge above already absorb true re-sights / tip-aligned re-harvests
        # without fabricating µs timestamps (issue #25 P1-3). Distinct IDB
        # generations (issue #29) still insert even when signatures match.
        return _insert_run(sig, [(observed_at, 1)], gen_id=generation_id)

    def _upsert_synthetic_thread_observation(
        self,
        channel_id: str,
        thread_ts: str,
        *,
        reply_count: int | None,
        latest_reply: str | None,
        reply_users_json: str | None,
        observed_at: str,
        source: str,
    ) -> str:
        """Upsert a provenance-backed thread_observations row and return JSON ref."""
        keeper_oa = self._coalesce_or_insert_thread_observation(
            channel_id=channel_id,
            thread_ts=thread_ts,
            reply_count=reply_count,
            latest_reply=latest_reply,
            reply_users_json=reply_users_json,
            observed_at=observed_at,
            source=source,
            max_merge_on_conflict=True,
        )
        return json.dumps(
            {"source": source, "observed_at": keeper_oa},
            separators=(",", ":"),
        )

    def _retarget_message_sightings(
        self, channel_id: str, ts: str, *, old_sha: str, new_sha: str
    ) -> None:
        """Move sightings from old_sha → new_sha, merging UNIQUE conflicts."""
        if old_sha == new_sha:
            return
        sights = self._conn.execute(
            """
            SELECT device_id, source, first_seen, last_seen, sightings,
                   first_snapshot_id, last_snapshot_id, last_state_sha256
            FROM message_sightings
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (channel_id, ts, old_sha),
        ).fetchall()
        for s in sights:
            existing = self._conn.execute(
                """
                SELECT first_seen, last_seen, sightings, first_snapshot_id,
                       last_snapshot_id, last_state_sha256
                FROM message_sightings
                WHERE channel_id=? AND ts=? AND content_sha256=? AND device_id=? AND source=?
                """,
                (channel_id, ts, new_sha, s["device_id"], s["source"]),
            ).fetchone()
            if existing:
                first_seen = min(str(existing["first_seen"]), str(s["first_seen"]))
                last_seen = max(str(existing["last_seen"]), str(s["last_seen"]))
                count = int(existing["sightings"] or 0) + int(s["sightings"] or 0)
                first_snap = existing["first_snapshot_id"] or s["first_snapshot_id"]
                last_snap = s["last_snapshot_id"] or existing["last_snapshot_id"]
                last_state = s["last_state_sha256"] or existing["last_state_sha256"]
                self._conn.execute(
                    """
                    UPDATE message_sightings SET
                      first_seen=?, last_seen=?, sightings=?,
                      first_snapshot_id=?, last_snapshot_id=?, last_state_sha256=?
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                      AND device_id=? AND source=?
                    """,
                    (
                        first_seen,
                        last_seen,
                        count,
                        first_snap,
                        last_snap,
                        last_state,
                        channel_id,
                        ts,
                        new_sha,
                        s["device_id"],
                        s["source"],
                    ),
                )
                self._conn.execute(
                    """
                    DELETE FROM message_sightings
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                      AND device_id=? AND source=?
                    """,
                    (channel_id, ts, old_sha, s["device_id"], s["source"]),
                )
            else:
                self._conn.execute(
                    """
                    UPDATE message_sightings SET content_sha256=?
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                      AND device_id=? AND source=?
                    """,
                    (new_sha, channel_id, ts, old_sha, s["device_id"], s["source"]),
                )

    def resolve_content_sha256(
        self,
        channel_id: str,
        ts: str,
        incoming_sha: str,
        *,
        remap: dict[tuple[str, str, str], str] | None = None,
    ) -> str:
        """Map a possibly-legacy content hash onto the canonical local version.

        Used by sync import/export so pre-v7 hashes converge with the v7
        content_sha256 algorithm instead of recreating duplicate versions.
        """
        cur = incoming_sha
        if remap:
            mapped = remap.get((channel_id, ts, cur))
            if mapped:
                cur = mapped
        # Durable old→canonical map (survives across incremental sighting-only bundles).
        # Lookup-only: never write here (callers may be mid-transaction / pre-BEGIN).
        self._ensure_content_sha_aliases_table()
        seen: set[str] = {cur}
        for _ in range(16):
            alias = self._conn.execute(
                """
                SELECT new_sha FROM content_sha_aliases
                WHERE channel_id=? AND ts=? AND old_sha=?
                """,
                (channel_id, ts, cur),
            ).fetchone()
            if not alias or not alias["new_sha"]:
                break
            nxt = str(alias["new_sha"])
            if nxt in seen:
                break
            seen.add(nxt)
            cur = nxt
        exists = self._conn.execute(
            """
            SELECT 1 FROM message_versions
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (channel_id, ts, cur),
        ).fetchone()
        if exists or cur != incoming_sha:
            return cur
        rows = self._conn.execute(
            """
            SELECT content_sha256, raw_json FROM message_versions
            WHERE channel_id=? AND ts=?
            """,
            (channel_id, ts),
        ).fetchall()
        if not rows:
            return cur
        from slack_cache_mcp.ingest.hashing import content_sha256 as _content_sha256

        # Prefer a version whose raw already canonicalizes to cur
        # (incoming was computed with the new algorithm against matching raw).
        for r in rows:
            try:
                raw = json.loads(r["raw_json"] or "{}")
            except (TypeError, json.JSONDecodeError):
                raw = {}
            if isinstance(raw, dict) and _content_sha256(raw) == cur:
                return str(r["content_sha256"])
        if len(rows) == 1:
            return str(rows[0]["content_sha256"])
        return cur

    def _peer_edited_ts_matches(self, channel_id: str, ts: str, user_id: str | None) -> bool:
        """True when a peer message/version has this ``ts`` as (historical) edited_ts."""
        peer = self._conn.execute(
            """
            SELECT 1 FROM messages
            WHERE channel_id=? AND edited_ts=? AND ts!=?
              AND COALESCE(is_edit_artifact,0)=0
              AND ((user_id IS NULL AND ? IS NULL) OR user_id=?)
            LIMIT 1
            """,
            (channel_id, ts, ts, user_id, user_id),
        ).fetchone()
        if peer:
            return True
        peer_v = self._conn.execute(
            """
            SELECT 1 FROM message_versions
            WHERE channel_id=? AND edited_ts=? AND ts!=?
              AND COALESCE(is_edit_artifact,0)=0
              AND (
                (user_id IS NULL AND ? IS NULL) OR user_id=?
                OR (? IS NOT NULL AND json_extract(raw_json, '$.edited.user')=?)
              )
            LIMIT 1
            """,
            (channel_id, ts, ts, user_id, user_id, user_id, user_id),
        ).fetchone()
        return peer_v is not None

    def _ensure_snapshot_for_sighting(self, snapshot_id: str, device_id: str) -> None:
        """Insert a placeholder snapshot row if missing so sightings never dangle."""
        exists = self._conn.execute(
            "SELECT 1 FROM snapshots WHERE snapshot_id=?",
            (snapshot_id,),
        ).fetchone()
        if exists is not None:
            return
        src = self._conn.execute(
            """
            SELECT source_id FROM sources WHERE device_id=?
            ORDER BY first_seen ASC LIMIT 1
            """,
            (device_id,),
        ).fetchone()
        if src is None:
            src = self._conn.execute(
                "SELECT source_id FROM sources ORDER BY first_seen ASC LIMIT 1"
            ).fetchone()
        if src is None:
            # Last resort: create a synthetic source so the FK-ish reference holds.
            self._conn.execute(
                """
                INSERT OR IGNORE INTO devices(device_id, label, created_at)
                VALUES (?, 'auto', ?)
                """,
                (device_id, _utc_now()),
            )
            self._conn.execute(
                """
                INSERT OR IGNORE INTO sources(
                  source_id, device_id, kind, path_hint, slack_version, first_seen, last_seen
                ) VALUES (?, ?, 'auto', 'auto', NULL, ?, ?)
                """,
                (f"auto-{device_id}", device_id, _utc_now(), _utc_now()),
            )
            source_id = f"auto-{device_id}"
        else:
            source_id = str(src["source_id"])
        snap_cols = {
            row[1] for row in self._conn.execute("PRAGMA table_info(snapshots)").fetchall()
        }
        # Anchor placeholders in the past so they never become the "latest cycle"
        # for cache_status / source_yield reporting (issue #25 Copilot).
        placeholder_at = "1970-01-01T00:00:00.000000Z"
        stats = json.dumps(
            {"status": "ok", "auto_created_for_sighting": True},
            separators=(",", ":"),
        )
        if "status" in snap_cols:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO snapshots(
                  snapshot_id, source_id, started_at, finished_at, trigger, stats_json, status
                ) VALUES (?, ?, ?, ?, 'auto_sighting', ?, 'ok')
                """,
                (snapshot_id, source_id, placeholder_at, placeholder_at, stats),
            )
        else:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO snapshots(
                  snapshot_id, source_id, started_at, finished_at, trigger, stats_json
                ) VALUES (?, ?, ?, ?, 'auto_sighting', ?)
                """,
                (snapshot_id, source_id, placeholder_at, placeholder_at, stats),
            )

    def upsert_sighting_only(
        self,
        *,
        channel_id: str,
        ts: str,
        content_sha256: str,
        device_id: str,
        source: str,
        seen_at: str,
        snapshot_id: str,
        state_sha256: str,
        commit: bool = True,
        first_seen: str | None = None,
        bump_count: bool = True,
    ) -> None:
        first = first_seen or seen_at
        if snapshot_id:
            self._ensure_snapshot_for_sighting(snapshot_id, device_id)
        if bump_count:
            conflict_sql = """
              last_seen=MAX(message_sightings.last_seen, excluded.last_seen),
              first_seen=MIN(message_sightings.first_seen, excluded.first_seen),
              sightings=message_sightings.sightings + 1,
              last_snapshot_id=excluded.last_snapshot_id,
              last_state_sha256=excluded.last_state_sha256
            """
        else:
            conflict_sql = """
              last_seen=MAX(message_sightings.last_seen, excluded.last_seen),
              first_seen=MIN(message_sightings.first_seen, excluded.first_seen),
              last_snapshot_id=excluded.last_snapshot_id,
              last_state_sha256=excluded.last_state_sha256
            """
        self._conn.execute(
            f"""
            INSERT INTO message_sightings(
              channel_id, ts, content_sha256, device_id, source,
              first_seen, last_seen, sightings, first_snapshot_id, last_snapshot_id,
              last_state_sha256
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
            ON CONFLICT(channel_id, ts, content_sha256, device_id, source) DO UPDATE SET
              {conflict_sql}
            """,
            (
                channel_id,
                ts,
                content_sha256,
                device_id,
                source,
                first,
                seen_at,
                snapshot_id,
                snapshot_id,
                state_sha256,
            ),
        )
        if commit:
            self._conn.commit()

    def merge_version_sighting_times(
        self,
        *,
        channel_id: str,
        ts: str,
        content_sha256: str,
        first_seen: str,
        last_seen: str,
        commit: bool = True,
        historical: bool = False,
    ) -> None:
        first_seen = _pad_bare_iso_z(first_seen)
        last_seen = _pad_bare_iso_z(last_seen)
        unknown = {"", "1970-01-01T00:00:00Z", _EPOCH_SEEN_AT}
        # Ignore unknown incoming bounds; also treat stored epoch as unknown.
        use_first = first_seen not in unknown
        use_last = last_seen not in unknown
        if not use_first and not use_last:
            return
        if use_first:
            self._conn.execute(
                """
                UPDATE message_versions SET
                  first_seen=CASE
                    WHEN first_seen IS NULL OR first_seen=''
                      OR first_seen IN ('1970-01-01T00:00:00Z', '1970-01-01T00:00:00.000000Z')
                      OR first_seen > ?
                    THEN ? ELSE first_seen END
                WHERE channel_id=? AND ts=? AND content_sha256=?
                """,
                (first_seen, first_seen, channel_id, ts, content_sha256),
            )
        if use_last:
            if historical:
                # Historical harvest must not inflate selection last_seen over
                # a live correction (R18 #3). Only fill empty/epoch.
                self._conn.execute(
                    """
                    UPDATE message_versions SET
                      last_seen=CASE
                        WHEN last_seen IS NULL OR last_seen=''
                          OR last_seen IN (
                            '1970-01-01T00:00:00Z', '1970-01-01T00:00:00.000000Z'
                          )
                        THEN ? ELSE last_seen END
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (last_seen, channel_id, ts, content_sha256),
                )
            else:
                self._conn.execute(
                    """
                    UPDATE message_versions SET
                      last_seen=CASE
                        WHEN last_seen IS NULL OR last_seen=''
                          OR last_seen IN (
                            '1970-01-01T00:00:00Z', '1970-01-01T00:00:00.000000Z'
                          )
                          OR last_seen < ?
                        THEN ? ELSE last_seen END
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (last_seen, last_seen, channel_id, ts, content_sha256),
                )
        if commit:
            self._conn.commit()

    def live_selection_last_seen(
        self,
        channel_id: str,
        ts: str,
        content_sha256: str,
        *,
        mv_last_seen: str | None = None,
    ) -> str | None:
        """Trustworthy selection watermark for choose_current / corrective.

        Prefer non-historical sightings and the version row's last_seen (peer
        merges write MV without a sighting — R12 #7). Never let a refreshed
        historical harvest MAX dominate when a live/MV stamp exists (R11 #2);
        historical-only versions use the stable MV watermark (R12 #5).
        """
        return self._live_selection_last_seen_computed(
            channel_id,
            ts,
            content_sha256,
            mv_last_seen=mv_last_seen,
        )

    def live_selection_last_seen_many(
        self, channel_id: str, ts: str, content_shas: list[str]
    ) -> dict[str, str | None]:
        """Batch ``live_selection_last_seen`` for multi-version reproject."""
        if not content_shas:
            return {}
        # One sighting scan + one MV scan for all shas of this (channel, ts).
        sight_rows = self._conn.execute(
            """
            SELECT content_sha256, source, first_seen, last_seen
            FROM message_sightings
            WHERE channel_id=? AND ts=?
            """,
            (channel_id, ts),
        ).fetchall()
        by_sha: dict[str, list[sqlite3.Row]] = {sha: [] for sha in content_shas}
        for row in sight_rows:
            sha = str(row["content_sha256"])
            if sha in by_sha:
                by_sha[sha].append(row)
        mv_rows = self._conn.execute(
            """
            SELECT content_sha256, last_seen FROM message_versions
            WHERE channel_id=? AND ts=?
            """,
            (channel_id, ts),
        ).fetchall()
        mv_ls_by_sha = {
            str(r["content_sha256"]): str(r["last_seen"] or "") for r in mv_rows
        }
        out: dict[str, str | None] = {}
        for sha in content_shas:
            out[sha] = self._live_selection_from_sighting_rows(
                by_sha.get(sha, []),
                mv_ls=mv_ls_by_sha.get(sha, ""),
            )
        return out

    def _live_selection_last_seen_computed(
        self,
        channel_id: str,
        ts: str,
        content_sha256: str,
        *,
        mv_last_seen: str | None = None,
    ) -> str | None:
        sight_rows = self._conn.execute(
            """
            SELECT source, first_seen, last_seen FROM message_sightings
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (channel_id, ts, content_sha256),
        ).fetchall()
        if mv_last_seen is None:
            mv_row = self._conn.execute(
                """
                SELECT last_seen FROM message_versions
                WHERE channel_id=? AND ts=? AND content_sha256=?
                """,
                (channel_id, ts, content_sha256),
            ).fetchone()
            mv_ls = str(mv_row["last_seen"] or "") if mv_row is not None else ""
        else:
            mv_ls = str(mv_last_seen or "")
        return self._live_selection_from_sighting_rows(sight_rows, mv_ls=mv_ls)

    @staticmethod
    def _live_selection_from_sighting_rows(
        sight_rows: list[Any],
        *,
        mv_ls: str,
    ) -> str | None:
        live = ""
        hist_max = ""
        hist_first = ""
        live_hit = False
        for row in sight_rows:
            src = str(row["source"] or "")
            ls = str(row["last_seen"] or "")
            fs = str(row["first_seen"] or "")
            is_hist = "historical" in src
            if is_hist:
                if ls and (not hist_max or ls > hist_max):
                    hist_max = ls
                if fs and (not hist_first or fs < hist_first):
                    hist_first = fs
            else:
                if ls and (not live or ls > live):
                    live = ls
                if mv_ls and ls == mv_ls:
                    live_hit = True
        candidates: list[str] = []
        if live:
            candidates.append(live)
        if mv_ls:
            # Drop MV when it is not attested by a live sighting and sits above
            # the live watermark while historical sightings exist. Matching only
            # the current hist max fails after re-harvest overwrites that stamp
            # (R15 #2 / R20 #4).
            inflated = bool(
                hist_max and not live_hit and (not live or mv_ls > live)
            )
            if not inflated:
                candidates.append(mv_ls)
        if candidates:
            return max(candidates)
        if hist_first:
            return hist_first
        return None

    def reconcile_version_times_from_sightings(
        self,
        *,
        channel_id: str,
        ts: str,
        content_sha256: str,
        commit: bool = True,
    ) -> None:
        """After a version arrives, pull bounds from any earlier sighting rows."""
        first_row = self._conn.execute(
            """
            SELECT MIN(first_seen) AS first_seen
            FROM message_sightings
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (channel_id, ts, content_sha256),
        ).fetchone()
        # Prefer live last_seen so historical harvests cannot inflate selection.
        live_only = self._conn.execute(
            """
            SELECT MAX(last_seen) AS ls FROM message_sightings
            WHERE channel_id=? AND ts=? AND content_sha256=?
              AND source NOT LIKE '%historical%'
            """,
            (channel_id, ts, content_sha256),
        ).fetchone()
        live_ls = str(live_only["ls"]) if live_only is not None and live_only["ls"] else ""
        last_seen = live_ls or self.live_selection_last_seen(
            channel_id, ts, content_sha256
        )
        if not last_seen:
            return
        first_seen = str(
            (first_row["first_seen"] if first_row else None) or last_seen
        )
        self.merge_version_sighting_times(
            channel_id=channel_id,
            ts=ts,
            content_sha256=content_sha256,
            first_seen=first_seen,
            last_seen=last_seen,
            commit=False,
        )
        # Clamp only when MV.last_seen is exactly a historical harvest stamp
        # above the live watermark — never undo a live peer/payload advance
        # that has no matching historical sighting (R11 #2).
        if live_ls:
            hist_max_row = self._conn.execute(
                """
                SELECT MAX(last_seen) AS ls FROM message_sightings
                WHERE channel_id=? AND ts=? AND content_sha256=?
                  AND source LIKE '%historical%'
                """,
                (channel_id, ts, content_sha256),
            ).fetchone()
            hist_max = (
                str(hist_max_row["ls"])
                if hist_max_row is not None and hist_max_row["ls"]
                else ""
            )
            mv_row = self._conn.execute(
                """
                SELECT last_seen FROM message_versions
                WHERE channel_id=? AND ts=? AND content_sha256=?
                """,
                (channel_id, ts, content_sha256),
            ).fetchone()
            mv_ls = str(mv_row["last_seen"] or "") if mv_row is not None else ""
            if hist_max and mv_ls == hist_max and mv_ls > live_ls:
                self._conn.execute(
                    """
                    UPDATE message_versions SET last_seen=?
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (live_ls, channel_id, ts, content_sha256),
                )
        if commit:
            self._conn.commit()

    def max_sighting_last_seen(
        self, channel_id: str, ts: str, *, content_sha256: str | None = None
    ) -> str | None:
        """Latest non-epoch sighting ``last_seen`` for a message identity."""
        if content_sha256:
            row = self._conn.execute(
                """
                SELECT MAX(last_seen) AS last_seen FROM message_sightings
                WHERE channel_id=? AND ts=? AND content_sha256=?
                  AND last_seen IS NOT NULL AND last_seen!=''
                  AND last_seen!=?
                """,
                (channel_id, ts, content_sha256, _EPOCH_SEEN_AT),
            ).fetchone()
        else:
            row = self._conn.execute(
                """
                SELECT MAX(last_seen) AS last_seen FROM message_sightings
                WHERE channel_id=? AND ts=?
                  AND last_seen IS NOT NULL AND last_seen!=''
                  AND last_seen!=?
                """,
                (channel_id, ts, _EPOCH_SEEN_AT),
            ).fetchone()
        if row is None or not row["last_seen"]:
            return None
        return str(row["last_seen"])

    def _should_skip_raw_reply_observation(
        self,
        *,
        channel_id: str,
        thread_ts: str,
        reply_count: int | None,
        latest_reply: str | None,
        source: str,
    ) -> bool:
        """Return True when a raw (rc, tip) must not be stored or exported."""
        if reply_count is None:
            return False
        if source in _EXPLICIT_COUNT_SOURCES or str(source).startswith("derived."):
            return False
        thr = self._conn.execute(
            """
            SELECT replies_captured, coverage_state FROM threads
            WHERE channel_id=? AND thread_ts=?
            """,
            (channel_id, thread_ts),
        ).fetchone()
        coverage_state = str(thr["coverage_state"] or "") if thr else ""
        # Do not treat "higher count with newer tip" or "rc==captured" as
        # captured-floor leakage: genuine historical pairs such as (2,100)
        # after a later (3,200) must be kept. Floor / derived sources already
        # bypass this helper via the early return above (R6/R7).
        if not latest_reply:
            return False
        # Lag uses live (non-deleted) replies only.
        le_lr = self._conn.execute(
            """
            SELECT COUNT(*) AS c FROM messages
            WHERE channel_id=? AND thread_ts=?
              AND is_reply=1 AND COALESCE(is_edit_artifact,0)=0
              AND deleted_state='none'
              AND ts_num <= CAST(? AS REAL)
            """,
            (channel_id, thread_ts, latest_reply),
        ).fetchone()
        captured_le_lr = int(le_lr["c"] or 0) if le_lr else 0
        active_row = self._conn.execute(
            """
            SELECT COUNT(*) AS c FROM messages
            WHERE channel_id=? AND thread_ts=?
              AND is_reply=1 AND COALESCE(is_edit_artifact,0)=0
              AND deleted_state='none'
            """,
            (channel_id, thread_ts),
        ).fetchone()
        active_captured = int(active_row["c"] or 0) if active_row else 0
        # Under-coverage includes deleted archived replies so pre-deletion
        # history is not rejected when live count alone is lower (R4).
        all_le_lr = self._conn.execute(
            """
            SELECT COUNT(*) AS c FROM messages
            WHERE channel_id=? AND thread_ts=?
              AND is_reply=1 AND COALESCE(is_edit_artifact,0)=0
              AND ts_num <= CAST(? AS REAL)
            """,
            (channel_id, thread_ts, latest_reply),
        ).fetchone()
        inventory_le_lr = int(all_le_lr["c"] or 0) if all_le_lr else 0
        rc_i = int(reply_count)
        is_historical = "historical" in str(source or "")
        # Current complete coverage does not prove every older tip was archived —
        # zero inventory under ``latest_reply`` is ambiguous (deleted-before-archive
        # or delayed peer import) and must not reject the observation (R7 #4 / R22 #2).
        if captured_le_lr > 0 and rc_i < captured_le_lr:
            return True
        if (
            not is_historical
            and inventory_le_lr > 0
            and rc_i > inventory_le_lr
            and active_captured >= rc_i
            and coverage_state == "complete"
        ):
            return True
        return False

    def _upsert_thread_reply_observation(
        self,
        *,
        channel_id: str,
        thread_ts: str,
        seen_at: str,
        reply_count: int | None,
        latest_reply: str | None,
        reply_users: list[str] | None,
        source: str,
        hlc: str,
        subscribed: int | None = None,
        generation_id: str | None = None,
    ) -> None:
        """Upsert threads meta + observation history; re-resolve reported from observations."""
        # Skip undated (epoch-sentinel) observations from sync without times —
        # they would collide on PK and corrupt reply_count_observed_at.
        norm_users_json = json.dumps(reply_users) if reply_users else None
        norm_rc = reply_count
        if norm_rc == 0 and _reply_count_is_unknown(
            0,
            thread_ts=thread_ts,
            latest_reply=latest_reply,
            reply_users_json=norm_users_json,
        ):
            norm_rc = None
        skip_obs = False
        if (
            norm_rc is not None or latest_reply is not None or norm_users_json is not None
        ) and not _is_epoch_seen_at(seen_at):
            # Validate before tip merge so a rejected lag tip cannot advance
            # threads.last_reply_ts (issue #25 Copilot R4).
            skip_obs = self._should_skip_raw_reply_observation(
                channel_id=channel_id,
                thread_ts=thread_ts,
                reply_count=norm_rc,
                latest_reply=latest_reply,
                source=source,
            )
        tip_for_threads = None if skip_obs else latest_reply
        # Ensure row exists; last_reply_ts keeps MAX of accepted tips only.
        self._conn.execute(
            """
            INSERT INTO threads(
              channel_id, thread_ts, reply_count_reported, replies_captured,
              subscribed, last_reply_ts, updated_hlc, coverage_state,
              reply_count_observed_at, reply_count_last_seen,
              reply_count_reported_source, count_source, reply_users_json
            ) VALUES (?, ?, NULL, 0, ?, ?, ?, 'no_replies', NULL, NULL, NULL, NULL, NULL)
            ON CONFLICT(channel_id, thread_ts) DO UPDATE SET
              subscribed=COALESCE(excluded.subscribed, threads.subscribed),
              last_reply_ts=CASE
                WHEN excluded.last_reply_ts IS NULL OR excluded.last_reply_ts = ''
                THEN threads.last_reply_ts
                WHEN threads.last_reply_ts IS NULL OR threads.last_reply_ts = ''
                THEN excluded.last_reply_ts
                WHEN CAST(excluded.last_reply_ts AS REAL)
                     > CAST(threads.last_reply_ts AS REAL)
                THEN excluded.last_reply_ts
                ELSE threads.last_reply_ts
              END,
              updated_hlc=excluded.updated_hlc
            """,
            (channel_id, thread_ts, subscribed, tip_for_threads, hlc),
        )
        if (
            norm_rc is not None or latest_reply is not None or norm_users_json is not None
        ) and not _is_epoch_seen_at(seen_at):
            if not skip_obs:
                # derived.* and explicit floor sources may MAX-merge; raw Slack
                # sources must never frankenstein distinct signatures.
                max_merge = str(source).startswith("derived.") or source in _EXPLICIT_COUNT_SOURCES
                self._coalesce_or_insert_thread_observation(
                    channel_id=channel_id,
                    thread_ts=thread_ts,
                    reply_count=norm_rc,
                    latest_reply=latest_reply,
                    reply_users_json=norm_users_json,
                    observed_at=seen_at,
                    source=source,
                    max_merge_on_conflict=max_merge,
                    generation_id=generation_id,
                )
            self._reresolve_thread_reply_meta(channel_id, thread_ts)
        elif norm_rc is not None:
            # Undated provisional seed: raise/set reported, never lower; then floor.
            prev = self._conn.execute(
                """
                SELECT reply_count_reported FROM threads
                WHERE channel_id=? AND thread_ts=?
                """,
                (channel_id, thread_ts),
            ).fetchone()
            prev_reported = (
                int(prev["reply_count_reported"])
                if prev and prev["reply_count_reported"] is not None
                else None
            )
            incoming = int(norm_rc)
            if prev_reported is None or incoming > prev_reported:
                self._conn.execute(
                    """
                    UPDATE threads SET reply_count_reported=?
                    WHERE channel_id=? AND thread_ts=?
                    """,
                    (incoming, channel_id, thread_ts),
                )
            self._reresolve_thread_reply_meta(channel_id, thread_ts)

    def _reresolve_thread_reply_meta(
        self,
        channel_id: str,
        thread_ts: str,
        *,
        cleanup: bool = False,
        cleared_tips: set[str] | None = None,
    ) -> None:
        """Re-resolve reply_count_reported / last_reply / users from observations.

        ``cleanup=True`` rebuilds tip from surviving observations and captured
        replies after lag/chimera deletes. Provisional peer tips are still kept
        unless they match a just-deleted observation tip (issue #25 Copilot R8).
        """
        prev = self._conn.execute(
            """
            SELECT reply_count_reported, reply_count_observed_at, reply_count_last_seen,
                   last_reply_ts, reply_users_json, reply_count_reported_source, count_source,
                   replies_captured
            FROM threads WHERE channel_id=? AND thread_ts=?
            """,
            (channel_id, thread_ts),
        ).fetchone()
        if not prev:
            return
        obs_rows = self._conn.execute(
            """
            SELECT reply_count, latest_reply, reply_users_json, observed_at,
                   COALESCE(NULLIF(last_seen, ''), observed_at) AS last_seen,
                   source
            FROM thread_observations
            WHERE channel_id=? AND thread_ts=?
            """,
            (channel_id, thread_ts),
        ).fetchall()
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
        if captured <= 0:
            captured = int(prev["replies_captured"] or 0)

        known: list[sqlite3.Row] = []
        # Rebuild tip from surviving observations + captured replies. On cleanup
        # after lag deletes, never inherit a cached tip that belonged to a
        # deleted row (R5). On normal resolution, keep provisional tips when no
        # observation/captured tip exists (R6).
        max_latest: str | None = None
        last_seen: str | None = None
        for o in obs_rows:
            lr = o["latest_reply"]
            if lr and (
                max_latest is None
                or max_latest == ""
                or _ts_num(str(lr)) > _ts_num(str(max_latest))
            ):
                max_latest = lr
            if o["reply_count"] is None:
                continue
            if str(o["source"]) == "captured_floor":
                continue
            oa = o["last_seen"] or o["observed_at"]
            if (
                oa
                and not _is_epoch_seen_at(str(oa))
                and (last_seen is None or str(oa) > last_seen)
            ):
                last_seen = str(oa)
            rc = int(o["reply_count"])
            if _reply_count_is_unknown(
                rc,
                thread_ts=thread_ts,
                latest_reply=lr,
                reply_users_json=o["reply_users_json"],
            ):
                continue
            known.append(o)
        cap_tip_row = self._conn.execute(
            """
            SELECT MAX(ts) AS tip FROM messages
            WHERE channel_id=? AND thread_ts=? AND ts!=?
              AND COALESCE(is_edit_artifact, 0)=0
              AND deleted_state='none'
            """,
            (channel_id, thread_ts, thread_ts),
        ).fetchone()
        cap_tip = str(cap_tip_row["tip"]) if cap_tip_row and cap_tip_row["tip"] else None
        # Prefer the greater of accepted observation tips and captured replies.
        # After lag deletion, captured replies restore the tip when no surviving
        # observation tip remains (issue #25 Copilot R5).
        if (
            max_latest is None
            or max_latest == ""
            or (cap_tip and _ts_num(cap_tip) > _ts_num(str(max_latest)))
        ):
            max_latest = cap_tip
        # Keep the greater of previous provisional tip and recomputed tip so an
        # undated peer tip is not clobbered by an older dated tip (R6/R7). On
        # cleanup, still keep it unless it matches a just-deleted observation
        # tip (R8 #4).
        prev_tip = prev["last_reply_ts"]
        if prev_tip and (
            max_latest is None
            or max_latest == ""
            or _ts_num(str(prev_tip)) > _ts_num(str(max_latest))
        ):
            if (
                cleanup
                and cleared_tips is not None
                and str(prev_tip) in cleared_tips
            ):
                pass
            else:
                max_latest = str(prev_tip)

        winner: sqlite3.Row | None = None
        if known:
            winner = max(
                known,
                key=lambda o: (
                    _ts_num(str(o["latest_reply"] or "")),
                    int(o["reply_count"] or 0),
                ),
            )

        prev_reported = (
            int(prev["reply_count_reported"])
            if prev["reply_count_reported"] is not None
            else None
        )
        resolved: int | None = int(winner["reply_count"]) if winner is not None else None
        # Never lower below previous reported (normal path; no deletion signal).
        if resolved is None or (
            prev_reported is not None and resolved < prev_reported
        ):
            candidate = prev_reported
        else:
            candidate = resolved

        count_source: str | None = None
        reported_source: str | None = None
        if winner is not None and candidate is not None and candidate == int(winner["reply_count"]):
            w_src = str(winner["source"])
            count_source = w_src if w_src in _EXPLICIT_COUNT_SOURCES else "observation"
            reported_source = json.dumps(
                {"source": w_src, "observed_at": winner["observed_at"]},
                separators=(",", ":"),
            )
        elif prev_reported is not None and candidate == prev_reported:
            matching_obs = [
                o
                for o in obs_rows
                if o["reply_count"] is not None and int(o["reply_count"]) == candidate
            ]
            if matching_obs:
                best_m = max(
                    matching_obs,
                    key=lambda o: (
                        0 if str(o["source"]) == "captured_floor" else 1,
                        _ts_num(str(o["latest_reply"] or "")),
                        str(o["observed_at"] or ""),
                    ),
                )
                m_src = str(best_m["source"])
                count_source = (
                    m_src if m_src in _EXPLICIT_COUNT_SOURCES else "observation"
                )
                reported_source = json.dumps(
                    {"source": m_src, "observed_at": best_m["observed_at"]},
                    separators=(",", ":"),
                )
            elif cleanup:
                # Deleted observation provenance is not verified evidence —
                # do not recreate it as recovered_backup (R13 #4). Drop the
                # orphaned prev_reported retention and recompute from the
                # surviving winner / captured floor (R18 #4).
                count_source = None
                reported_source = None
                candidate = resolved
            elif candidate > 0 and prev["reply_count_observed_at"] and (
                not _is_epoch_seen_at(str(prev["reply_count_observed_at"]))
            ):
                src_name = (
                    str(prev["count_source"])
                    if prev["count_source"] in _EXPLICIT_COUNT_SOURCES
                    else "recovered_backup"
                )
                obs_at = str(prev["reply_count_observed_at"])
                count_source = src_name
                reported_source = self._upsert_synthetic_thread_observation(
                    channel_id,
                    thread_ts,
                    reply_count=candidate,
                    latest_reply=max_latest,
                    reply_users_json=prev["reply_users_json"],
                    observed_at=obs_at,
                    source=src_name,
                )
            else:
                count_source = prev["count_source"]
                reported_source = prev["reply_count_reported_source"]

        if candidate is None:
            candidate = 0
        floor_applied = captured > candidate
        if floor_applied:
            candidate = captured
            count_source = "captured_floor"
            floor_latest, floor_obs_at = self._captured_floor_meta(
                channel_id,
                thread_ts,
                fallback_last_reply=max_latest,
                fallback_obs_at=last_seen or prev["reply_count_last_seen"] or prev["reply_count_observed_at"],
            )
            if floor_latest and (
                not max_latest or _ts_num(floor_latest) > _ts_num(str(max_latest))
            ):
                max_latest = floor_latest
            if floor_obs_at and not _is_epoch_seen_at(floor_obs_at):
                reported_source = self._upsert_synthetic_thread_observation(
                    channel_id,
                    thread_ts,
                    reply_count=candidate,
                    latest_reply=max_latest,
                    reply_users_json=prev["reply_users_json"],
                    observed_at=floor_obs_at,
                    source="captured_floor",
                )
                last_seen = floor_obs_at
            else:
                reported_source = None

        # Resolve reply_users independently of count validity so reply_count=0
        # observations with explicit users still populate threads.reply_users_json
        # (keeps coverage / threads_started.total from collapsing to no_replies).
        users_json: str | None = None
        if winner is not None and _parse_reply_users_json(winner["reply_users_json"]):
            users_json = winner["reply_users_json"]
        else:
            best_users: str | None = None
            best_key = (-1.0, "")
            for o in obs_rows:
                parsed = _parse_reply_users_json(o["reply_users_json"])
                if not parsed:
                    continue
                key = (
                    _ts_num(str(o["latest_reply"] or "")),
                    str(o["last_seen"] or o["observed_at"] or ""),
                )
                if best_users is None or key > best_key:
                    best_users = o["reply_users_json"]
                    best_key = key
            users_json = best_users if best_users is not None else prev["reply_users_json"]

        observed_at = prev["reply_count_observed_at"]
        if candidate != prev_reported:
            if floor_applied:
                observed_at = observed_at or last_seen
            elif winner is not None and candidate == int(winner["reply_count"]):
                observed_at = winner["observed_at"]
            # else keep previous / leave null for pure floor or undated seed with no winner

        self._conn.execute(
            """
            UPDATE threads SET
              reply_count_reported=?,
              last_reply_ts=?,
              reply_users_json=?,
              reply_count_reported_source=?,
              count_source=?,
              reply_count_observed_at=?,
              reply_count_last_seen=?,
              replies_captured=?
            WHERE channel_id=? AND thread_ts=?
            """,
            (
                candidate,
                max_latest,
                users_json,
                reported_source,
                count_source,
                observed_at,
                last_seen if last_seen is not None else prev["reply_count_last_seen"],
                captured,
                channel_id,
                thread_ts,
            ),
        )
        self._refresh_thread_coverage(channel_id, thread_ts)

    def ingest_observation(
        self,
        obs: MessageObservation,
        *,
        device_id: str,
        snapshot_id: str,
        state_sha256: str,
        seen_at: str,
        hlc: str,
        write_change_log: bool = True,
        write_sighting: bool = True,
        commit: bool = True,
        reproject: bool = True,
        record_thread_observations: bool = True,
        ingested_at: str | None = None,
        thread_seen_at: str | None = None,
        generation_id: str | None = None,
    ) -> bool:
        """Upsert version (+ optional sighting). Returns True if a new message_versions row was inserted.

        ``seen_at`` is the selection / capture watermark (version bounds).
        ``thread_seen_at`` dates thread_observations when distinct from selection
        (peer ``reply_observed_at``); defaults to ``seen_at``.
        ``ingested_at`` is wall-clock write time (change tracking); defaults to now.
        ``generation_id`` is a stable IDB record/generation fingerprint (issue #29)
        used so historical re-harvests merge observation runs without new µs stamps.
        """
        from slack_cache_mcp.ingest.hashing import (
            content_sha256_without_files as _base_sha256,
        )
        from slack_cache_mcp.ingest.hashing import (
            message_file_ids as _msg_file_ids,
        )

        write_time = ingested_at or _utc_now()
        # Keep write-path stamps in the padded ISO family so sync/legacy payloads
        # cannot reintroduce bare ``…:SSZ`` after the one-shot normalize migration.
        seen_at = _pad_bare_iso_z(seen_at)
        obs_seen_at = (
            _pad_bare_iso_z(thread_seen_at)
            if thread_seen_at
            else seen_at
        )
        # Historical harvest stamps must not inflate selection last_seen (R11 #2).
        # Known-generation presence restamps likewise must not advance the live
        # selection watermark or salt rival tips every cycle (R18 #1).
        hist_obs = "historical" in str(obs.source or "")
        presence_only = not record_thread_observations
        # Ensure the snapshot row exists before any sighting references it (P2-4).
        if write_sighting and snapshot_id:
            self._ensure_snapshot_for_sighting(snapshot_id, device_id)

        # One lookup for existence + pre-update quality (presence upgrade export).
        prior_quality = self._conn.execute(
            """
            SELECT source_rank, is_partial, is_deletion, raw_json
            FROM message_versions
            WHERE channel_id=? AND ts=? AND content_sha256=?
            """,
            (obs.channel_id, obs.ts, obs.content_sha256),
        ).fetchone()
        existed = prior_quality
        raw = json.dumps(obs.raw, ensure_ascii=False)
        target_sha = obs.content_sha256
        folded_row: sqlite3.Row | None = None
        inserted_new = existed is None
        freeze_last_seen = hist_obs or (presence_only and not inserted_new)
        # Normalize zero+evidence as unknown before lag validation — matches
        # _upsert_thread_reply_observation so (0, later_tip) is not rejected as
        # lag while the observation path would accept it (R13 #5).
        validate_reply_count = obs.reply_count
        if validate_reply_count == 0 and _reply_count_is_unknown(
            0,
            thread_ts=str(obs.thread_ts or obs.ts),
            latest_reply=obs.latest_reply,
            reply_users_json=(
                json.dumps(obs.reply_users) if obs.reply_users else None
            ),
        ):
            validate_reply_count = None
        # Validate reply meta before version/outbox writes so rejected pairs are
        # never coalesced onto versions or exported (Copilot R3).
        skip_reply_meta = self._should_skip_raw_reply_observation(
            channel_id=obs.channel_id,
            thread_ts=str(obs.thread_ts or obs.ts),
            reply_count=validate_reply_count,
            latest_reply=obs.latest_reply,
            source=obs.source,
        )
        version_reply_count = None if skip_reply_meta else obs.reply_count
        version_latest_reply = None if skip_reply_meta else obs.latest_reply
        # Apply reply count+tip as one unit when either pair member is supplied.
        # Users-only observations must not erase a previously stored pair (R5).
        # Presence-only known-generation must not overwrite newer reply meta (R19 #2).
        apply_reply_pair = (
            not presence_only
            and not skip_reply_meta
            and (obs.reply_count is not None or obs.latest_reply is not None)
        )

        if existed is None:
            # Check for unfiled <-> filed enrichment on identical non-file canonical content.
            obs_base = _base_sha256(obs.raw)
            obs_fids = _msg_file_ids(obs.raw)
            existing_rows = self._conn.execute(
                """
                SELECT content_sha256, source_rank, is_partial, is_deletion,
                       raw_json, first_seen, last_seen
                FROM message_versions
                WHERE channel_id=? AND ts=?
                """,
                (obs.channel_id, obs.ts),
            ).fetchall()
            unfiled_match: sqlite3.Row | None = None
            filed_matches: list[sqlite3.Row] = []
            for er in existing_rows:
                # default=None: valid empty ``{}`` must participate in fold matching.
                er_raw = _loads_dict(er["raw_json"], default=None)
                if er_raw is None:
                    continue
                if _base_sha256(er_raw) != obs_base:
                    continue
                er_fids = _msg_file_ids(er_raw)
                if not er_fids and unfiled_match is None:
                    unfiled_match = er
                elif er_fids:
                    filed_matches.append(er)

            if obs_fids and unfiled_match is not None:
                # Folding onto an existing row: presence-only must freeze even
                # though existed was None at entry (R19 #3).
                if presence_only:
                    freeze_last_seen = True
                old_sha = str(unfiled_match["content_sha256"])
                # Presence / suppressed reply meta must not let enriched raw
                # resurrect stale reply_users over the accepted list (R21 #3).
                fold_raw = raw
                if presence_only or not apply_reply_pair:
                    prior_raw = _loads_dict(unfiled_match["raw_json"], default=None)
                    if (
                        prior_raw is not None
                        and isinstance(obs.raw, dict)
                        and isinstance(prior_raw.get("reply_users"), list)
                    ):
                        merged_raw = dict(obs.raw)
                        merged_raw["reply_users"] = list(prior_raw["reply_users"])
                        fold_raw = json.dumps(merged_raw, ensure_ascii=False)
                self.record_content_sha_alias(
                    obs.channel_id, obs.ts, old_sha, target_sha
                )
                self._conn.execute(
                    """
                    UPDATE content_sha_aliases SET new_sha=?
                    WHERE channel_id=? AND ts=? AND new_sha=?
                    """,
                    (target_sha, obs.channel_id, obs.ts, old_sha),
                )
                self._retarget_message_sightings(
                    obs.channel_id, obs.ts, old_sha=old_sha, new_sha=target_sha
                )
                self._conn.execute(
                    """
                    UPDATE message_versions SET
                      content_sha256=?,
                      edited_ts=COALESCE(?, edited_ts),
                      is_deletion=MAX(is_deletion, ?),
                      is_partial=MIN(is_partial, ?),
                      source_rank=MAX(source_rank, ?),
                      user_id=COALESCE(?, user_id),
                      thread_ts=COALESCE(?, thread_ts),
                      subtype=COALESCE(?, subtype),
                      text=?,
                      search_text=?,
                      raw_json=?,
                      reply_count=CASE WHEN ? THEN ? ELSE reply_count END,
                      latest_reply=CASE WHEN ? THEN ? ELSE latest_reply END,
                      first_seen=MIN(first_seen, ?),
                      last_seen=CASE
                        WHEN ? THEN last_seen
                        ELSE MAX(last_seen, ?)
                      END
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (
                        target_sha,
                        obs.edited_ts,
                        1 if obs.is_deletion else 0,
                        1 if obs.is_partial else 0,
                        obs.source_rank,
                        obs.user_id,
                        obs.thread_ts,
                        obs.subtype,
                        obs.text,
                        obs.search_text,
                        fold_raw,
                        1 if apply_reply_pair else 0,
                        version_reply_count,
                        1 if apply_reply_pair else 0,
                        version_latest_reply,
                        seen_at,
                        1 if freeze_last_seen else 0,
                        seen_at,
                        obs.channel_id,
                        obs.ts,
                        old_sha,
                    ),
                )
                self._conn.execute(
                    """
                    UPDATE messages SET current_sha256=?
                    WHERE channel_id=? AND ts=? AND current_sha256=?
                    """,
                    (target_sha, obs.channel_id, obs.ts, old_sha),
                )
                inserted_new = False
                prior_quality = unfiled_match
            elif not obs_fids and filed_matches:
                # Folding onto an existing filed version (R19 #3).
                if presence_only:
                    freeze_last_seen = True
                best_filed = max(
                    filed_matches,
                    key=lambda r: (
                        int(r["source_rank"] or 0),
                        0 if int(r["is_partial"] or 0) else 1,
                        str(r["last_seen"] or ""),
                    ),
                )
                target_sha = str(best_filed["content_sha256"])
                prior_quality = best_filed
                self.record_content_sha_alias(
                    obs.channel_id, obs.ts, obs.content_sha256, target_sha
                )
                self._conn.execute(
                    """
                    UPDATE content_sha_aliases SET new_sha=?
                    WHERE channel_id=? AND ts=? AND new_sha=?
                    """,
                    (target_sha, obs.channel_id, obs.ts, obs.content_sha256),
                )
                self._retarget_message_sightings(
                    obs.channel_id,
                    obs.ts,
                    old_sha=obs.content_sha256,
                    new_sha=target_sha,
                )
                self._conn.execute(
                    """
                    UPDATE message_versions SET
                      last_seen=CASE
                        WHEN ? THEN last_seen
                        ELSE MAX(last_seen, ?)
                      END,
                      first_seen=MIN(first_seen, ?),
                      source_rank=MAX(source_rank, ?),
                      is_partial=MIN(is_partial, ?),
                      is_deletion=MAX(is_deletion, ?),
                      reply_count=CASE WHEN ? THEN ? ELSE reply_count END,
                      latest_reply=CASE WHEN ? THEN ? ELSE latest_reply END
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (
                        1 if freeze_last_seen else 0,
                        seen_at,
                        seen_at,
                        obs.source_rank,
                        1 if obs.is_partial else 0,
                        1 if obs.is_deletion else 0,
                        1 if apply_reply_pair else 0,
                        version_reply_count,
                        1 if apply_reply_pair else 0,
                        version_latest_reply,
                        obs.channel_id,
                        obs.ts,
                        target_sha,
                    ),
                )
                folded_row = self._conn.execute(
                    """
                    SELECT edited_ts, is_deletion, is_partial, source_rank,
                           user_id, thread_ts, subtype, text, search_text,
                           raw_json, reply_count, latest_reply, first_seen, last_seen
                    FROM message_versions
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (obs.channel_id, obs.ts, target_sha),
                ).fetchone()
                inserted_new = False
            else:
                self._conn.execute(
                    """
                    INSERT INTO message_versions(
                      channel_id, ts, content_sha256, edited_ts, is_deletion, is_partial,
                      source_rank, user_id, thread_ts, subtype, text, search_text, raw_json,
                      reply_count, latest_reply, first_seen, last_seen, ingested_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(channel_id, ts, content_sha256) DO UPDATE SET
                      last_seen=CASE
                        WHEN ? THEN message_versions.last_seen
                        ELSE MAX(message_versions.last_seen, excluded.last_seen)
                      END,
                      source_rank=MAX(message_versions.source_rank, excluded.source_rank),
                      is_partial=MIN(message_versions.is_partial, excluded.is_partial),
                      is_deletion=MAX(message_versions.is_deletion, excluded.is_deletion),
                      reply_count=CASE
                        WHEN ? THEN excluded.reply_count
                        ELSE message_versions.reply_count
                      END,
                      latest_reply=CASE
                        WHEN ? THEN excluded.latest_reply
                        ELSE message_versions.latest_reply
                      END,
                      ingested_at=CASE
                        WHEN message_versions.ingested_at IS NULL
                          OR message_versions.ingested_at=''
                        THEN excluded.ingested_at
                        ELSE message_versions.ingested_at
                      END
                    """,
                    (
                        obs.channel_id,
                        obs.ts,
                        target_sha,
                        obs.edited_ts,
                        1 if obs.is_deletion else 0,
                        1 if obs.is_partial else 0,
                        obs.source_rank,
                        obs.user_id,
                        obs.thread_ts,
                        obs.subtype,
                        obs.text,
                        obs.search_text,
                        raw,
                        version_reply_count,
                        version_latest_reply,
                        seen_at,
                        seen_at,
                        write_time,
                        1 if freeze_last_seen else 0,
                        1 if apply_reply_pair else 0,
                        1 if apply_reply_pair else 0,
                    ),
                )
        else:
            self._conn.execute(
                """
                UPDATE message_versions SET
                  last_seen=CASE
                    WHEN ? THEN last_seen
                    ELSE MAX(last_seen, ?)
                  END,
                  source_rank=MAX(source_rank, ?),
                  is_partial=MIN(is_partial, ?),
                  is_deletion=MAX(is_deletion, ?),
                  reply_count=CASE WHEN ? THEN ? ELSE reply_count END,
                  latest_reply=CASE WHEN ? THEN ? ELSE latest_reply END
                WHERE channel_id=? AND ts=? AND content_sha256=?
                """,
                (
                    1 if freeze_last_seen else 0,
                    seen_at,
                    obs.source_rank,
                    1 if obs.is_partial else 0,
                    1 if obs.is_deletion else 0,
                    1 if apply_reply_pair else 0,
                    version_reply_count,
                    1 if apply_reply_pair else 0,
                    version_latest_reply,
                    obs.channel_id,
                    obs.ts,
                    target_sha,
                ),
            )
        # Persist accepted reply users into raw_json so later body-only exports
        # do not resurrect a stale users list from the initial payload (R12 #6).
        # Presence-only must not clear/overwrite stored users (R19 #2).
        if (
            not presence_only
            and not skip_reply_meta
            and (apply_reply_pair or bool(obs.reply_users))
        ):
            self._persist_version_reply_users_in_raw(
                obs.channel_id,
                obs.ts,
                target_sha,
                list(obs.reply_users or []),
            )
        if write_sighting:
            # Presence-only: advance snapshot/ingested provenance but not
            # last_seen, so live_selection / choose_current stay frozen (R20 #3).
            # New device/source rows seed bounds from the trusted selection
            # watermark — never the fresh presence stamp (R21 #2).
            # Full captures advance last_seen as before.
            if presence_only and not inserted_new:
                seed_ls = (
                    self.live_selection_last_seen(
                        obs.channel_id, obs.ts, target_sha
                    )
                    or seen_at
                )
                self._conn.execute(
                    """
                    INSERT INTO message_sightings(
                      channel_id, ts, content_sha256, device_id, source,
                      first_seen, last_seen, sightings, first_snapshot_id,
                      last_snapshot_id, last_state_sha256, ingested_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
                    ON CONFLICT(channel_id, ts, content_sha256, device_id, source)
                    DO UPDATE SET
                      sightings=message_sightings.sightings + 1,
                      last_snapshot_id=excluded.last_snapshot_id,
                      last_state_sha256=excluded.last_state_sha256,
                      ingested_at=excluded.ingested_at
                    """,
                    (
                        obs.channel_id,
                        obs.ts,
                        target_sha,
                        device_id,
                        obs.source,
                        seed_ls,
                        seed_ls,
                        snapshot_id,
                        snapshot_id,
                        state_sha256,
                        write_time,
                    ),
                )
            else:
                self._conn.execute(
                    """
                    INSERT INTO message_sightings(
                      channel_id, ts, content_sha256, device_id, source,
                      first_seen, last_seen, sightings, first_snapshot_id,
                      last_snapshot_id, last_state_sha256, ingested_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
                    ON CONFLICT(channel_id, ts, content_sha256, device_id, source)
                    DO UPDATE SET
                      last_seen=excluded.last_seen,
                      sightings=message_sightings.sightings + 1,
                      last_snapshot_id=excluded.last_snapshot_id,
                      last_state_sha256=excluded.last_state_sha256,
                      ingested_at=excluded.ingested_at
                    """,
                    (
                        obs.channel_id,
                        obs.ts,
                        target_sha,
                        device_id,
                        obs.source,
                        seen_at,
                        seen_at,
                        snapshot_id,
                        snapshot_id,
                        state_sha256,
                        write_time,
                    ),
                )
        presence_skip_export = False
        if write_change_log and presence_only and not inserted_new:
            # Suppress unchanged presence restamps only — still export stable
            # metadata upgrades (rank / partial→complete / deletion) (R20 #5).
            # Compare against pre-update quality (MAX already applied above).
            quality_upgrade = False
            if prior_quality is not None:
                if int(obs.source_rank or 0) > int(prior_quality["source_rank"] or 0):
                    quality_upgrade = True
                if bool(obs.is_deletion) and not bool(prior_quality["is_deletion"]):
                    quality_upgrade = True
                if bool(prior_quality["is_partial"]) and not bool(obs.is_partial):
                    quality_upgrade = True
                stored_raw = _loads_dict(prior_quality["raw_json"], default=None)
                if stored_raw is not None and isinstance(obs.raw, dict):
                    # Same shapes as fold (`files`/`file`/`file_id`/`file_ids`) (R21 #4).
                    if set(_msg_file_ids(obs.raw)) - set(_msg_file_ids(stored_raw)):
                        quality_upgrade = True
            presence_skip_export = not quality_upgrade
        if write_change_log and presence_skip_export:
            pass
        elif write_change_log:
            # P1-2: emit message_version on new insert *and* on reply-meta /
            # attachment upgrades. Canonical payload identity strips volatile
            # watermarks so idle cycles with unchanged content insert 0 rows.
            if folded_row is not None:
                folded_raw = _loads_dict(folded_row["raw_json"]) or {}
                # Emit reply pair as a unit only when count/tip are supplied.
                # Users-only updates keep the stored pair and refresh users (R5).
                obs_has_reply_pair = not skip_reply_meta and (
                    version_reply_count is not None
                    or version_latest_reply is not None
                )
                obs_has_users = not skip_reply_meta and bool(obs.reply_users)
                if obs_has_reply_pair:
                    emit_rc = version_reply_count
                    emit_lr = version_latest_reply
                elif obs_has_users:
                    # Users-only: do not re-export the stored pair as fresh
                    # count evidence the sender never observed (R17 #2).
                    emit_rc = None
                    emit_lr = None
                else:
                    emit_rc = folded_row["reply_count"]
                    emit_lr = folded_row["latest_reply"]
                # Pair without users must not resurrect stale raw_json users (R9).
                if obs_has_users:
                    emit_users = list(obs.reply_users or [])
                elif obs_has_reply_pair:
                    emit_users = []
                else:
                    emit_users = (
                        list(folded_raw["reply_users"])
                        if isinstance(folded_raw.get("reply_users"), list)
                        else []
                    )
                emit_raw = dict(folded_raw)
                if obs_has_users or obs_has_reply_pair:
                    emit_raw["reply_users"] = emit_users
                # Folded path must also export subscription flags (R7 #8).
                if isinstance(obs.raw, dict):
                    if "subscribed" in obs.raw:
                        emit_raw["subscribed"] = obs.raw["subscribed"]
                    if "_subscribed" in obs.raw:
                        emit_raw["_subscribed"] = obs.raw["_subscribed"]
                # Export the selection watermark, not a historical harvest
                # restamp that would flip peer choose_current (R13 #6).
                emit_ls = (
                    self.live_selection_last_seen(
                        obs.channel_id, obs.ts, target_sha
                    )
                    or str(folded_row["last_seen"] or seen_at)
                )
                # Body-only / skipped generations: empty suppresses peer
                # reply recording (R15 #4 / R17 #3). Prefer obs_seen_at.
                reply_obs_at = (
                    obs_seen_at
                    if (
                        record_thread_observations
                        and (obs_has_reply_pair or obs_has_users)
                    )
                    else ""
                )
                version_payload = {
                    "channel_id": obs.channel_id,
                    "ts": obs.ts,
                    "workspace_key": obs.workspace_key,
                    "content_sha256": target_sha,
                    "edited_ts": folded_row["edited_ts"],
                    "is_deletion": bool(folded_row["is_deletion"]),
                    "is_partial": bool(folded_row["is_partial"]),
                    "source_rank": max(
                        int(folded_row["source_rank"] or 0), int(obs.source_rank or 0)
                    ),
                    "user_id": folded_row["user_id"],
                    "thread_ts": folded_row["thread_ts"],
                    "subtype": folded_row["subtype"],
                    "text": folded_row["text"],
                    "search_text": folded_row["search_text"],
                    "raw": emit_raw,
                    "source": obs.source,
                    "reply_count": emit_rc,
                    "latest_reply": emit_lr,
                    "reply_users": emit_users,
                    "first_seen": folded_row["first_seen"],
                    "last_seen": emit_ls,
                    # Distinct from selection last_seen so reply pairs do not
                    # collide on the receiver (R14 #4).
                    "reply_observed_at": reply_obs_at,
                }
            else:
                # Prefer the stored row after COALESCE updates so reply-meta
                # upgrades (inserted_new=False) still emit a canonical fact.
                stored = self._conn.execute(
                    """
                    SELECT edited_ts, is_deletion, is_partial, source_rank,
                           user_id, thread_ts, subtype, text, search_text,
                           raw_json, reply_count, latest_reply, first_seen, last_seen
                    FROM message_versions
                    WHERE channel_id=? AND ts=? AND content_sha256=?
                    """,
                    (obs.channel_id, obs.ts, target_sha),
                ).fetchone()
                if stored is not None:
                    # default=None: retain valid empty ``{}`` (hash-excluded meta
                    # must not invent a new outbox identity from obs.raw).
                    stored_raw = _loads_dict(stored["raw_json"], default=None)
                    if stored_raw is None:
                        stored_raw = obs.raw if isinstance(obs.raw, dict) else {}
                    # Keep stored quality fields; emit pair only when supplied.
                    # Users-only updates preserve the stored count/tip (R5).
                    obs_has_reply_pair = not skip_reply_meta and (
                        version_reply_count is not None
                        or version_latest_reply is not None
                    )
                    obs_has_users = not skip_reply_meta and bool(obs.reply_users)
                    if obs_has_reply_pair:
                        emit_rc = version_reply_count
                        emit_lr = version_latest_reply
                    elif obs_has_users:
                        # Users-only: do not re-export the stored pair as fresh
                        # count evidence the sender never observed (R17 #2).
                        emit_rc = None
                        emit_lr = None
                    else:
                        emit_rc = stored["reply_count"]
                        emit_lr = stored["latest_reply"]
                    # Pair without users must not resurrect stale raw_json users (R9).
                    if obs_has_users:
                        emit_users = list(obs.reply_users or [])
                    elif obs_has_reply_pair:
                        emit_users = []
                    else:
                        emit_users = (
                            list(stored_raw["reply_users"])
                            if isinstance(stored_raw.get("reply_users"), list)
                            else []
                        )
                    emit_raw = dict(stored_raw)
                    if obs_has_users or obs_has_reply_pair:
                        emit_raw["reply_users"] = emit_users
                    # Stored raw_json is not refreshed on version updates; copy
                    # incoming subscription flags so peers learn the change (R6).
                    if isinstance(obs.raw, dict):
                        if "subscribed" in obs.raw:
                            emit_raw["subscribed"] = obs.raw["subscribed"]
                        if "_subscribed" in obs.raw:
                            emit_raw["_subscribed"] = obs.raw["_subscribed"]
                    # Prefer stable selection watermark over harvest seen_at so
                    # historical reply-meta restamps do not export a fresh
                    # selection clock that peers would merge as last_seen (R13 #6).
                    emit_ls = (
                        self.live_selection_last_seen(
                            obs.channel_id, obs.ts, target_sha
                        )
                        or str(stored["last_seen"] or seen_at)
                    )
                    # Body-only / skipped generations: empty suppresses peer
                    # reply recording (R15 #4 / R17 #3). Prefer obs_seen_at.
                    reply_obs_at = (
                        obs_seen_at
                        if (
                            record_thread_observations
                            and (obs_has_reply_pair or obs_has_users)
                        )
                        else ""
                    )
                    version_payload = {
                        "channel_id": obs.channel_id,
                        "ts": obs.ts,
                        "workspace_key": obs.workspace_key,
                        "content_sha256": target_sha,
                        "edited_ts": stored["edited_ts"],
                        "is_deletion": bool(stored["is_deletion"]),
                        "is_partial": bool(stored["is_partial"]),
                        "source_rank": max(
                            int(stored["source_rank"] or 0), int(obs.source_rank or 0)
                        ),
                        "user_id": stored["user_id"],
                        "thread_ts": stored["thread_ts"],
                        "subtype": stored["subtype"],
                        "text": stored["text"],
                        "search_text": stored["search_text"],
                        "raw": emit_raw,
                        "source": obs.source,
                        "reply_count": emit_rc,
                        "latest_reply": emit_lr,
                        "reply_users": emit_users,
                        "first_seen": stored["first_seen"],
                        "last_seen": emit_ls,
                        # Distinct from selection last_seen so reply pairs do not
                        # collide on the receiver (R14 #4).
                        "reply_observed_at": reply_obs_at,
                    }
                else:
                    version_payload = {
                        "channel_id": obs.channel_id,
                        "ts": obs.ts,
                        "workspace_key": obs.workspace_key,
                        "content_sha256": target_sha,
                        "edited_ts": obs.edited_ts,
                        "is_deletion": obs.is_deletion,
                        "is_partial": obs.is_partial,
                        "source_rank": obs.source_rank,
                        "user_id": obs.user_id,
                        "thread_ts": obs.thread_ts,
                        "subtype": obs.subtype,
                        "text": obs.text,
                        "search_text": obs.search_text,
                        "raw": obs.raw,
                        "source": obs.source,
                        "reply_count": version_reply_count,
                        "latest_reply": version_latest_reply,
                        "reply_users": obs.reply_users,
                        "first_seen": seen_at,
                        "last_seen": seen_at,
                        "reply_observed_at": seen_at,
                    }
            entity_key = f"{obs.channel_id}|{obs.ts}|{target_sha}"
            self.append_entity_change(
                hlc=hlc,
                device_id=device_id,
                entity="message_version",
                entity_key=entity_key,
                payload=version_payload,
                commit=False,
            )
            # Solo last_seen advances stay unsalted (R8). Whenever rivals exist
            # — new insert, completeness/rank upgrade, or peer arrival via
            # apply — export siblings whose live watermark exceeds the tip
            # (R9 insert; R11 #3 widen beyond inserted_new).
            rival = self._conn.execute(
                """
                SELECT 1 FROM message_versions
                WHERE channel_id=? AND ts=? AND content_sha256!=?
                LIMIT 1
                """,
                (obs.channel_id, obs.ts, target_sha),
            ).fetchone()
            if rival is not None:
                self._export_corrective_selection_watermarks(
                    channel_id=obs.channel_id,
                    ts=obs.ts,
                    exclude_sha=target_sha,
                    device_id=device_id,
                    hlc=hlc,
                    workspace_key=obs.workspace_key,
                )
        # Sighting export is independent of presence version suppression so a
        # new device/source key still leaves the archive (R21 #5). Use persisted
        # (possibly frozen) bounds, not the fresh presence stamp.
        if write_change_log and write_sighting:
            sight_row = self._conn.execute(
                """
                SELECT first_seen, last_seen FROM message_sightings
                WHERE channel_id=? AND ts=? AND content_sha256=?
                  AND device_id=? AND source=?
                """,
                (obs.channel_id, obs.ts, target_sha, device_id, obs.source),
            ).fetchone()
            sight_first = (
                str(sight_row["first_seen"] or seen_at)
                if sight_row is not None
                else seen_at
            )
            sight_last = (
                str(sight_row["last_seen"] or seen_at)
                if sight_row is not None
                else seen_at
            )
            sighting_payload = {
                "channel_id": obs.channel_id,
                "ts": obs.ts,
                "content_sha256": target_sha,
                "device_id": device_id,
                "source": obs.source,
                "first_seen": sight_first,
                "last_seen": sight_last,
                "snapshot_id": snapshot_id,
                "state_sha256": state_sha256,
            }
            sighting_key = (
                f"{obs.channel_id}|{obs.ts}|{target_sha}|{device_id}|{obs.source}"
            )
            self.append_entity_change(
                hlc=hlc,
                device_id=device_id,
                entity="sighting",
                entity_key=sighting_key,
                payload=sighting_payload,
                commit=False,
            )
        # thread meta + observations (issue #12 P1-4/5; issue #21/#23 chimera fix)
        # A reply message is not a thread-level observation under a raw source.
        is_reply_msg = bool(obs.thread_ts) and obs.thread_ts != obs.ts
        if record_thread_observations and is_reply_msg:
            # Keep threads.last_reply_ts (MAX) via derived source only — never coalesce
            # with Slack-reported (rc, lr) pairs under the raw source name.
            self._upsert_thread_reply_observation(
                channel_id=obs.channel_id,
                thread_ts=str(obs.thread_ts),
                seen_at=obs_seen_at,
                reply_count=None,
                latest_reply=obs.ts,
                reply_users=None,
                source=_DERIVED_CAPTURED_REPLY_SOURCE,
                hlc=hlc,
                subscribed=None,
            )
        elif record_thread_observations and (
            obs.thread_ts
            or obs.reply_count is not None
            or obs.latest_reply is not None
            or obs.reply_users
            # Subscription-only roots may lack thread_ts / reply meta (R20 #10).
            or (
                isinstance(obs.raw, dict)
                and ("subscribed" in obs.raw or "_subscribed" in obs.raw)
            )
        ):
            self._upsert_thread_reply_observation(
                channel_id=obs.channel_id,
                thread_ts=obs.thread_ts or obs.ts,
                seen_at=obs_seen_at,
                reply_count=obs.reply_count,
                latest_reply=obs.latest_reply,
                reply_users=obs.reply_users,
                source=obs.source,
                hlc=hlc,
                subscribed=(
                    1 if bool(obs.raw.get("_subscribed") or obs.raw.get("subscribed")) else None
                ),
                generation_id=generation_id,
            )
        reproject_meta: dict[str, Any] | None = None
        if reproject:
            reproject_meta = self.reproject_message(obs.channel_id, obs.ts, commit=False)
        if commit:
            self._conn.commit()
            if reproject and reproject_meta is not None:
                self.refresh_message_search_docs(
                    obs.channel_id,
                    obs.ts,
                    previous_thread_ts=reproject_meta.get("previous_thread_ts"),
                    is_new_msg=bool(reproject_meta.get("is_new_msg")),
                )
        return inserted_new

    def reproject_message(
        self, channel_id: str, ts: str, *, commit: bool = True
    ) -> dict[str, Any] | None:
        rows = self._conn.execute(
            """
            SELECT * FROM message_versions WHERE channel_id=? AND ts=?
            """,
            (channel_id, ts),
        ).fetchall()
        if not rows:
            return None
        # Solo versions have no rival — skip live_selection queries (R20 #9).
        multi = len(rows) > 1
        live_by_sha: dict[str, str | None] = {}
        if multi:
            live_by_sha = self.live_selection_last_seen_many(
                channel_id,
                ts,
                [str(r["content_sha256"]) for r in rows],
            )
        versions = [
            VersionCandidate(
                channel_id=r["channel_id"],
                ts=r["ts"],
                content_sha256=r["content_sha256"],
                edited_ts=r["edited_ts"],
                is_partial=bool(r["is_partial"]),
                is_deletion=bool(r["is_deletion"]),
                source_rank=r["source_rank"],
                last_seen=(
                    (
                        live_by_sha.get(str(r["content_sha256"]))
                        or str(r["last_seen"] or "")
                    )
                    if multi
                    else str(r["last_seen"] or "")
                ),
                text=r["text"],
                search_text=r["search_text"],
                user_id=r["user_id"],
                thread_ts=r["thread_ts"],
                subtype=r["subtype"],
            )
            for r in rows
        ]
        chosen = choose_current(versions)
        if chosen is None:
            return None
        deleted = deleted_state_for(versions, chosen)
        reply_count, latest_reply, reply_users = max_merge_thread_meta(versions)
        # workspace from channel table
        ch = self._conn.execute(
            "SELECT workspace_key FROM channels WHERE channel_id=?",
            (channel_id,),
        ).fetchone()
        workspace_key = ch["workspace_key"] if ch else "unknown"
        first_seen = min(r["first_seen"] for r in rows)
        last_seen = max(r["last_seen"] for r in rows)
        ingested_vals: list[str] = []
        raw_by_sha = {str(r["content_sha256"]): r["raw_json"] for r in rows}
        for r in rows:
            with contextlib.suppress(IndexError, KeyError):
                raw_ing = r["ingested_at"]
                if raw_ing:
                    ingested_vals.append(str(raw_ing))
        # Earliest write-time across versions; legacy rows without ingested_at
        # fall back to now so post-upgrade whats_new(ingested_at) still sees them.
        ingested_at = min(ingested_vals) if ingested_vals else _utc_now()
        is_reply = 1 if chosen.thread_ts and chosen.thread_ts != ts else 0
        has_links = 1 if "http://" in chosen.text or "https://" in chosen.text else 0
        has_files = 0
        file_ids: list[str] = []
        bot_id: str | None = None
        username: str | None = None
        content_kind: str | None = None
        raw_obj: dict[str, Any] = _loads_dict(raw_by_sha.get(chosen.content_sha256)) or {}
        try:
            from slack_cache_mcp.ingest.hashing import (
                content_kind_from_message,
                message_file_ids,
            )

            file_ids = message_file_ids(raw_obj)
            if file_ids:
                has_files = 1
            if raw_obj.get("bot_id"):
                bot_id = str(raw_obj["bot_id"])
            if isinstance(raw_obj.get("username"), str) and raw_obj["username"]:
                username = str(raw_obj["username"])
            elif isinstance(raw_obj.get("bot_profile"), dict):
                bp = raw_obj["bot_profile"]
                if isinstance(bp.get("name"), str) and bp["name"]:
                    username = str(bp["name"])
            content_kind = content_kind_from_message(raw_obj)
        except (TypeError, KeyError, json.JSONDecodeError):
            has_files = 0
        # Sticky soft-exclude: once marked, stay marked even if the peer's current
        # edited_ts moved to a later edit (historical edited_ts still matches).
        prior_flag = self._conn.execute(
            """
            SELECT 1 FROM messages WHERE channel_id=? AND ts=? AND COALESCE(is_edit_artifact,0)=1
            UNION ALL
            SELECT 1 FROM message_versions
            WHERE channel_id=? AND ts=? AND COALESCE(is_edit_artifact,0)=1
            LIMIT 1
            """,
            (channel_id, ts, channel_id, ts),
        ).fetchone()
        is_edit_artifact = 1 if prior_flag else 0
        if not is_edit_artifact and (
            (not chosen.text)
            and not chosen.subtype
            and not has_files
            and not _raw_has_blocks_or_files(raw_obj or None)
        ):
            if self._peer_edited_ts_matches(channel_id, ts, chosen.user_id):
                is_edit_artifact = 1
                self._mark_edit_artifact(channel_id, ts)
        # Upsert messages
        previous_thread_ts: str | None = None
        existing = self._conn.execute(
            "SELECT rowid, thread_ts FROM messages WHERE channel_id=? AND ts=?",
            (channel_id, ts),
        ).fetchone()
        if existing:
            previous_thread_ts = existing["thread_ts"]
            rowid = existing["rowid"]
            self._conn.execute("DELETE FROM messages_fts WHERE rowid=?", (rowid,))
            self._conn.execute("DELETE FROM messages_trigram WHERE rowid=?", (rowid,))
            self._conn.execute(
                """
                UPDATE messages SET
                  ts_num=?, workspace_key=?, user_id=?, bot_id=?, username=?,
                  thread_ts=?, is_reply=?,
                  subtype=?, text=?, search_text=?, current_sha256=?, version_count=?,
                  edited_ts=?, deleted_state=?, reply_count=?, latest_reply=?,
                  reply_users_json=?, has_files=?, has_links=?, content_kind=?,
                  file_ids_json=?, is_edit_artifact=?, first_seen=?, last_seen=?,
                  ingested_at=CASE
                    WHEN ingested_at IS NULL OR ingested_at='' THEN ?
                    WHEN ? < ingested_at THEN ?
                    ELSE ingested_at
                  END
                WHERE rowid=?
                """,
                (
                    _ts_num(ts),
                    workspace_key,
                    chosen.user_id,
                    bot_id,
                    username,
                    chosen.thread_ts,
                    is_reply,
                    chosen.subtype,
                    chosen.text,
                    chosen.search_text,
                    chosen.content_sha256,
                    len(versions),
                    chosen.edited_ts,
                    deleted,
                    reply_count,
                    latest_reply,
                    json.dumps(reply_users),
                    has_files,
                    has_links,
                    content_kind,
                    json.dumps(file_ids) if file_ids else None,
                    is_edit_artifact,
                    first_seen,
                    last_seen,
                    ingested_at,
                    ingested_at,
                    ingested_at,
                    rowid,
                ),
            )
        else:
            cur = self._conn.execute(
                """
                INSERT INTO messages(
                  channel_id, ts, ts_num, workspace_key, user_id, bot_id, username,
                  thread_ts, is_reply,
                  subtype, text, search_text, current_sha256, version_count, edited_ts,
                  deleted_state, reply_count, latest_reply, reply_users_json,
                  has_files, has_links, content_kind, file_ids_json, is_edit_artifact,
                  first_seen, last_seen, ingested_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    channel_id,
                    ts,
                    _ts_num(ts),
                    workspace_key,
                    chosen.user_id,
                    bot_id,
                    username,
                    chosen.thread_ts,
                    is_reply,
                    chosen.subtype,
                    chosen.text,
                    chosen.search_text,
                    chosen.content_sha256,
                    len(versions),
                    chosen.edited_ts,
                    deleted,
                    reply_count,
                    latest_reply,
                    json.dumps(reply_users),
                    has_files,
                    has_links,
                    content_kind,
                    json.dumps(file_ids) if file_ids else None,
                    is_edit_artifact,
                    first_seen,
                    last_seen,
                    ingested_at,
                ),
            )
            rowid = cur.lastrowid
        # Upsert files table from message payload + link message_files join rows.
        if file_ids:
            files_payload = raw_obj.get("files")
            by_id: dict[str, dict[str, Any]] = {}
            if isinstance(files_payload, list):
                for f in files_payload:
                    if isinstance(f, dict) and f.get("id"):
                        by_id[str(f["id"])] = f
            elif isinstance(files_payload, dict):
                for k, f in files_payload.items():
                    if isinstance(f, dict):
                        by_id[str(f.get("id") or k)] = f
            singular = raw_obj.get("file")
            if isinstance(singular, dict) and singular.get("id"):
                by_id.setdefault(str(singular["id"]), singular)
            for fid in file_ids:
                fobj = by_id.get(fid, {"id": fid})
                if not isinstance(fobj, dict):
                    fobj = {"id": fid}
                # Merge ID-only / partial refs into any already-stored file object
                # so re-sighting a message cannot wipe URLs and other metadata.
                fobj = self._merge_file_raw(fid, fobj)
                created_raw = fobj.get("created")
                created = float(created_raw) if isinstance(created_raw, (int, float)) else None
                self._upsert_file_row(
                    FileMeta(
                        file_id=fid,
                        workspace_key=workspace_key,
                        user_id=str(fobj["user"]) if fobj.get("user") else None,
                        name=fobj.get("name") if isinstance(fobj.get("name"), str) else None,
                        title=fobj.get("title") if isinstance(fobj.get("title"), str) else None,
                        mimetype=(
                            fobj.get("mimetype") if isinstance(fobj.get("mimetype"), str) else None
                        ),
                        filetype=(
                            fobj.get("filetype") if isinstance(fobj.get("filetype"), str) else None
                        ),
                        size=(
                            int(fobj["size"])
                            if isinstance(fobj.get("size"), (int, float))
                            else None
                        ),
                        preview_text=(
                            fobj.get("preview")
                            if isinstance(fobj.get("preview"), str)
                            else (
                                fobj.get("plain_text")
                                if isinstance(fobj.get("plain_text"), str)
                                else None
                            )
                        ),
                        raw=fobj,
                        created=created,
                    ),
                    hlc="0-0-reproject",
                    seen_at=last_seen,
                    commit=False,
                )
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO message_files(channel_id, ts, file_id)
                    VALUES (?, ?, ?)
                    """,
                    (channel_id, ts, fid),
                )
        author = chosen.user_id or bot_id or username or ""
        chan_name = channel_id
        crow = self._conn.execute(
            "SELECT name FROM channels WHERE channel_id=?", (channel_id,)
        ).fetchone()
        if crow and crow["name"]:
            chan_name = crow["name"]
        # Soft-exclude edit artifacts from FTS indexes
        if not is_edit_artifact:
            self._conn.execute(
                "INSERT INTO messages_fts(rowid, search_text, author, channel) VALUES (?, ?, ?, ?)",
                (rowid, chosen.search_text, author, chan_name),
            )
            self._conn.execute(
                "INSERT INTO messages_trigram(rowid, search_text) VALUES (?, ?)",
                (rowid, chosen.search_text),
            )
        # When projecting an edited original, soft-exclude any phantom at edited_ts
        # (covers sync order where the phantom landed before its peer).
        edited_values = {chosen.edited_ts} if chosen.edited_ts else set()
        for r in rows:
            if r["edited_ts"]:
                edited_values.add(r["edited_ts"])
        for ets in edited_values:
            self._mark_phantoms_for_edited_ts(channel_id, ets, chosen.user_id)

        # Coverage refresh belongs here so sync (reproject=False on ingest) still updates.
        roots: set[str] = set()
        if chosen.thread_ts:
            roots.add(chosen.thread_ts)
        if previous_thread_ts:
            roots.add(previous_thread_ts)
        if reply_count and reply_count > 0:
            roots.add(ts)
        # Always refresh the message's own root identity when it is a thread root.
        roots.add(chosen.thread_ts or ts)
        for root in roots:
            if root:
                self._refresh_thread_coverage(channel_id, root)

        meta = {
            "previous_thread_ts": previous_thread_ts,
            "is_new_msg": existing is None,
            "thread_ts": chosen.thread_ts,
            "deleted_state": deleted,
            "is_edit_artifact": bool(is_edit_artifact),
        }
        if commit:
            self._conn.commit()
            self.refresh_message_search_docs(
                channel_id,
                ts,
                previous_thread_ts=previous_thread_ts,
                is_new_msg=existing is None,
            )
        return meta

    def refresh_message_search_docs(
        self,
        channel_id: str,
        ts: str,
        *,
        previous_thread_ts: str | None = None,
        is_new_msg: bool | None = None,
        commit: bool = True,
    ) -> None:
        """Best-effort search_docs refresh after a durable message projection."""
        try:
            from slack_cache_mcp.search.docs import SearchDocsBuilder

            row = self._conn.execute(
                """
                SELECT thread_ts, deleted_state, text FROM messages
                WHERE channel_id=? AND ts=?
                """,
                (channel_id, ts),
            ).fetchone()
            if row is None:
                return
            builder = SearchDocsBuilder(self)
            thread_root = row["thread_ts"] or ts
            is_root = thread_root == ts
            deleted = row["deleted_state"] or "none"
            text_changed = True
            if deleted != "none":
                builder.drop_message_doc(channel_id, ts)
            else:
                _doc_id, text_changed = builder.upsert_message_doc(channel_id, ts)
            builder.refresh_aggregates(
                channel_id,
                thread_root,
                message_ts=ts,
                text_changed=text_changed or deleted != "none",
                previous_thread_ts=previous_thread_ts,
                is_new=bool(is_new_msg) if is_new_msg is not None else False,
            )
            if is_root:
                builder.refresh_reply_docs_after_parent_change(channel_id, ts)
            if commit:
                self._conn.commit()
        except Exception:
            # In transactional apply (commit=False), propagate so the outbox marker
            # rolls back and retry can rebuild search docs.
            if not commit:
                raise
            pass

    def _fetch_thread_observations(
        self, channel_id: str, thread_ts: str, *, limit: int
    ) -> list[dict[str, Any]]:
        if limit <= 0:
            return []
        cols = {
            row[1]
            for row in self._conn.execute("PRAGMA table_info(thread_observations)").fetchall()
        }
        if not cols:
            return []
        if {"first_seen", "last_seen", "sightings"} <= cols:
            sql = """
                SELECT reply_count, latest_reply, reply_users_json, observed_at,
                       COALESCE(NULLIF(first_seen, ''), observed_at) AS first_seen,
                       COALESCE(NULLIF(last_seen, ''), observed_at) AS last_seen,
                       COALESCE(sightings, 1) AS sightings,
                       source
                FROM thread_observations
                WHERE channel_id=? AND thread_ts=?
                ORDER BY COALESCE(NULLIF(last_seen, ''), observed_at) DESC,
                         observed_at DESC
                LIMIT ?
            """
        else:
            # Schema-compatible fallback for unmigrated v8 (or older) read-only DBs.
            sql = """
                SELECT reply_count, latest_reply, reply_users_json, observed_at,
                       observed_at AS first_seen,
                       observed_at AS last_seen,
                       1 AS sightings,
                       source
                FROM thread_observations
                WHERE channel_id=? AND thread_ts=?
                ORDER BY observed_at DESC
                LIMIT ?
            """
        rows = [
            dict(r)
            for r in self._conn.execute(sql, (channel_id, thread_ts, limit)).fetchall()
        ]
        for row in rows:
            if row.get("reply_count") == 0 and _reply_count_is_unknown(
                0,
                thread_ts=thread_ts,
                latest_reply=row.get("latest_reply"),
                reply_users_json=row.get("reply_users_json"),
            ):
                row["reply_count"] = None
            for key in ("observed_at", "first_seen", "last_seen"):
                val = row.get(key)
                if isinstance(val, str) and val:
                    row[key] = _pad_bare_iso_z(val)
        return rows
