"""SqliteRepository mixin: ChangelogMixin."""
from __future__ import annotations

# Star-imported helpers keep mixin bodies readable.
# ruff: noqa: F403, F405
import contextlib
import hashlib
import json
import sqlite3
from typing import Any

from slack_cache_mcp.domain.models import (
    Channel,
    User,
    Workspace,
)
from slack_cache_mcp.store.sqlite.helpers import *  # noqa: F403


class ChangelogMixin:
    _conn: sqlite3.Connection
    def _repair_change_log_hlc_monotonic_v10(self) -> int:
        """Force change_log.hlc to be strictly increasing with seq."""
        # Stream the cursor — do not fetchall() the whole outbox (R14 #6).
        rows = self._conn.execute(
            "SELECT seq, hlc, device_id FROM change_log ORDER BY seq ASC"
        )
        fixed = 0
        previous: dict[str, tuple[int, int]] = {}
        for r in rows:
            hlc = str(r["hlc"] or "")
            row_device = str(r["device_id"] or "repair")
            try:
                from slack_cache_mcp.ingest.hlc import parse_hlc

                wall, counter, device = parse_hlc(hlc)
            except ValueError:
                wall, counter, device = 0, 0, row_device
            prev = previous.get(row_device)
            if prev is not None:
                pw, pc = prev
                if (wall, counter) <= (pw, pc):
                    wall, counter = pw, pc + 1
                    new_hlc = f"{wall}-{counter}-{device}"
                    self._conn.execute(
                        "UPDATE change_log SET hlc=? WHERE seq=?",
                        (new_hlc, r["seq"]),
                    )
                    fixed += 1
                    previous[row_device] = (wall, counter)
                    continue
            previous[row_device] = (wall, counter)
        return fixed

    def _ensure_change_log_sha_aliases_table(self) -> None:
        """Persist pre-rehash payload hashes so peer replay stays idempotent."""
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS change_log_sha_aliases (
              device_id TEXT NOT NULL,
              entity TEXT NOT NULL,
              entity_key TEXT NOT NULL,
              old_sha TEXT NOT NULL,
              new_sha TEXT NOT NULL,
              PRIMARY KEY (device_id, entity, entity_key, old_sha)
            ) STRICT
            """
        )

    def record_change_log_sha_alias(
        self,
        *,
        device_id: str,
        entity: str,
        entity_key: str,
        old_sha: str,
        new_sha: str,
    ) -> None:
        """Remember a legacy→canonical change_log payload hash mapping."""
        if (
            not device_id
            or not entity
            or not entity_key
            or not old_sha
            or not new_sha
            or old_sha == new_sha
        ):
            return
        self._ensure_change_log_sha_aliases_table()
        self._conn.execute(
            """
            INSERT INTO change_log_sha_aliases(
              device_id, entity, entity_key, old_sha, new_sha
            ) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(device_id, entity, entity_key, old_sha)
            DO UPDATE SET new_sha=excluded.new_sha
            """,
            (device_id, entity, entity_key, old_sha, new_sha),
        )

    def _rehash_change_log_canonical_identity_v11(self) -> int:
        """Rewrite change_log.payload_sha256 with canonical_payload_identity (issue #25)."""

        from slack_cache_mcp.sync.outbox import payload_sha256 as _payload_sha256

        self._ensure_change_log_sha_aliases_table()
        # Bounded batches: large archives with repeated payloads can OOM if
        # every row is loaded at once. Advance the cursor before processing
        # because the loop may delete rows (issue #25 Copilot R6).
        batch_size = 500
        last_seq = 0
        updated = 0
        while True:
            rows = self._conn.execute(
                """
                SELECT seq, device_id, entity, entity_key, payload_json, payload_sha256
                FROM change_log
                WHERE seq > ?
                ORDER BY seq ASC
                LIMIT ?
                """,
                (last_seq, batch_size),
            ).fetchall()
            if not rows:
                break
            last_seq = int(rows[-1]["seq"])
            for r in rows:
                try:
                    payload = json.loads(r["payload_json"] or "{}")
                except (TypeError, json.JSONDecodeError):
                    continue
                if not isinstance(payload, dict):
                    continue
                new_sha = _payload_sha256(payload)
                old_sha = str(r["payload_sha256"] or "")
                if new_sha == old_sha:
                    continue
                clash = self._conn.execute(
                    """
                    SELECT 1 FROM change_log
                    WHERE device_id=? AND entity=? AND entity_key=? AND payload_sha256=?
                      AND seq!=?
                    """,
                    (r["device_id"], r["entity"], r["entity_key"], new_sha, r["seq"]),
                ).fetchone()
                if clash:
                    # A→B→A returns (message_version *and* directory) share a
                    # canonical identity with the first A. Prefer keeping the later
                    # transition by salting with the row HLC (issue #25 Copilot R3/R5).
                    hlc_row = self._conn.execute(
                        "SELECT hlc FROM change_log WHERE seq=?",
                        (r["seq"],),
                    ).fetchone()
                    hlc_val = (
                        str(hlc_row["hlc"] or r["seq"]) if hlc_row else str(r["seq"])
                    )
                    salted = hashlib.sha256(f"{new_sha}|{hlc_val}".encode()).hexdigest()
                    still = self._conn.execute(
                        """
                        SELECT 1 FROM change_log
                        WHERE device_id=? AND entity=? AND entity_key=?
                          AND payload_sha256=? AND seq!=?
                        """,
                        (
                            r["device_id"],
                            r["entity"],
                            r["entity_key"],
                            salted,
                            r["seq"],
                        ),
                    ).fetchone()
                    if still:
                        # Alias legacy transport hash to the surviving canonical
                        # row before deleting, so peer replay stays idempotent (R5).
                        self.record_change_log_sha_alias(
                            device_id=str(r["device_id"]),
                            entity=str(r["entity"]),
                            entity_key=str(r["entity_key"]),
                            old_sha=old_sha,
                            new_sha=new_sha,
                        )
                        self._conn.execute(
                            "DELETE FROM change_log WHERE seq=?", (r["seq"],)
                        )
                        updated += 1
                        continue
                    new_sha = salted
                self._conn.execute(
                    "UPDATE change_log SET payload_sha256=? WHERE seq=?",
                    (new_sha, r["seq"]),
                )
                # Keep the pre-rehash transport id so peer replay of old bundles
                # still hits has_change_log (issue #25 Copilot R4).
                self.record_change_log_sha_alias(
                    device_id=str(r["device_id"]),
                    entity=str(r["entity"]),
                    entity_key=str(r["entity_key"]),
                    old_sha=old_sha,
                    new_sha=new_sha,
                )
                updated += 1
        return updated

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
                new_sha = self.resolve_content_sha256(
                    channel_id, ts, old_sha, remap=remap
                )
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
                salted = hashlib.sha256(
                    f"{new_payload_sha}|{hlc_val}".encode()
                ).hexdigest()
                still = self._conn.execute(
                    """
                    SELECT 1 FROM change_log
                    WHERE device_id=? AND entity=? AND entity_key=?
                      AND payload_sha256=? AND seq!=?
                    """,
                    (r["device_id"], entity, new_key, salted, r["seq"]),
                ).fetchone()
                if still:
                    self._conn.execute(
                        "DELETE FROM change_log WHERE seq=?", (r["seq"],)
                    )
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

    def canonicalize_change_log_row(self, row: dict[str, Any]) -> dict[str, Any]:
        """Return a change_log row with message hashes rewritten for export."""
        entity = str(row.get("entity") or "")
        if entity not in {"message_version", "sighting"}:
            return row
        payload = row.get("payload_json")
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except (TypeError, json.JSONDecodeError):
                return row
        if not isinstance(payload, dict):
            return row
        from slack_cache_mcp.ingest.hashing import content_sha256 as _content_sha256
        from slack_cache_mcp.sync.outbox import payload_sha256 as _payload_sha256

        channel_id = str(payload.get("channel_id") or "")
        ts = str(payload.get("ts") or "")
        old_sha = str(payload.get("content_sha256") or "")
        if not channel_id or not ts or not old_sha:
            return row
        new_payload = dict(payload)
        if entity == "message_version":
            raw = payload.get("raw") if isinstance(payload.get("raw"), dict) else {}
            if not isinstance(raw, dict):
                raw = {}
            new_sha = _content_sha256(raw)
            new_key = f"{channel_id}|{ts}|{new_sha}"
        else:
            new_sha = self.resolve_content_sha256(channel_id, ts, old_sha)
            device = str(payload.get("device_id") or row.get("device_id") or "")
            source = str(payload.get("source") or "sync")
            new_key = f"{channel_id}|{ts}|{new_sha}|{device}|{source}"
        if new_sha == old_sha:
            return row
        new_payload["content_sha256"] = new_sha
        out = dict(row)
        out["entity_key"] = new_key
        out["payload_json"] = new_payload
        out["payload_sha256"] = _payload_sha256(new_payload)
        return out

    def get_sync_cursor(self, peer: str, direction: str) -> str | None:
        row = self._conn.execute(
            "SELECT cursor FROM sync_cursors WHERE peer=? AND direction=?",
            (peer, direction),
        ).fetchone()
        return str(row["cursor"]) if row else None

    def set_sync_cursor(self, peer: str, direction: str, cursor: str) -> None:
        self._conn.execute(
            """
            INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(peer, direction) DO UPDATE SET
              cursor=excluded.cursor,
              updated_at=excluded.updated_at
            """,
            (peer, direction, cursor, _utc_now()),
        )
        self._conn.commit()

    def cas_sync_cursor(
        self,
        peer: str,
        direction: str,
        *,
        expected: str,
        new: str,
    ) -> bool:
        """Compare-and-swap a sync cursor under ``BEGIN IMMEDIATE``.

        Returns True when the cursor was updated from ``expected`` to ``new``.
        Missing rows are treated as ``expected == "0"``.
        """
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT cursor FROM sync_cursors WHERE peer=? AND direction=?",
                (peer, direction),
            ).fetchone()
            current = str(row["cursor"]) if row else "0"
            if current != expected:
                self._conn.execute("ROLLBACK")
                return False
            now = _utc_now()
            self._conn.execute(
                """
                INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(peer, direction) DO UPDATE SET
                  cursor=excluded.cursor,
                  updated_at=excluded.updated_at
                """,
                (peer, direction, new, now),
            )
            self._conn.commit()
            return True
        except Exception:
            with contextlib.suppress(Exception):
                self._conn.execute("ROLLBACK")
            raise

    def bump_sync_cursor_max(self, peer: str, direction: str, cursor: str) -> str:
        """Atomically keep the numeric max of the existing cursor and ``cursor``."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT cursor FROM sync_cursors WHERE peer=? AND direction=?",
                (peer, direction),
            ).fetchone()
            prev = int(str(row["cursor"])) if row else 0
            nxt = max(prev, int(cursor))
            now = _utc_now()
            self._conn.execute(
                """
                INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(peer, direction) DO UPDATE SET
                  cursor=excluded.cursor,
                  updated_at=excluded.updated_at
                """,
                (peer, direction, str(nxt), now),
            )
            self._conn.commit()
            return str(nxt)
        except Exception:
            with contextlib.suppress(Exception):
                self._conn.execute("ROLLBACK")
            raise

    def list_sync_cursors(self) -> list[dict[str, str]]:
        """Return push/pull watermarks (counts/ids only — no message text)."""
        rows = self._conn.execute(
            """
            SELECT peer, direction, cursor, updated_at
            FROM sync_cursors
            ORDER BY peer, direction
            """
        ).fetchall()
        return [
            {
                "peer": str(r["peer"]),
                "direction": str(r["direction"]),
                "cursor": str(r["cursor"]),
                "updated_at": str(r["updated_at"]),
            }
            for r in rows
        ]

    def change_log_count(self) -> int:
        return int(self._conn.execute("SELECT COUNT(*) AS c FROM change_log").fetchone()["c"])

    def has_change_log(
        self,
        *,
        device_id: str,
        entity: str,
        entity_key: str,
        payload_sha256: str,
    ) -> bool:
        row = self._conn.execute(
            """
            SELECT 1 FROM change_log
            WHERE device_id=? AND entity=? AND entity_key=? AND payload_sha256=?
            """,
            (device_id, entity, entity_key, payload_sha256),
        ).fetchone()
        if row is not None:
            return True
        # Pre-v11 transport hashes rewritten by canonical rehash.
        self._ensure_change_log_sha_aliases_table()
        alias = self._conn.execute(
            """
            SELECT 1 FROM change_log_sha_aliases
            WHERE device_id=? AND entity=? AND entity_key=? AND old_sha=?
            """,
            (device_id, entity, entity_key, payload_sha256),
        ).fetchone()
        return alias is not None

    def insert_change_log_row(
        self,
        *,
        hlc: str,
        device_id: str,
        entity: str,
        entity_key: str,
        op: str,
        payload: dict[str, Any],
        payload_sha256: str,
        commit: bool = True,
    ) -> bool:
        """Insert outbox row. Returns True if a new row was written.

        HLC is forced strictly monotonic in ``seq`` order: max(previous+1, now).
        """
        from slack_cache_mcp.desktop.sanitize import sanitize

        clean = sanitize(payload)
        if not isinstance(clean, dict):
            raise TypeError("change_log payload must sanitize to a dict")
        payload_json = json.dumps(clean, sort_keys=True, ensure_ascii=False)
        # Per-device monotonicity (issue #25 P2-2): do not force HLC past peer rows.
        prev = self._conn.execute(
            "SELECT hlc FROM change_log WHERE device_id=? ORDER BY seq DESC LIMIT 1",
            (device_id,),
        ).fetchone()
        prev_hlc = str(prev["hlc"]) if prev else None
        hlc = _ensure_hlc_after(hlc, prev_hlc)
        cur = self._conn.execute(
            """
            INSERT OR IGNORE INTO change_log(
              hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (hlc, device_id, entity, entity_key, op, payload_json, payload_sha256),
        )
        if commit:
            self._conn.commit()
        return cur.rowcount > 0

    def delete_incomplete_local_message_outbox(self, device_id: str) -> int:
        """Drop legacy stub message_version outbox rows missing full content fields."""
        # json_type is NULL only when the path is absent — matches ``"k" in payload``
        # (including when the value is JSON null). Require json_valid + object so
        # malformed JSON and arrays/scalars are preserved (not aborted / deleted).
        # One DELETE avoids loading ~all message_version payloads into Python.
        # DELETE always opens a write txn; close it on the no-op path when we
        # started it, so a covered backfill cannot leave the writer lock held.
        started_here = not self._conn.in_transaction
        cur = self._conn.execute(
            """
            DELETE FROM change_log
            WHERE device_id=? AND entity='message_version'
              AND json_valid(payload_json)
              AND json_type(payload_json) = 'object'
              AND (
                json_type(payload_json, '$.text') IS NULL
                OR json_type(payload_json, '$.raw') IS NULL
                OR json_type(payload_json, '$.workspace_key') IS NULL
              )
            """,
            (device_id,),
        )
        deleted = int(cur.rowcount or 0)
        if deleted:
            self._conn.commit()
        elif started_here and self._conn.in_transaction:
            self._conn.rollback()
        return deleted

    def _has_entity_outbox(self, device_id: str, entity: str, entity_key: str) -> bool:
        row = self._conn.execute(
            """
            SELECT 1 FROM change_log
            WHERE device_id=? AND entity=? AND entity_key=?
            LIMIT 1
            """,
            (device_id, entity, entity_key),
        ).fetchone()
        return row is not None

    @staticmethod
    def _payloads_cover_fields(
        payloads: list[dict[str, Any]],
        required: dict[str, Any],
    ) -> bool:
        """True when union of payloads carries every non-null required field."""
        if not payloads:
            return False
        merged: dict[str, Any] = {}
        for payload in payloads:
            for key, value in payload.items():
                if value is not None:
                    merged[key] = value
        for key, value in required.items():
            if value is not None and merged.get(key) is None:
                return False
        return True

    def _outbox_covers_fields(
        self,
        device_id: str,
        entity: str,
        entity_key: str,
        required: dict[str, Any],
    ) -> bool:
        """True when union of outbox payloads already carries every non-null required field."""
        rows = self._conn.execute(
            """
            SELECT payload_json FROM change_log
            WHERE device_id=? AND entity=? AND entity_key=?
            """,
            (device_id, entity, entity_key),
        ).fetchall()
        payloads: list[dict[str, Any]] = []
        for row in rows:
            parsed = _loads_dict(row["payload_json"], default=None)
            if parsed is not None:
                payloads.append(parsed)
        return self._payloads_cover_fields(payloads, required)

    def backfill_outbox(self, *, device_id: str, hlc: str) -> dict[str, int]:
        """Write missing sanitized outbox facts from archive tables (M4→M5 upgrade).

        Preserves each row's original ``updated_hlc`` (falling back to ``hlc`` only
        when absent) so backfill cannot reauthor stale directory facts ahead of
        peer observations. Skips entity keys that already have any outbox row.
        """

        policy = self.get_meta("field_hlcs_policy")
        emit_clock_repair = policy in (
            "v8-pending-outbox-purge",
            "v7-pending-outbox-purge",
            "v6-pending-outbox-purge",
            "v5-pending-outbox-purge",
        )
        if emit_clock_repair:
            # Drop fabricated local directory facts; peer markers stay for idempotency.
            # Keep policy as *-pending until rebuild finishes so a crash retries with
            # clock_repair authority instead of ordinary backfill.
            self._conn.execute(
                """
                DELETE FROM change_log
                WHERE device_id=? AND entity IN ('workspace', 'channel', 'user')
                """,
                (device_id,),
            )
            self._conn.execute(
                """
                UPDATE sync_cursors SET cursor='0', updated_at=?
                WHERE direction='push'
                """,
                (_utc_now(),),
            )
            self._conn.execute(
                """
                INSERT INTO sync_cursors(peer, direction, cursor, updated_at)
                VALUES ('folder', 'push', '0', ?)
                ON CONFLICT(peer, direction) DO UPDATE SET
                  cursor='0', updated_at=excluded.updated_at
                """,
                (_utc_now(),),
            )
            self._conn.commit()

        self.delete_incomplete_local_message_outbox(device_id)
        counts = {
            "workspaces": 0,
            "channels": 0,
            "users": 0,
            "message_versions": 0,
            "sightings": 0,
        }

        def _row_hlc(row: Any, fallback: str) -> str:
            try:
                value = row["updated_hlc"]
            except (KeyError, IndexError, TypeError):
                value = None
            return str(value) if value else fallback

        # Prefetch associations + directory outbox payloads once (avoid N+1 scans).
        # ORDER BY keeps alias/workspace lists name-stable for canonical identity
        # (insertion order would spuriously rehash unchanged directory facts).
        channel_ws: dict[str, list[str]] = {}
        for row in self._conn.execute(
            """
            SELECT channel_id, workspace_key FROM channel_workspaces
            ORDER BY channel_id, workspace_key
            """
        ).fetchall():
            channel_ws.setdefault(str(row["channel_id"]), []).append(str(row["workspace_key"]))
        channel_aliases: dict[str, list[dict[str, Any]]] = {}
        for row in self._conn.execute(
            """
            SELECT channel_id, name, first_seen FROM channel_aliases
            ORDER BY channel_id, name
            """
        ).fetchall():
            channel_aliases.setdefault(str(row["channel_id"]), []).append(
                {"name": row["name"], "first_seen": row["first_seen"]}
            )
        user_ws: dict[str, list[str]] = {}
        for row in self._conn.execute(
            """
            SELECT user_id, workspace_key FROM user_workspaces
            ORDER BY user_id, workspace_key
            """
        ).fetchall():
            user_ws.setdefault(str(row["user_id"]), []).append(str(row["workspace_key"]))
        channel_primary_ws = {
            str(row["channel_id"]): str(row["workspace_key"] or "unknown")
            for row in self._conn.execute(
                "SELECT channel_id, workspace_key FROM channels"
            ).fetchall()
        }
        outbox_payloads: dict[tuple[str, str], list[dict[str, Any]]] = {}
        outbox_keys: set[tuple[str, str]] = set()
        # Directory payloads only — message/sighting outboxes can be huge; key set is enough.
        for row in self._conn.execute(
            """
            SELECT entity, entity_key, payload_json FROM change_log
            WHERE device_id=? AND entity IN ('workspace', 'channel', 'user')
            """,
            (device_id,),
        ).fetchall():
            entity = str(row["entity"])
            entity_key = str(row["entity_key"])
            outbox_keys.add((entity, entity_key))
            payload = _loads_dict(row["payload_json"], default=None)
            if payload is not None:
                outbox_payloads.setdefault((entity, entity_key), []).append(payload)
        for row in self._conn.execute(
            """
            SELECT entity, entity_key FROM change_log
            WHERE device_id=? AND entity IN ('message_version', 'sighting')
            """,
            (device_id,),
        ).fetchall():
            outbox_keys.add((str(row["entity"]), str(row["entity_key"])))

        for r in self._conn.execute("SELECT * FROM workspaces").fetchall():
            required = {
                "team_id": r["team_id"],
                "enterprise_id": r["enterprise_id"],
                "name": r["name"],
                "domain": r["domain"],
                "self_user_id": r["self_user_id"],
            }
            payloads = outbox_payloads.get(("workspace", str(r["workspace_key"])), [])
            if self._payloads_cover_fields(payloads, required):
                continue
            ws = Workspace(
                workspace_key=r["workspace_key"],
                team_id=r["team_id"],
                enterprise_id=r["enterprise_id"],
                name=r["name"],
                domain=r["domain"],
                self_user_id=r["self_user_id"],
                self_is_guest=bool(r["self_is_guest"]),
                raw=_loads_dict(r["raw_json"]) or {},
            )
            # Export only known clocks — never invent row HLC for unclocked fields.
            field_hlcs = {
                k: v
                for k, v in _load_field_hlcs(r["field_hlcs_json"]).items()
                if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
            }
            if self.append_entity_change(
                hlc=_row_hlc(r, hlc),
                device_id=device_id,
                entity="workspace",
                entity_key=ws.workspace_key,
                payload={
                    "workspace_key": ws.workspace_key,
                    "team_id": ws.team_id,
                    "enterprise_id": ws.enterprise_id,
                    "name": ws.name,
                    "domain": ws.domain,
                    "self_user_id": ws.self_user_id,
                    "self_is_guest": ws.self_is_guest,
                    "raw": ws.raw,
                    "first_seen": r["first_seen"],
                    "last_seen": r["last_seen"],
                    "field_hlcs": field_hlcs,
                    "clock_epoch": self.directory_clock_epoch(),
                    **({"clock_repair": True} if emit_clock_repair else {}),
                },
            ):
                counts["workspaces"] += 1
                outbox_keys.add(("workspace", ws.workspace_key))
        for r in self._conn.execute("SELECT * FROM channels").fetchall():
            required = {
                "workspace_key": r["workspace_key"],
                "context_team_id": r["context_team_id"],
                "name": r["name"],
                "topic": r["topic"],
                "purpose": r["purpose"],
                "im_user_id": r["im_user_id"],
            }
            channel_id = str(r["channel_id"])
            ws_keys = channel_ws.get(channel_id, [])
            aliases = channel_aliases.get(channel_id, [])
            payloads = outbox_payloads.get(("channel", channel_id), [])
            # Union coverage: every workspace/alias (with earliest first_seen) must appear.
            covered_ws: set[str] = set()
            covered_alias_seen: dict[str, str] = {}
            has_string_aliases = False
            for payload in payloads:
                if isinstance(payload.get("workspace_key"), str):
                    covered_ws.add(payload["workspace_key"])
                for wk in payload.get("workspace_keys") or []:
                    if isinstance(wk, str):
                        covered_ws.add(wk)
                for alias in payload.get("alias_records") or []:
                    if isinstance(alias, dict) and isinstance(alias.get("name"), str):
                        name = alias["name"]
                        seen = str(alias.get("first_seen") or "")
                        prev = covered_alias_seen.get(name)
                        if prev is None or (seen and (not prev or seen < prev)):
                            covered_alias_seen[name] = seen
                if any(isinstance(a, str) for a in (payload.get("aliases") or [])):
                    has_string_aliases = True
            aliases_covered = has_string_aliases or not aliases
            for alias in aliases:
                name = alias["name"]
                want = str(alias["first_seen"] or "")
                got = covered_alias_seen.get(name)
                if got is None or (want and (not got or got > want)):
                    aliases_covered = False
                    break
            if (
                self._payloads_cover_fields(payloads, required)
                and set(ws_keys).issubset(covered_ws)
                and aliases_covered
            ):
                continue
            ch = Channel(
                channel_id=r["channel_id"],
                workspace_key=r["workspace_key"],
                context_team_id=r["context_team_id"],
                name=r["name"],
                kind=r["kind"],
                is_ext_shared=bool(r["is_ext_shared"]),
                is_archived=bool(r["is_archived"]),
                is_member=bool(r["is_member"]),
                topic=r["topic"],
                purpose=r["purpose"],
                im_user_id=r["im_user_id"],
                raw=_loads_dict(r["raw_json"]) or {},
            )
            field_hlcs = {
                k: v
                for k, v in _load_field_hlcs(r["field_hlcs_json"]).items()
                if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
            }
            if self.append_entity_change(
                hlc=_row_hlc(r, hlc),
                device_id=device_id,
                entity="channel",
                entity_key=ch.channel_id,
                payload={
                    "channel_id": ch.channel_id,
                    "workspace_key": ch.workspace_key,
                    "workspace_keys": ws_keys,
                    "aliases": [a["name"] for a in aliases],
                    "alias_records": aliases,
                    "context_team_id": ch.context_team_id,
                    "name": ch.name,
                    "kind": ch.kind,
                    "is_ext_shared": ch.is_ext_shared,
                    "is_archived": ch.is_archived,
                    "is_member": ch.is_member,
                    "topic": ch.topic,
                    "purpose": ch.purpose,
                    "im_user_id": ch.im_user_id,
                    "raw": ch.raw,
                    "first_seen": r["first_seen"],
                    "last_seen": r["last_seen"],
                    "field_hlcs": field_hlcs,
                    "clock_epoch": self.directory_clock_epoch(),
                    **({"clock_repair": True} if emit_clock_repair else {}),
                },
            ):
                counts["channels"] += 1
                outbox_keys.add(("channel", ch.channel_id))
        for r in self._conn.execute("SELECT * FROM users").fetchall():
            required = {
                "name": r["name"],
                "real_name": r["real_name"],
                "display_name": r["display_name"],
                "title": r["title"],
                "tz": r["tz"],
                "team_id": r["team_id"],
            }
            user_id = str(r["user_id"])
            ws_keys = user_ws.get(user_id, [])
            required_with_assoc = {
                **required,
                "workspace_keys": ws_keys or None,
            }
            payloads = outbox_payloads.get(("user", user_id), [])
            if self._payloads_cover_fields(payloads, required_with_assoc):
                # Association coverage: every workspace_key must appear in some payload.
                covered_user_ws: set[str] = set()
                for payload in payloads:
                    if isinstance(payload.get("workspace_key"), str):
                        covered_user_ws.add(payload["workspace_key"])
                    for wk in payload.get("workspace_keys") or []:
                        if isinstance(wk, str):
                            covered_user_ws.add(wk)
                if set(ws_keys).issubset(covered_user_ws):
                    continue
            user = User(
                user_id=r["user_id"],
                team_id=r["team_id"],
                name=r["name"],
                real_name=r["real_name"],
                display_name=r["display_name"],
                title=r["title"],
                email=None,
                is_bot=bool(r["is_bot"]),
                is_deleted=bool(r["is_deleted"]),
                is_restricted=bool(r["is_restricted"]),
                is_ultra_restricted=bool(r["is_ultra_restricted"]),
                is_external=bool(r["is_external"]),
                tz=r["tz"],
                raw=_loads_dict(r["raw_json"]) or {},
                workspace_key=ws_keys[0] if ws_keys else None,
            )
            field_hlcs = {
                k: v
                for k, v in _load_field_hlcs(r["field_hlcs_json"]).items()
                if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
            }
            if self.append_entity_change(
                hlc=_row_hlc(r, hlc),
                device_id=device_id,
                entity="user",
                entity_key=user.user_id,
                payload={
                    "user_id": user.user_id,
                    "team_id": user.team_id,
                    "name": user.name,
                    "real_name": user.real_name,
                    "display_name": user.display_name,
                    "title": user.title,
                    "email": None,
                    "is_bot": user.is_bot,
                    "is_deleted": user.is_deleted,
                    "is_restricted": user.is_restricted,
                    "is_ultra_restricted": user.is_ultra_restricted,
                    "is_external": user.is_external,
                    "tz": user.tz,
                    "raw": user.raw,
                    "workspace_key": user.workspace_key,
                    "workspace_keys": ws_keys,
                    "first_seen": r["first_seen"],
                    "last_seen": r["last_seen"],
                    "field_hlcs": field_hlcs,
                    "clock_epoch": self.directory_clock_epoch(),
                    **({"clock_repair": True} if emit_clock_repair else {}),
                },
            ):
                counts["users"] += 1
                outbox_keys.add(("user", user.user_id))
        for r in self._conn.execute("SELECT * FROM message_versions").fetchall():
            entity_key = f"{r['channel_id']}|{r['ts']}|{r['content_sha256']}"
            if ("message_version", entity_key) in outbox_keys:
                continue
            workspace_key = channel_primary_ws.get(str(r["channel_id"]), "unknown")
            raw = _loads_dict(r["raw_json"]) or {}
            payload = {
                "channel_id": r["channel_id"],
                "ts": r["ts"],
                "workspace_key": workspace_key,
                "content_sha256": r["content_sha256"],
                "edited_ts": r["edited_ts"],
                "is_deletion": bool(r["is_deletion"]),
                "is_partial": bool(r["is_partial"]),
                "source_rank": r["source_rank"],
                "user_id": r["user_id"],
                "thread_ts": r["thread_ts"],
                "subtype": r["subtype"],
                "text": r["text"],
                "search_text": r["search_text"],
                "raw": raw,
                "source": "backfill",
                "first_seen": r["first_seen"],
                "last_seen": r["last_seen"],
            }
            if self.append_entity_change(
                hlc=hlc,
                device_id=device_id,
                entity="message_version",
                entity_key=entity_key,
                payload=payload,
            ):
                counts["message_versions"] += 1
                outbox_keys.add(("message_version", entity_key))
        for r in self._conn.execute(
            """
            SELECT * FROM message_sightings
            WHERE device_id=?
            """,
            (device_id,),
        ).fetchall():
            sighting_key = (
                f"{r['channel_id']}|{r['ts']}|{r['content_sha256']}|{r['device_id']}|{r['source']}"
            )
            if ("sighting", sighting_key) in outbox_keys:
                continue
            if self.append_entity_change(
                hlc=hlc,
                device_id=device_id,
                entity="sighting",
                entity_key=sighting_key,
                payload={
                    "channel_id": r["channel_id"],
                    "ts": r["ts"],
                    "content_sha256": r["content_sha256"],
                    "device_id": r["device_id"],
                    "source": r["source"],
                    "first_seen": r["first_seen"],
                    "last_seen": r["last_seen"],
                    "snapshot_id": r["last_snapshot_id"] or r["first_snapshot_id"] or "backfill",
                    "state_sha256": r["last_state_sha256"] or "backfill",
                },
            ):
                counts["sightings"] += 1
                outbox_keys.add(("sighting", sighting_key))
        if emit_clock_repair:
            self.set_meta("field_hlcs_policy", "v8-epoch-repair", commit=True)
        return counts

    def list_change_log_since(self, *, device_id: str, since_seq: int) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            """
            SELECT seq, hlc, device_id, entity, entity_key, op, payload_json, payload_sha256
            FROM change_log
            WHERE device_id=? AND seq > ?
            ORDER BY seq ASC
            """,
            (device_id, since_seq),
        ).fetchall()
        return [dict(r) for r in rows]

    def _export_corrective_selection_watermarks(
        self,
        *,
        channel_id: str,
        ts: str,
        exclude_sha: str,
        device_id: str,
        hlc: str,
        workspace_key: str | None,
    ) -> None:
        """Re-export sibling versions whose live last_seen exceeds outbox tip.

        Solo restamps do not salt (R8 #2). When a rival version first arrives,
        previously suppressed watermark advances on siblings become
        selection-relevant for peers and must be exported (R9 #2).
        """
        siblings = self._conn.execute(
            """
            SELECT content_sha256, edited_ts, is_deletion, is_partial, source_rank,
                   user_id, thread_ts, subtype, text, search_text, raw_json,
                   reply_count, latest_reply, first_seen, last_seen
            FROM message_versions
            WHERE channel_id=? AND ts=? AND content_sha256!=?
            """,
            (channel_id, ts, exclude_sha),
        ).fetchall()
        if not siblings:
            return
        # Prefetch tip payloads for all siblings (avoids N+1 tip lookups).
        # Latest row per key only — salted watermark history can be large.
        entity_keys = [f"{channel_id}|{ts}|{sib['content_sha256']}" for sib in siblings]
        tip_by_key: dict[str, dict[str, Any]] = {}
        placeholders = ",".join("?" for _ in entity_keys)
        tip_rows = self._conn.execute(
            f"""
            SELECT c.entity_key, c.payload_json, c.seq
            FROM change_log c
            INNER JOIN (
              SELECT entity_key, MAX(seq) AS max_seq
              FROM change_log
              WHERE device_id=? AND entity='message_version'
                AND entity_key IN ({placeholders})
              GROUP BY entity_key
            ) latest
              ON c.entity_key = latest.entity_key AND c.seq = latest.max_seq
            WHERE c.device_id=? AND c.entity='message_version'
            """,
            (device_id, *entity_keys, device_id),
        ).fetchall()
        for tip in tip_rows:
            tip_by_key[str(tip["entity_key"])] = _loads_dict(tip["payload_json"]) or {}
        for sib in siblings:
            sha = str(sib["content_sha256"])
            # Prefer live sighting watermark over MV.last_seen which may still
            # hold a historical harvest maximum (R11 #2).
            live_ls = self.live_selection_last_seen(channel_id, ts, sha) or str(
                sib["last_seen"] or ""
            )
            if not live_ls:
                continue
            entity_key = f"{channel_id}|{ts}|{sha}"
            tip_payload = tip_by_key.get(entity_key)
            if tip_payload is None:
                # Peer-only sibling: this device never exported it — do not
                # mint a locally authored corrective tip (R12 #3).
                continue
            exported_ls = str(tip_payload.get("last_seen") or "")
            if exported_ls and live_ls <= exported_ls:
                continue
            # Provenance of the sighting that produced live_ls — not the old
            # outbox tip source. Historical-first then live must export as live;
            # live-first then historical restamp stays historical and is
            # suppressed by append_entity_change (R10 #1).
            sight = self._conn.execute(
                """
                SELECT source FROM message_sightings
                WHERE channel_id=? AND ts=? AND content_sha256=? AND last_seen=?
                ORDER BY CASE WHEN source LIKE '%historical%' THEN 1 ELSE 0 END,
                         sightings DESC
                LIMIT 1
                """,
                (channel_id, ts, sha, live_ls),
            ).fetchone()
            if sight is not None and sight["source"]:
                wm_source = str(sight["source"])
            else:
                wm_source = str(tip_payload.get("source") or "redux.messages")
            # Do not export a corrective that is still purely historical.
            if "historical" in wm_source:
                continue
            raw = _loads_dict(sib["raw_json"]) or {}
            # Prefer persisted version users (incl. explicit empty) over a
            # stale outbox tip list that may predate a peer reply-meta update
            # (R13 #1).
            if isinstance(raw.get("reply_users"), list):
                reply_users = list(raw["reply_users"])
            elif isinstance(tip_payload.get("reply_users"), list):
                reply_users = list(tip_payload["reply_users"])
            else:
                reply_users = []
            raw = dict(raw)
            raw["reply_users"] = reply_users
            payload = {
                "channel_id": channel_id,
                "ts": ts,
                "workspace_key": workspace_key or tip_payload.get("workspace_key"),
                "content_sha256": sha,
                "edited_ts": sib["edited_ts"],
                "is_deletion": bool(sib["is_deletion"]),
                "is_partial": bool(sib["is_partial"]),
                "source_rank": int(sib["source_rank"] or 0),
                "user_id": sib["user_id"],
                "thread_ts": sib["thread_ts"],
                "subtype": sib["subtype"],
                "text": sib["text"],
                "search_text": sib["search_text"],
                "raw": raw,
                "source": wm_source,
                "reply_count": sib["reply_count"],
                "latest_reply": sib["latest_reply"],
                "reply_users": reply_users,
                "first_seen": sib["first_seen"],
                "last_seen": live_ls,
                # Watermark-only: do not invent thread observations on apply (R14 #4).
                "selection_watermark_only": True,
            }
            self.append_entity_change(
                hlc=hlc,
                device_id=device_id,
                entity="message_version",
                entity_key=entity_key,
                payload=payload,
                commit=False,
            )

    def append_entity_change(
        self,
        *,
        hlc: str,
        device_id: str,
        entity: str,
        entity_key: str,
        payload: dict[str, Any],
        op: str = "upsert",
        commit: bool = True,
    ) -> bool:

        from slack_cache_mcp.desktop.sanitize import sanitize
        from slack_cache_mcp.sync.outbox import (
            canonical_payload_identity as _canonical_identity,
        )
        from slack_cache_mcp.sync.outbox import payload_sha256 as _payload_sha256

        clean = sanitize(payload)
        if not isinstance(clean, dict):
            raise TypeError("change_log payload must sanitize to a dict")
        # Identity excludes volatile watermarks / __meta__ / source flips (issue #25 P1-2).
        # Sighting last_seen stays volatile by design (R1-11 / R20 #11 decline):
        # salting advances would restore message×cycle outbox growth.
        sha = _payload_sha256(clean)
        # A→B→A returns: salt the first time a prior identity comes back after an
        # intervening fact. Replays of an already-completed return (common on
        # IDB historical re-harvest) must not mint new salted rows.
        # Directory entities (user/channel/workspace) need the same ABA salt —
        # their hashes also ignore last_seen, so is_deleted false→true→false
        # would otherwise INSERT OR IGNORE as a duplicate (R11 #1).
        if entity in ("message_version", "user", "channel", "workspace"):
            # Newest-first: idle same-identity cycles need only the tip row;
            # load full history only when a transition may need salting (R5).
            latest_row = self._conn.execute(
                """
                SELECT payload_json, payload_sha256 FROM change_log
                WHERE device_id=? AND entity=? AND entity_key=?
                ORDER BY seq DESC
                LIMIT 1
                """,
                (device_id, entity, entity_key),
            ).fetchone()
            if latest_row is not None:
                clean_id = _canonical_identity(clean)

                def _row_id_from_payload_json(raw: str | None) -> dict[str, Any] | None:
                    # Preserve prior semantics: corrupt JSON → None (not {}).
                    try:
                        payload = json.loads(raw or "{}")
                    except (TypeError, json.JSONDecodeError):
                        return None
                    return (
                        _canonical_identity(payload)
                        if isinstance(payload, dict)
                        else None
                    )

                tip_payload = _loads_dict(latest_row["payload_json"]) or {}
                latest_id = _row_id_from_payload_json(latest_row["payload_json"])

                def _id_core(d: dict[str, Any] | None) -> dict[str, Any] | None:
                    if d is None:
                        return None
                    return {k: v for k, v in d.items() if k != "reply_observation"}

                # Presence/body-only empty reply_observed_at must not identity-
                # downgrade a dated tip (R19 #5). Preserve tip eligibility so
                # selection-watermark advances still salt when rivals exist (R20 #2).
                if (
                    entity == "message_version"
                    and latest_id is not None
                    and _id_core(latest_id) == _id_core(clean_id)
                    and bool(latest_id.get("reply_observation"))
                    and not bool(clean_id.get("reply_observation"))
                ):
                    tip_roa = str(tip_payload.get("reply_observed_at") or "")
                    if tip_roa:
                        clean = dict(clean)
                        clean["reply_observed_at"] = tip_roa
                        sha = _payload_sha256(clean)
                        clean_id = _canonical_identity(clean)
                if latest_id == clean_id and entity != "message_version":
                    # Directory identical tip: drop watermark-only restamps.
                    # Capture cycles refresh last_seen every run (R14 #7);
                    # flag ABA still salts via already_returned below (R11/R12).
                    return False
                if latest_id == clean_id and entity == "message_version":
                    # Selection-only advance: salt when this re-sighting is
                    # selection-relevant for peers (R5/R6), including when the
                    # local winner is already this version (R6 #2). Historical
                    # re-harvest invents fresh stamps — suppress those (R6 #8).
                    src = str(clean.get("source") or "")
                    is_historical = "historical" in src
                    parts = str(entity_key or "").split("|")
                    channel_id = (
                        parts[0] if parts else str(clean.get("channel_id") or "")
                    )
                    ts = (
                        parts[1]
                        if len(parts) > 1
                        else str(clean.get("ts") or "")
                    )
                    this_sha = (
                        parts[2]
                        if len(parts) > 2
                        else str(clean.get("content_sha256") or "")
                    )
                    incoming_ls = str(clean.get("last_seen") or "")
                    if channel_id and ts and this_sha and incoming_ls:
                        if is_historical:
                            # Idle historical restamp — do not grow outbox.
                            return False
                        other = self._conn.execute(
                            """
                            SELECT 1 FROM message_versions
                            WHERE channel_id=? AND ts=? AND content_sha256!=?
                            LIMIT 1
                            """,
                            (channel_id, ts, this_sha),
                        ).fetchone()
                        # Solo versions: do not salt every full-capture restamp —
                        # that restores message×cycle outbox growth (R8 #2).
                        # Winner-changing updates need a local rival (below).
                        if other is None:
                            return False
                        # Salt when the tip watermark advances, even if this
                        # version loses locally — a third device may still need
                        # the advance to beat its own rival (R13 #3 / R14 #3).
                        # Idle same-watermark restamps stay suppressed.
                        old_ls = str(tip_payload.get("last_seen") or "")
                        if old_ls and incoming_ls <= old_ls:
                            return False
                        sha = hashlib.sha256(
                            f"{sha}|ls|{incoming_ls}".encode()
                        ).hexdigest()
                else:
                    hist = self._conn.execute(
                        """
                        SELECT payload_json, payload_sha256 FROM change_log
                        WHERE device_id=? AND entity=? AND entity_key=?
                        ORDER BY seq ASC
                        """,
                        (device_id, entity, entity_key),
                    ).fetchall()
                    seen_other = False
                    already_returned = False
                    prior_same = False
                    # Historical A→B→A→B must not treat the leading A as an
                    # intervening other for B (R15 #1). Live/directory keep the
                    # broader seen_other so ABA harvest replays stay suppressed.
                    src = str(clean.get("source") or "")
                    is_historical = "historical" in src
                    hist_mv_aba = entity == "message_version" and is_historical
                    for row in hist:
                        rid = _row_id_from_payload_json(row["payload_json"])
                        if rid is None:
                            continue
                        if rid == clean_id:
                            prior_same = True
                            if seen_other:
                                already_returned = True
                        elif prior_same or not hist_mv_aba:
                            seen_other = True
                    # Historical replays invent fresh harvest stamps — suppress
                    # already-returned transitions by source identity, not by
                    # harvest-time last_seen (issue #25 Copilot R5).
                    # Live same-second A→B→A→B must still salt when tip differs;
                    # wall-time last_seen is second-resolution and shared across
                    # a cycle (R18 #2 / R22 #1). Idle tip-matching restamps are
                    # handled above (identical-tip branches).
                    if already_returned and latest_id == clean_id:
                        return False
                    if prior_same:
                        sha = hashlib.sha256(f"{sha}|{hlc}".encode()).hexdigest()
        return self.insert_change_log_row(
            hlc=hlc,
            device_id=device_id,
            entity=entity,
            entity_key=entity_key,
            op=op,
            payload=clean,
            payload_sha256=sha,
            commit=commit,
        )
