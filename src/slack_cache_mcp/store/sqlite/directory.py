"""SqliteRepository mixin: DirectoryMixin."""
from __future__ import annotations

# Star-imported helpers keep mixin bodies readable.
# ruff: noqa: F403, F405
import json
import sqlite3
from typing import Any

from slack_cache_mcp.domain.models import (
    Channel,
    User,
    Workspace,
)
from slack_cache_mcp.store.sqlite.helpers import *  # noqa: F403


class DirectoryMixin:
    _conn: sqlite3.Connection
    def directory_clock_epoch(self) -> int:
        raw = self.get_meta(_DIRECTORY_CLOCK_EPOCH_META)
        if raw is None:
            return 0
        try:
            return int(raw)
        except (TypeError, ValueError):
            return 0

    def upsert_device(self, device_id: str, label: str, *, public_key: str | None = None) -> None:
        now = _utc_now()
        self._conn.execute(
            """
            INSERT INTO devices(device_id, label, public_key, created_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(device_id) DO UPDATE SET
              label=excluded.label,
              public_key=COALESCE(excluded.public_key, devices.public_key)
            """,
            (device_id, label, public_key, now),
        )
        self._conn.commit()

    def upsert_source(
        self,
        source_id: str,
        device_id: str,
        kind: str,
        path_hint: str,
        slack_version: str | None,
    ) -> None:
        now = _utc_now()
        self._conn.execute(
            """
            INSERT INTO sources(source_id, device_id, kind, path_hint, slack_version, first_seen, last_seen)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source_id) DO UPDATE SET
              last_seen=excluded.last_seen,
              slack_version=COALESCE(excluded.slack_version, sources.slack_version)
            """,
            (source_id, device_id, kind, path_hint, slack_version, now, now),
        )
        self._conn.commit()

    def upsert_workspace(
        self,
        ws: Workspace,
        hlc: str,
        seen_at: str,
        *,
        device_id: str | None = None,
        write_change_log: bool = True,
        hlc_lww: bool = True,
        commit: bool = True,
        incoming_field_hlcs: dict[str, str] | None = None,
        force_fields: bool = False,
        fill_nulls_only: bool = False,
        historical: bool = False,
    ) -> None:
        raw = json.dumps(ws.raw, ensure_ascii=False)
        _ = hlc_lww  # always maintain per-field clocks
        existing = self._conn.execute(
            "SELECT * FROM workspaces WHERE workspace_key=?",
            (ws.workspace_key,),
        ).fetchone()
        if existing is None:
            field_hlcs = _directory_seed_field_hlcs(
                (
                    ("team_id", ws.team_id),
                    ("enterprise_id", ws.enterprise_id),
                    ("name", ws.name),
                    ("domain", ws.domain),
                    ("self_user_id", ws.self_user_id),
                ),
                hlc=hlc,
                incoming_field_hlcs=incoming_field_hlcs,
                fill_nulls_only=fill_nulls_only,
            )
            self._conn.execute(
                """
                INSERT INTO workspaces(
                  workspace_key, team_id, enterprise_id, name, domain, self_user_id,
                  self_is_guest, raw_json, first_seen, last_seen, updated_hlc,
                  field_hlcs_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ws.workspace_key,
                    ws.team_id,
                    ws.enterprise_id,
                    ws.name,
                    ws.domain,
                    ws.self_user_id,
                    1 if ws.self_is_guest else 0,
                    raw,
                    seen_at,
                    seen_at,
                    hlc,
                    _dump_field_hlcs(field_hlcs),
                ),
            )
        else:
            field_hlcs = _load_field_hlcs(existing["field_hlcs_json"])
            effective_fill_nulls = fill_nulls_only or (
                historical and not str(existing["updated_hlc"] or "").startswith("0-")
            )

            def _take(field: str, current: Any, incoming: Any) -> Any:
                return _directory_take_field(
                    field_hlcs,
                    field,
                    current,
                    incoming,
                    hlc=hlc,
                    incoming_field_hlcs=incoming_field_hlcs,
                    force_fields=force_fields,
                    effective_fill_nulls=effective_fill_nulls,
                )

            team_id = _take("team_id", existing["team_id"], ws.team_id)
            enterprise_id = _take("enterprise_id", existing["enterprise_id"], ws.enterprise_id)
            name = _take("name", existing["name"], ws.name)
            domain = _take("domain", existing["domain"], ws.domain)
            self_user_id = _take("self_user_id", existing["self_user_id"], ws.self_user_id)
            _directory_apply_repair_hlc(
                field_hlcs,
                force_fields=force_fields,
                effective_fill_nulls=effective_fill_nulls,
                incoming_field_hlcs=incoming_field_hlcs,
            )
            row_wins = _directory_row_wins(
                hlc=hlc,
                existing_updated_hlc=existing["updated_hlc"],
                effective_fill_nulls=effective_fill_nulls,
            )
            self_is_guest = (
                (1 if ws.self_is_guest else 0) if row_wins else existing["self_is_guest"]
            )
            raw_json = raw if row_wins else existing["raw_json"]
            updated_hlc = hlc if row_wins else existing["updated_hlc"]
            self._conn.execute(
                """
                UPDATE workspaces SET
                  team_id=?, enterprise_id=?, name=?, domain=?, self_user_id=?,
                  self_is_guest=?, raw_json=?, last_seen=MAX(last_seen, ?),
                  updated_hlc=?, field_hlcs_json=?
                WHERE workspace_key=?
                """,
                (
                    team_id,
                    enterprise_id,
                    name,
                    domain,
                    self_user_id,
                    self_is_guest,
                    raw_json,
                    seen_at,
                    updated_hlc,
                    _dump_field_hlcs(field_hlcs),
                    ws.workspace_key,
                ),
            )
        if write_change_log and device_id:
            # Emit the merged stored row + its field clocks (not the possibly-losing
            # incoming observation), so peers cannot accept a rejected value@winning clock.
            stored = self._conn.execute(
                "SELECT * FROM workspaces WHERE workspace_key=?",
                (ws.workspace_key,),
            ).fetchone()
            if stored is not None:
                self.append_entity_change(
                    hlc=str(stored["updated_hlc"] or hlc),
                    device_id=device_id,
                    entity="workspace",
                    entity_key=ws.workspace_key,
                    payload={
                        "workspace_key": stored["workspace_key"],
                        "team_id": stored["team_id"],
                        "enterprise_id": stored["enterprise_id"],
                        "name": stored["name"],
                        "domain": stored["domain"],
                        "self_user_id": stored["self_user_id"],
                        "self_is_guest": bool(stored["self_is_guest"]),
                        "raw": json.loads(stored["raw_json"] or "{}"),
                        "first_seen": stored["first_seen"],
                        "last_seen": stored["last_seen"],
                        "field_hlcs": {
                            k: v
                            for k, v in _load_field_hlcs(stored["field_hlcs_json"]).items()
                            if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
                        },
                        "clock_epoch": self.directory_clock_epoch(),
                    },
                )
        if commit:
            self._conn.commit()

    def upsert_channel(
        self,
        ch: Channel,
        hlc: str,
        seen_at: str,
        *,
        device_id: str | None = None,
        write_change_log: bool = True,
        hlc_lww: bool = True,
        commit: bool = True,
        incoming_field_hlcs: dict[str, str] | None = None,
        force_fields: bool = False,
        fill_nulls_only: bool = False,
        associate_workspace: bool = True,
        historical: bool = False,
    ) -> None:
        # Redux stub placeholders must never create/overwrite directory rows or
        # channel_workspaces associations (defense in depth vs extract filter).
        if ch.raw.get("isNonExistent") or ch.raw.get("is_non_existent"):
            return
        raw = json.dumps(ch.raw, ensure_ascii=False)
        _ = hlc_lww  # callers always pass True; non-HLC path removed
        existing = self._conn.execute(
            "SELECT * FROM channels WHERE channel_id=?",
            (ch.channel_id,),
        ).fetchone()
        if existing is None:
            # workspace_key is required on insert; seed its clock even when
            # sparse fields below may be null.
            if incoming_field_hlcs is not None:
                field_hlcs = {
                    "workspace_key": incoming_field_hlcs.get(
                        "workspace_key", _UNKNOWN_FIELD_HLC
                    )
                }
            elif fill_nulls_only:
                field_hlcs = {"workspace_key": _UNKNOWN_FIELD_HLC}
            else:
                field_hlcs = {"workspace_key": hlc}
            field_hlcs.update(
                _directory_seed_field_hlcs(
                    (
                        ("name", ch.name),
                        ("topic", ch.topic),
                        ("purpose", ch.purpose),
                        ("im_user_id", ch.im_user_id),
                        ("context_team_id", ch.context_team_id),
                    ),
                    hlc=hlc,
                    incoming_field_hlcs=incoming_field_hlcs,
                    fill_nulls_only=fill_nulls_only,
                )
            )
            self._conn.execute(
                """
                INSERT INTO channels(
                  channel_id, workspace_key, context_team_id, name, kind,
                  is_ext_shared, is_archived, is_member, topic, purpose, im_user_id,
                  raw_json, first_seen, last_seen, updated_hlc, field_hlcs_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ch.channel_id,
                    ch.workspace_key,
                    ch.context_team_id,
                    ch.name,
                    ch.kind,
                    1 if ch.is_ext_shared else 0,
                    1 if ch.is_archived else 0,
                    1 if ch.is_member else 0,
                    ch.topic,
                    ch.purpose,
                    ch.im_user_id,
                    raw,
                    seen_at,
                    seen_at,
                    hlc,
                    _dump_field_hlcs(field_hlcs),
                ),
            )
        else:
            field_hlcs = _load_field_hlcs(existing["field_hlcs_json"])
            effective_fill_nulls = fill_nulls_only or (
                historical and not str(existing["updated_hlc"] or "").startswith("0-")
            )

            def _take(field: str, current: Any, incoming: Any) -> Any:
                return _directory_take_field(
                    field_hlcs,
                    field,
                    current,
                    incoming,
                    hlc=hlc,
                    incoming_field_hlcs=incoming_field_hlcs,
                    force_fields=force_fields,
                    effective_fill_nulls=effective_fill_nulls,
                )

            # workspace_key is required; still LWW by its own field clock so
            # opposite delivery orders converge.
            workspace_key = _take("workspace_key", existing["workspace_key"], ch.workspace_key)
            name = _take("name", existing["name"], ch.name)
            topic = _take("topic", existing["topic"], ch.topic)
            purpose = _take("purpose", existing["purpose"], ch.purpose)
            im_user_id = _take("im_user_id", existing["im_user_id"], ch.im_user_id)
            context_team_id = _take(
                "context_team_id", existing["context_team_id"], ch.context_team_id
            )
            _directory_apply_repair_hlc(
                field_hlcs,
                force_fields=force_fields,
                effective_fill_nulls=effective_fill_nulls,
                incoming_field_hlcs=incoming_field_hlcs,
            )
            # Normal LWW for kind/raw/flags. force_fields may only override when the
            # stored raw is still an isNonExistent stub (do not rewind newer real rows).
            row_wins = _directory_row_wins(
                hlc=hlc,
                existing_updated_hlc=existing["updated_hlc"],
                effective_fill_nulls=effective_fill_nulls,
            )
            if force_fields and not effective_fill_nulls and not row_wins:
                existing_raw = _loads_dict(existing["raw_json"]) or {}
                if existing_raw.get("isNonExistent") or existing_raw.get(
                    "is_non_existent"
                ):
                    row_wins = True
            kind = ch.kind if row_wins else existing["kind"]
            is_ext_shared = (
                (1 if ch.is_ext_shared else 0) if row_wins else existing["is_ext_shared"]
            )
            is_archived = (1 if ch.is_archived else 0) if row_wins else existing["is_archived"]
            is_member = (1 if ch.is_member else 0) if row_wins else existing["is_member"]
            raw_json = raw if row_wins else existing["raw_json"]
            updated_hlc = hlc if row_wins else existing["updated_hlc"]
            self._conn.execute(
                """
                UPDATE channels SET
                  workspace_key=?, context_team_id=?, name=?, kind=?,
                  is_ext_shared=?, is_archived=?, is_member=?,
                  topic=?, purpose=?, im_user_id=?, raw_json=?,
                  last_seen=MAX(last_seen, ?), updated_hlc=?, field_hlcs_json=?
                WHERE channel_id=?
                """,
                (
                    workspace_key,
                    context_team_id,
                    name,
                    kind,
                    is_ext_shared,
                    is_archived,
                    is_member,
                    topic,
                    purpose,
                    im_user_id,
                    raw_json,
                    seen_at,
                    updated_hlc,
                    _dump_field_hlcs(field_hlcs),
                    ch.channel_id,
                ),
            )
        if associate_workspace:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO channel_workspaces(channel_id, workspace_key)
                VALUES (?, ?)
                """,
                (ch.channel_id, ch.workspace_key),
            )
        if ch.name:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO channel_aliases(channel_id, name, first_seen)
                VALUES (?, ?, ?)
                """,
                (ch.channel_id, ch.name, seen_at),
            )
        if write_change_log and device_id:
            stored = self._conn.execute(
                "SELECT * FROM channels WHERE channel_id=?",
                (ch.channel_id,),
            ).fetchone()
            if stored is not None:
                ws_keys = [
                    row["workspace_key"]
                    for row in self._conn.execute(
                        "SELECT workspace_key FROM channel_workspaces WHERE channel_id=?",
                        (ch.channel_id,),
                    ).fetchall()
                ]
                aliases = [
                    {"name": row["name"], "first_seen": row["first_seen"]}
                    for row in self._conn.execute(
                        "SELECT name, first_seen FROM channel_aliases WHERE channel_id=?",
                        (ch.channel_id,),
                    ).fetchall()
                ]
                self.append_entity_change(
                    hlc=str(stored["updated_hlc"] or hlc),
                    device_id=device_id,
                    entity="channel",
                    entity_key=ch.channel_id,
                    payload={
                        "channel_id": stored["channel_id"],
                        "workspace_key": stored["workspace_key"],
                        "observed_workspace_key": ch.workspace_key,
                        "workspace_keys": ws_keys,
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
                        "raw": json.loads(stored["raw_json"] or "{}"),
                        "first_seen": stored["first_seen"],
                        "last_seen": stored["last_seen"],
                        "field_hlcs": {
                            k: v
                            for k, v in _load_field_hlcs(stored["field_hlcs_json"]).items()
                            if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
                        },
                        "clock_epoch": self.directory_clock_epoch(),
                    },
                )
        if commit:
            self._conn.commit()

    def upsert_user(
        self,
        user: User,
        hlc: str,
        seen_at: str,
        *,
        device_id: str | None = None,
        write_change_log: bool = True,
        hlc_lww: bool = True,
        commit: bool = True,
        workspace_keys: list[str] | None = None,
        incoming_field_hlcs: dict[str, str] | None = None,
        force_fields: bool = False,
        fill_nulls_only: bool = False,
        historical: bool = False,
    ) -> None:
        raw = json.dumps(user.raw, ensure_ascii=False)
        _ = hlc_lww  # callers always pass True; non-HLC path removed
        assoc_keys = list(workspace_keys or [])
        if user.workspace_key and user.workspace_key not in assoc_keys:
            assoc_keys.append(user.workspace_key)
        existing = self._conn.execute(
            "SELECT * FROM users WHERE user_id=?",
            (user.user_id,),
        ).fetchone()
        if existing is None:
            field_hlcs = _directory_seed_field_hlcs(
                (
                    ("name", user.name),
                    ("real_name", user.real_name),
                    ("display_name", user.display_name),
                    ("title", user.title),
                    ("tz", user.tz),
                    ("team_id", user.team_id),
                ),
                hlc=hlc,
                incoming_field_hlcs=incoming_field_hlcs,
                fill_nulls_only=fill_nulls_only,
            )
            self._conn.execute(
                """
                INSERT INTO users(
                  user_id, team_id, name, real_name, display_name, title, email,
                  is_bot, is_deleted, is_restricted, is_ultra_restricted, is_external,
                  tz, raw_json, first_seen, last_seen, updated_hlc, field_hlcs_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    user.user_id,
                    user.team_id,
                    user.name,
                    user.real_name,
                    user.display_name,
                    user.title,
                    None,
                    1 if user.is_bot else 0,
                    1 if user.is_deleted else 0,
                    1 if user.is_restricted else 0,
                    1 if user.is_ultra_restricted else 0,
                    1 if user.is_external else 0,
                    user.tz,
                    raw,
                    seen_at,
                    seen_at,
                    hlc,
                    _dump_field_hlcs(field_hlcs),
                ),
            )
        else:
            field_hlcs = _load_field_hlcs(existing["field_hlcs_json"])
            effective_fill_nulls = fill_nulls_only or (
                historical and not str(existing["updated_hlc"] or "").startswith("0-")
            )

            def _take(field: str, current: Any, incoming: Any) -> Any:
                return _directory_take_field(
                    field_hlcs,
                    field,
                    current,
                    incoming,
                    hlc=hlc,
                    incoming_field_hlcs=incoming_field_hlcs,
                    force_fields=force_fields,
                    effective_fill_nulls=effective_fill_nulls,
                )

            name = _take("name", existing["name"], user.name)
            real_name = _take("real_name", existing["real_name"], user.real_name)
            display_name = _take("display_name", existing["display_name"], user.display_name)
            title = _take("title", existing["title"], user.title)
            tz = _take("tz", existing["tz"], user.tz)
            team_id = _take("team_id", existing["team_id"], user.team_id)
            _directory_apply_repair_hlc(
                field_hlcs,
                force_fields=force_fields,
                effective_fill_nulls=effective_fill_nulls,
                incoming_field_hlcs=incoming_field_hlcs,
            )
            row_wins = _directory_row_wins(
                hlc=hlc,
                existing_updated_hlc=existing["updated_hlc"],
                effective_fill_nulls=effective_fill_nulls,
            )
            flags = {
                "is_bot": (1 if user.is_bot else 0) if row_wins else existing["is_bot"],
                "is_deleted": (
                    (1 if user.is_deleted else 0) if row_wins else existing["is_deleted"]
                ),
                "is_restricted": (
                    (1 if user.is_restricted else 0) if row_wins else existing["is_restricted"]
                ),
                "is_ultra_restricted": (
                    (1 if user.is_ultra_restricted else 0)
                    if row_wins
                    else existing["is_ultra_restricted"]
                ),
                "is_external": (
                    (1 if user.is_external else 0) if row_wins else existing["is_external"]
                ),
            }
            raw_json = raw if row_wins else existing["raw_json"]
            updated_hlc = hlc if row_wins else existing["updated_hlc"]
            self._conn.execute(
                """
                UPDATE users SET
                  team_id=?, name=?, real_name=?, display_name=?, title=?,
                  is_bot=?, is_deleted=?, is_restricted=?, is_ultra_restricted=?,
                  is_external=?, tz=?, raw_json=?, last_seen=MAX(last_seen, ?),
                  updated_hlc=?, field_hlcs_json=?
                WHERE user_id=?
                """,
                (
                    team_id,
                    name,
                    real_name,
                    display_name,
                    title,
                    flags["is_bot"],
                    flags["is_deleted"],
                    flags["is_restricted"],
                    flags["is_ultra_restricted"],
                    flags["is_external"],
                    tz,
                    raw_json,
                    seen_at,
                    updated_hlc,
                    _dump_field_hlcs(field_hlcs),
                    user.user_id,
                ),
            )
        for wk in assoc_keys:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO user_workspaces(user_id, workspace_key)
                VALUES (?, ?)
                """,
                (user.user_id, wk),
            )
        if write_change_log and device_id:
            stored = self._conn.execute(
                "SELECT * FROM users WHERE user_id=?",
                (user.user_id,),
            ).fetchone()
            ws_stored = [
                row["workspace_key"]
                for row in self._conn.execute(
                    "SELECT workspace_key FROM user_workspaces WHERE user_id=?",
                    (user.user_id,),
                ).fetchall()
            ]
            if stored is not None:
                self.append_entity_change(
                    hlc=str(stored["updated_hlc"] or hlc),
                    device_id=device_id,
                    entity="user",
                    entity_key=user.user_id,
                    payload={
                        "user_id": stored["user_id"],
                        "team_id": stored["team_id"],
                        "name": stored["name"],
                        "real_name": stored["real_name"],
                        "display_name": stored["display_name"],
                        "title": stored["title"],
                        "email": None,
                        "is_bot": bool(stored["is_bot"]),
                        "is_deleted": bool(stored["is_deleted"]),
                        "is_restricted": bool(stored["is_restricted"]),
                        "is_ultra_restricted": bool(stored["is_ultra_restricted"]),
                        "is_external": bool(stored["is_external"]),
                        "tz": stored["tz"],
                        "raw": json.loads(stored["raw_json"] or "{}"),
                        "workspace_key": ws_stored[0] if ws_stored else None,
                        "workspace_keys": ws_stored,
                        "first_seen": stored["first_seen"],
                        "last_seen": stored["last_seen"],
                        "field_hlcs": {
                            k: v
                            for k, v in _load_field_hlcs(stored["field_hlcs_json"]).items()
                            if v and v != _UNKNOWN_FIELD_HLC and not k.startswith("_")
                        },
                        "clock_epoch": self.directory_clock_epoch(),
                    },
                )
        if commit:
            self._conn.commit()
