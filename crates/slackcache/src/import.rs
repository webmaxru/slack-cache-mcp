//! One-shot read-only import from an old `archive.db` into this device's tree.
//!
//! The journal is not copied. Version identity stays `message_versions.content_sha256`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use rusqlite::{Connection, OpenFlags};
use serde_json::{Map, Value};

use crate::catalog::version_digest;
use crate::error::{Error, Result};
use crate::model::{
    DirectoryRecord, Generation, ImportReport, Message, Observation, Sighting, Snapshot,
    ThreadInfo, Version,
};
use crate::settle::{settle, ReplyFact};
use crate::stamp::first_valid_stamp;
use crate::store::DeviceWriter;

pub fn import_archive(archive: &Path, live_root: &Path, device_id: &str) -> Result<ImportReport> {
    let conn = open_ro(archive)?;
    conn.execute_batch("BEGIN DEFERRED")?;
    let messages = read_messages(&conn)?;
    let versions = read_versions(&conn)?;
    let digest_before = version_digest(&versions);
    let mut sightings = read_sightings(&conn, device_id)?;
    let threads = read_threads(&conn)?;
    let observations = read_observations(&conn)?;
    let snapshots = read_snapshots(&conn, device_id)?;
    let snap_ids: BTreeSet<String> = snapshots.iter().map(|s| s.snapshot_id.clone()).collect();
    for sighting in &mut sightings {
        if sighting
            .first_snapshot_id
            .as_ref()
            .is_some_and(|id| !snap_ids.contains(id))
        {
            sighting.first_snapshot_id = None;
        }
        if sighting
            .last_snapshot_id
            .as_ref()
            .is_some_and(|id| !snap_ids.contains(id))
        {
            sighting.last_snapshot_id = None;
        }
    }
    let generations = read_generations(&conn, device_id, &snapshots)?;
    let directory = read_directory(&conn)?;
    let embeddings = read_embeddings(&conn)?;
    conn.execute_batch("ROLLBACK")?;

    let facts: Vec<ReplyFact> = messages
        .iter()
        .map(|m| ReplyFact {
            channel_id: m.channel_id.clone(),
            thread_ts: m.thread_ts.clone().unwrap_or_default(),
            ts: m.ts.clone(),
            ts_num: m.ts.parse().unwrap_or(0.0),
            is_reply: m.is_reply,
            is_edit_artifact: m.is_edit_artifact,
            deleted_state: m.deleted_state.clone(),
            subtype: m.subtype.clone(),
            bot_id: m.bot_id.clone(),
        })
        .collect();
    let seen = observations.len() as u64;
    let settled = settle(observations, &facts);
    let mut observations = settled.observations;
    for obs in &mut observations {
        if obs
            .snapshot_id
            .as_ref()
            .is_none_or(|id| !snap_ids.contains(id))
        {
            obs.snapshot_id =
                pick_snapshot(&snapshots, &obs.first_seen).map(|s| s.snapshot_id.clone());
        }
    }

    let writer = DeviceWriter::create(live_root, device_id)?;
    for message in &messages {
        writer.put_message(message)?;
    }
    for version in &versions {
        writer.put_version(version)?;
    }
    for sighting in &sightings {
        writer.put_sighting(sighting)?;
    }
    for thread in &threads {
        writer.put_thread(thread)?;
    }
    for obs in &observations {
        writer.put_observation(obs)?;
        if let Some(id) = &obs.snapshot_id {
            writer.put_link(obs, id)?;
        }
    }
    for reject in &settled.rejects {
        writer.put_reject(reject)?;
    }
    for snapshot in &snapshots {
        writer.put_snapshot(snapshot)?;
    }
    for generation in &generations {
        writer.put_generation(generation)?;
    }
    for record in &directory {
        writer.put_directory(record)?;
    }
    for (sha, bytes) in &embeddings {
        writer.put_embedding(sha, bytes)?;
    }
    let report = ImportReport {
        device_id: device_id.to_string(),
        observations_seen: seen,
        thread_files: observations.len() as u64,
        merged_duplicates: settled.counts.merged_duplicates,
        merged_null_rc: settled.counts.merged_null_rc,
        moved_lag: settled.counts.moved_lag,
        moved_stale: settled.counts.moved_stale,
        moved_regression: settled.counts.moved_regression,
        deleted_unmatched_idb: settled.counts.deleted_unmatched_idb,
        messages: messages.len() as u64,
        versions: versions.len() as u64,
        version_digest: digest_before.clone(),
        threads_lost_raw: settled.counts.threads_lost_raw,
    };
    let digest_after = crate::catalog::device_version_digest(live_root, device_id)?;
    if digest_after != digest_before {
        return Err(Error::msg("version digest changed while copying"));
    }
    writer.put_import_report(&report)?;
    Ok(report)
}

fn open_ro(path: &Path) -> Result<Connection> {
    let uri = format!("file:{}?mode=ro", path.to_string_lossy().replace('\\', "/"));
    let conn = Connection::open_with_flags(
        &uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    conn.pragma_update(None, "query_only", "ON")?;
    conn.busy_timeout(std::time::Duration::from_secs(8))?;
    Ok(conn)
}

fn stamp3(a: &str, b: &str, c: &str) -> Result<String> {
    first_valid_stamp([a, b, c])
}

fn read_messages(conn: &Connection) -> Result<Vec<Message>> {
    let mut stmt = conn.prepare(
        "SELECT channel_id, ts, workspace_key, user_id, bot_id, thread_ts, is_reply, subtype,
                text, search_text, current_sha256, deleted_state, is_edit_artifact,
                ingested_at, first_seen, last_seen, reply_count, latest_reply, reply_users_json
         FROM messages",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, Option<String>>(4)?,
            row.get::<_, Option<String>>(5)?,
            row.get::<_, i64>(6)?,
            row.get::<_, Option<String>>(7)?,
            row.get::<_, String>(8)?,
            row.get::<_, String>(9)?,
            row.get::<_, String>(10)?,
            row.get::<_, String>(11)?,
            row.get::<_, i64>(12)?,
            row.get::<_, String>(13)?,
            row.get::<_, String>(14)?,
            row.get::<_, String>(15)?,
            row.get::<_, Option<i64>>(16)?,
            row.get::<_, Option<String>>(17)?,
            row.get::<_, Option<String>>(18)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let r = row?;
        let ingested = stamp3(&r.13, &r.14, &r.15)?;
        let first = stamp3(&r.14, &r.15, &ingested)?;
        let last = stamp3(&r.15, &first, &ingested)?;
        out.push(Message {
            channel_id: r.0,
            ts: r.1,
            workspace_key: r.2,
            user_id: empty_none(r.3),
            bot_id: empty_none(r.4),
            thread_ts: empty_none(r.5),
            is_reply: r.6 != 0,
            subtype: empty_none(r.7),
            text: r.8,
            search_text: r.9,
            current_sha256: r.10,
            deleted_state: r.11,
            is_edit_artifact: r.12 != 0,
            ingested_at: ingested,
            first_seen: first,
            last_seen: last,
            reply_count: r.16,
            latest_reply: empty_none(r.17),
            reply_users: crate::model::canonical_users(&parse_users(r.18.as_deref())),
        });
    }
    Ok(out)
}

fn read_versions(conn: &Connection) -> Result<Vec<Version>> {
    let mut stmt = conn.prepare(
        "SELECT channel_id, ts, content_sha256, text, search_text, user_id, thread_ts, subtype,
                edited_ts, is_deletion, is_edit_artifact, source_rank, first_seen, last_seen,
                ingested_at, raw_json
         FROM message_versions",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, Option<String>>(5)?,
            row.get::<_, Option<String>>(6)?,
            row.get::<_, Option<String>>(7)?,
            row.get::<_, Option<String>>(8)?,
            row.get::<_, i64>(9)?,
            row.get::<_, i64>(10)?,
            row.get::<_, i64>(11)?,
            row.get::<_, String>(12)?,
            row.get::<_, String>(13)?,
            row.get::<_, String>(14)?,
            row.get::<_, String>(15)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let r = row?;
        let ingested = stamp3(&r.14, &r.12, &r.13)?;
        let first = stamp3(&r.12, &r.13, &ingested)?;
        let last = stamp3(&r.13, &first, &ingested)?;
        out.push(Version {
            channel_id: r.0,
            ts: r.1,
            content_sha256: r.2,
            text: r.3,
            search_text: r.4,
            user_id: empty_none(r.5),
            thread_ts: empty_none(r.6),
            subtype: empty_none(r.7),
            edited_ts: empty_none(r.8),
            is_deletion: r.9 != 0,
            is_edit_artifact: r.10 != 0,
            source_rank: r.11,
            first_seen: first,
            last_seen: last,
            ingested_at: ingested,
            raw: sanitize_raw(&r.15),
        });
    }
    Ok(out)
}

fn read_sightings(conn: &Connection, device_id: &str) -> Result<Vec<Sighting>> {
    let mut stmt = conn.prepare(
        "SELECT channel_id, ts, content_sha256, device_id, source, first_seen, last_seen,
                sightings, first_snapshot_id, last_snapshot_id, ingested_at
         FROM message_sightings WHERE device_id = ?1",
    )?;
    let rows = stmt.query_map([device_id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, String>(5)?,
            row.get::<_, String>(6)?,
            row.get::<_, Option<String>>(8)?,
            row.get::<_, Option<String>>(9)?,
            row.get::<_, String>(10)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let r = row?;
        let ingested = stamp3(&r.9, &r.5, &r.6)?;
        let mut first = stamp3(&r.5, &r.6, &ingested)?;
        let mut last = stamp3(&r.6, &first, &ingested)?;
        let historical = r.4.contains("historical");
        if historical {
            last = first.clone();
        }
        if last < first {
            last = first.clone();
        }
        let _ = &mut first;
        out.push(Sighting {
            channel_id: r.0,
            ts: r.1,
            content_sha256: r.2,
            device_id: r.3,
            source: r.4,
            first_seen: first,
            last_seen: last,
            sightings: 1,
            first_snapshot_id: r.7,
            last_snapshot_id: r.8,
            ingested_at: ingested,
        });
    }
    Ok(out)
}

fn read_threads(conn: &Connection) -> Result<Vec<ThreadInfo>> {
    let mut stmt = conn.prepare(
        "SELECT t.channel_id, t.thread_ts, COALESCE(m.workspace_key, c.workspace_key),
                t.coverage_state, t.count_source, t.reply_count_reported, t.last_reply_ts,
                t.reply_users_json
         FROM threads t
         LEFT JOIN messages m ON m.channel_id=t.channel_id AND m.ts=t.thread_ts
           AND COALESCE(m.is_edit_artifact,0)=0
         LEFT JOIN channels c ON c.channel_id=t.channel_id",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, Option<String>>(4)?,
            row.get::<_, Option<i64>>(5)?,
            row.get::<_, Option<String>>(6)?,
            row.get::<_, Option<String>>(7)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let r = row?;
        let Some(workspace) = r.2.filter(|s| !s.is_empty()) else {
            continue;
        };
        out.push(ThreadInfo {
            channel_id: r.0,
            thread_ts: r.1,
            workspace_key: workspace,
            coverage_state: r.3.unwrap_or_else(|| "never_opened".into()),
            count_source: r.4,
            reply_count_reported: r.5,
            last_reply_ts: empty_none(r.6),
            reply_users: crate::model::canonical_users(&parse_users(r.7.as_deref())),
        });
    }
    Ok(out)
}

fn read_observations(conn: &Connection) -> Result<Vec<Observation>> {
    let has_gen = column_exists(conn, "thread_observations", "generation_id")?;
    let sql = if has_gen {
        "SELECT channel_id, thread_ts, source, reply_count, latest_reply, reply_users_json,
                observed_at, first_seen, last_seen, generation_id FROM thread_observations"
    } else {
        "SELECT channel_id, thread_ts, source, reply_count, latest_reply, reply_users_json,
                observed_at, first_seen, last_seen, NULL FROM thread_observations"
    };
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<i64>>(3)?,
            row.get::<_, Option<String>>(4)?,
            row.get::<_, Option<String>>(5)?,
            row.get::<_, String>(6)?,
            row.get::<_, String>(7)?,
            row.get::<_, String>(8)?,
            row.get::<_, Option<String>>(9)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let r = row?;
        let observed = stamp3(&r.6, &r.7, &r.8)?;
        let first = stamp3(&r.7, &r.8, &observed)?;
        let last = stamp3(&r.8, &first, &observed)?;
        out.push(Observation {
            channel_id: r.0,
            thread_ts: r.1,
            source: r.2,
            reply_count: r.3,
            latest_reply: empty_none(r.4),
            reply_users: parse_users(r.5.as_deref()),
            observed_at: observed,
            first_seen: first,
            last_seen: last,
            sightings: 1,
            generation_id: empty_none(r.9),
            snapshot_id: None,
            device_id: String::new(),
        });
    }
    Ok(out)
}

fn read_snapshots(conn: &Connection, device_id: &str) -> Result<Vec<Snapshot>> {
    let mut stmt = conn.prepare(
        "SELECT s.snapshot_id, s.started_at, s.finished_at, s.trigger,
                COALESCE(s.states_decoded, 0), s.status
         FROM snapshots s
         JOIN sources so ON so.source_id = s.source_id
         WHERE so.device_id = ?1 AND s.status = 'ok'",
    )?;
    let rows = stmt.query_map([device_id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, i64>(4)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let r = row?;
        let Ok(started) = first_valid_stamp([&r.1, r.2.as_deref().unwrap_or("")]) else {
            continue;
        };
        let mut finished =
            first_valid_stamp([r.2.as_deref().unwrap_or(""), &started]).unwrap_or(started.clone());
        if finished < started {
            finished = started.clone();
        }
        out.push(Snapshot {
            snapshot_id: r.0,
            started_at: started,
            finished_at: finished,
            trigger: r.3,
            states_decoded: r.4.max(0),
            status: "ok".into(),
            device_id: device_id.to_string(),
        });
    }
    Ok(out)
}

fn read_generations(
    conn: &Connection,
    device_id: &str,
    snapshots: &[Snapshot],
) -> Result<Vec<Generation>> {
    let finished: BTreeMap<&str, &str> = snapshots
        .iter()
        .map(|s| (s.snapshot_id.as_str(), s.finished_at.as_str()))
        .collect();
    let mut stmt = conn
        .prepare("SELECT state_sha256, workspace_key, first_snapshot_id FROM state_generations")?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let r = row?;
        let Some(done) = finished.get(r.2.as_str()).copied() else {
            continue;
        };
        out.push(Generation {
            state_sha256: r.0,
            workspace_key: r.1,
            first_seen: done.to_string(),
            last_seen: done.to_string(),
            first_snapshot_id: r.2,
            device_id: device_id.to_string(),
        });
    }
    Ok(out)
}

fn read_directory(conn: &Connection) -> Result<Vec<DirectoryRecord>> {
    let memberships = read_user_workspaces(conn)?;
    let mut out = Vec::new();
    let mut users = conn.prepare("SELECT user_id, name, updated_hlc, raw_json FROM users")?;
    for row in users.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
        ))
    })? {
        let r = row?;
        let spaces = memberships.get(&r.0).cloned().unwrap_or_default();
        out.push(DirectoryRecord {
            kind: "user".into(),
            id: r.0,
            name: r.1,
            workspace_key: spaces.first().cloned(),
            workspaces: spaces,
            updated_hlc: r.2,
            raw: sanitize_raw(&r.3),
        });
    }
    let mut channels = conn
        .prepare("SELECT channel_id, name, workspace_key, updated_hlc, raw_json FROM channels")?;
    for row in channels.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
        ))
    })? {
        let r = row?;
        out.push(DirectoryRecord {
            kind: "channel".into(),
            id: r.0,
            name: r.1,
            workspace_key: Some(r.2),
            workspaces: Vec::new(),
            updated_hlc: r.3,
            raw: sanitize_raw(&r.4),
        });
    }
    let mut spaces =
        conn.prepare("SELECT workspace_key, name, updated_hlc, raw_json FROM workspaces")?;
    for row in spaces.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
        ))
    })? {
        let r = row?;
        out.push(DirectoryRecord {
            kind: "workspace".into(),
            id: r.0.clone(),
            name: r.1,
            workspace_key: Some(r.0),
            workspaces: Vec::new(),
            updated_hlc: r.2,
            raw: sanitize_raw(&r.3),
        });
    }
    Ok(out)
}

fn read_user_workspaces(conn: &Connection) -> Result<BTreeMap<String, Vec<String>>> {
    let exists: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='user_workspaces'",
        [],
        |row| row.get(0),
    )?;
    if exists == 0 {
        return Ok(BTreeMap::new());
    }
    let mut stmt = conn.prepare(
        "SELECT user_id, workspace_key FROM user_workspaces ORDER BY user_id, workspace_key",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in rows {
        let (user, workspace) = row?;
        out.entry(user).or_default().push(workspace);
    }
    Ok(out)
}

fn read_embeddings(conn: &Connection) -> Result<Vec<(String, Vec<u8>)>> {
    let exists: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='doc_embeddings'",
        [],
        |row| row.get(0),
    )?;
    if exists == 0 {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare(
        "SELECT s.text_sha256, e.embedding FROM doc_embeddings e
         JOIN search_docs s ON s.doc_id = e.doc_id
         WHERE e.dim = 384 AND length(e.embedding) = 1536",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
    })?;
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for row in rows {
        let (sha, bytes) = row?;
        if seen.insert(sha.clone()) {
            out.push((sha, bytes));
        }
    }
    Ok(out)
}

fn pick_snapshot<'a>(snapshots: &'a [Snapshot], first_seen: &str) -> Option<&'a Snapshot> {
    snapshots
        .iter()
        .filter(|s| s.finished_at.as_str() >= first_seen)
        .min_by(|a, b| a.finished_at.cmp(&b.finished_at))
        .or_else(|| {
            snapshots
                .iter()
                .max_by(|a, b| a.finished_at.cmp(&b.finished_at))
        })
}

fn column_exists(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(1))?;
    for name in rows {
        if name? == column {
            return Ok(true);
        }
    }
    Ok(false)
}

fn empty_none(value: Option<String>) -> Option<String> {
    value.filter(|s| !s.is_empty())
}

fn parse_users(raw: Option<&str>) -> Vec<String> {
    let Some(raw) = raw else {
        return Vec::new();
    };
    let Ok(value) = serde_json::from_str::<Value>(raw) else {
        return Vec::new();
    };
    let Some(items) = value.as_array() else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect()
}

fn sanitize_raw(raw: &str) -> Value {
    let Ok(value) = serde_json::from_str::<Value>(raw) else {
        return Value::Null;
    };
    sanitize_value(value)
}

pub fn sanitize_json(value: &Value) -> Value {
    sanitize_value(value.clone())
}

fn sanitize_value(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::new();
            for (key, child) in map {
                if sensitive(&key) {
                    continue;
                }
                out.insert(key, sanitize_value(child));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(sanitize_value).collect()),
        Value::String(text) => Value::String(scrub_token(&text)),
        other => other,
    }
}

fn sensitive(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    matches!(
        key.as_str(),
        "token"
            | "tokens"
            | "api_token"
            | "xoxc"
            | "xoxd"
            | "xoxp"
            | "cookie"
            | "cookies"
            | "session"
            | "auth"
            | "secret"
            | "password"
            | "refresh_token"
            | "access_token"
            | "enterprise_api_token"
    ) || key.ends_with("token")
}

fn scrub_token(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i..].len() >= 4 && bytes[i..].starts_with(b"xox") {
            let rest = &text[i..];
            if let Some(end) =
                rest.find(|c: char| !(c.is_ascii_alphanumeric() || "-_%.".contains(c)))
            {
                out.push_str("<REDACTED>");
                i += end;
                continue;
            }
            out.push_str("<REDACTED>");
            break;
        }
        out.push(text[i..].chars().next().unwrap());
        i += text[i..].chars().next().unwrap().len_utf8();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::read_directory;
    use rusqlite::Connection;

    #[test]
    fn user_workspaces_are_copied_onto_the_directory_row() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE users (user_id TEXT, name TEXT, updated_hlc TEXT, raw_json TEXT);
             CREATE TABLE channels (
               channel_id TEXT, name TEXT, workspace_key TEXT, updated_hlc TEXT, raw_json TEXT
             );
             CREATE TABLE workspaces (
               workspace_key TEXT, name TEXT, updated_hlc TEXT, raw_json TEXT
             );
             CREATE TABLE user_workspaces (user_id TEXT, workspace_key TEXT);
             INSERT INTO users VALUES ('U1', 'Ada', '1', '{}');
             INSERT INTO user_workspaces VALUES ('U1', 'T2');
             INSERT INTO user_workspaces VALUES ('U1', 'T1');",
        )
        .unwrap();
        let rows = read_directory(&conn).unwrap();
        let user = rows.iter().find(|row| row.kind == "user").unwrap();
        assert_eq!(user.workspaces, vec!["T1".to_string(), "T2".to_string()]);
        assert_eq!(user.workspace_key.as_deref(), Some("T1"));
    }
}
