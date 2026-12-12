//! Harvest writes into this device's tree only.
//!
//! A known `(channel, ts)` is not written again. A pass that finds no new
//! version therefore adds a snapshot file and nothing else, which is what
//! issue #32 P1 and P3 require of an idle re-read.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;

use crate::catalog::Catalog;
use crate::error::{Error, Result};
use crate::hashmsg::content_sha256;
use crate::model::{Message, Observation, Reject, Snapshot, ThreadInfo, Version};
use crate::settle::{captured_at, ReplyFact};
use crate::stamp::normalize_stamp;
use crate::stats::reply_facts;
use crate::store::DeviceWriter;

#[derive(Debug, serde::Serialize)]
pub struct HarvestReport {
    pub snapshots: u64,
    pub versions_new: u64,
    pub messages_seen: u64,
    pub skipped_known: u64,
}

pub fn harvest_once(live_root: &Path, device_id: &str, roots: &[PathBuf]) -> Result<HarvestReport> {
    let catalog = Catalog::load(live_root)?;
    let facts = reply_facts(&catalog);
    let mut known: std::collections::BTreeSet<(String, String, String)> = catalog
        .versions
        .iter()
        .map(|v| (v.channel_id.clone(), v.ts.clone(), v.content_sha256.clone()))
        .collect();
    let mut have_message: std::collections::BTreeSet<(String, String)> = catalog
        .messages
        .iter()
        .map(|m| (m.channel_id.clone(), m.ts.clone()))
        .collect();
    let writer = DeviceWriter::create(live_root, device_id)?;
    let now = now_stamp()?;
    let base = format!("snap{}", now.replace(['-', ':', '.'], ""));
    let snapshot_id = writer.reserve_snapshot_id(&base)?;
    let mut seen = 0u64;
    let mut skipped = 0u64;
    let mut versions_new = 0u64;
    for root in roots {
        let scratch =
            std::env::temp_dir().join(format!("slackcache-harvest-{}", std::process::id()));
        let _ = fs::remove_dir_all(&scratch);
        copy_idb(root, &scratch)?;
        for msg in scan_dir(&scratch)? {
            seen += 1;
            let Some(channel) = msg
                .get("channel")
                .and_then(Value::as_str)
                .or_else(|| msg.get("channel_id").and_then(Value::as_str))
            else {
                continue;
            };
            let ts = crate::hashmsg::normalize_ts(msg.get("ts"));
            if ts.is_empty() {
                continue;
            }
            let sha = content_sha256(&msg);
            if !known.insert((channel.to_string(), ts.clone(), sha.clone())) {
                skipped += 1;
                continue;
            }
            let text = msg
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let raw_thread = msg
                .get("thread_ts")
                .and_then(Value::as_str)
                .map(str::to_string);
            let thread_ts = raw_thread.filter(|t| t != &ts);
            let version = Version {
                channel_id: channel.into(),
                ts: ts.clone(),
                content_sha256: sha.clone(),
                text: text.clone(),
                search_text: text.clone(),
                user_id: msg.get("user").and_then(Value::as_str).map(str::to_string),
                thread_ts: thread_ts.clone(),
                subtype: msg
                    .get("subtype")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                edited_ts: None,
                is_deletion: false,
                is_edit_artifact: false,
                source_rank: 80,
                first_seen: now.clone(),
                last_seen: now.clone(),
                ingested_at: now.clone(),
                raw: crate::import::sanitize_json(&msg),
            };
            if writer.put_version(&version)? {
                versions_new += 1;
            }
            let workspace = workspace_of(&catalog, channel, &msg);
            let message = Message {
                channel_id: channel.into(),
                ts: ts.clone(),
                workspace_key: workspace.clone(),
                user_id: version.user_id.clone(),
                bot_id: msg
                    .get("bot_id")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                thread_ts: thread_ts.clone(),
                is_reply: thread_ts.is_some(),
                subtype: version.subtype.clone(),
                text,
                search_text: version.search_text.clone(),
                current_sha256: sha,
                deleted_state: "none".into(),
                is_edit_artifact: false,
                ingested_at: now.clone(),
                first_seen: now.clone(),
                last_seen: now.clone(),
                reply_count: json_i64(msg.get("reply_count")),
                latest_reply: msg
                    .get("latest_reply")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                reply_users: Vec::new(),
            };
            if have_message.contains(&(message.channel_id.clone(), message.ts.clone())) {
                writer.replace_message(&message)?;
            } else {
                writer.put_message(&message)?;
                have_message.insert((message.channel_id.clone(), message.ts.clone()));
            }
            if thread_ts.is_none() {
                record_root(&writer, &facts, &message, &now, &snapshot_id)?;
            }
        }
        let _ = fs::remove_dir_all(&scratch);
    }
    let snapshot = Snapshot {
        snapshot_id,
        started_at: now.clone(),
        finished_at: now.clone(),
        trigger: "harvest".into(),
        states_decoded: seen as i64,
        status: "ok".into(),
        device_id: device_id.into(),
    };
    if !writer.put_snapshot(&snapshot)? {
        return Err(Error::msg("reserved snapshot id was taken"));
    }
    Ok(HarvestReport {
        snapshots: 1,
        versions_new,
        messages_seen: seen,
        skipped_known: skipped,
    })
}

fn json_i64(value: Option<&Value>) -> Option<i64> {
    let value = value?;
    value.as_i64().or_else(|| {
        value
            .as_u64()
            .map(|n| n as i64)
            .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
    })
}

fn workspace_of(cat: &Catalog, channel: &str, msg: &Value) -> String {
    for key in ["workspace_key", "workspace", "team"] {
        if let Some(text) = msg.get(key).and_then(Value::as_str) {
            if !text.is_empty() {
                return text.to_string();
            }
        }
    }
    cat.directory
        .iter()
        .find(|row| row.kind == "channel" && row.id == channel)
        .and_then(|row| row.workspace_key.clone())
        .filter(|text| !text.is_empty())
        .unwrap_or_else(|| "unknown".into())
}

fn record_root(
    writer: &DeviceWriter,
    facts: &[ReplyFact],
    message: &Message,
    now: &str,
    snapshot_id: &str,
) -> Result<()> {
    let Some(rc) = message.reply_count else {
        return Ok(());
    };
    let coverage = if rc == 0 { "no_replies" } else { "partial" };
    writer.put_thread(&ThreadInfo {
        channel_id: message.channel_id.clone(),
        thread_ts: message.ts.clone(),
        workspace_key: message.workspace_key.clone(),
        coverage_state: coverage.into(),
        count_source: Some("harvest".into()),
        reply_count_reported: Some(rc),
        last_reply_ts: message.latest_reply.clone(),
        reply_users: Vec::new(),
    })?;
    let Some(latest) = &message.latest_reply else {
        return Ok(());
    };
    if rc <= 0 {
        return Ok(());
    }
    let cap = captured_at(
        facts,
        &message.channel_id,
        &message.ts,
        latest.parse().unwrap_or(0.0),
    );
    if rc < cap {
        writer.put_reject(&Reject {
            channel_id: message.channel_id.clone(),
            thread_ts: message.ts.clone(),
            source: "harvest".into(),
            reply_count: Some(rc),
            latest_reply: Some(latest.clone()),
            reason: "lag".into(),
            cap: Some(cap),
            first_seen: now.into(),
            last_seen: now.into(),
            n: 1,
            device_id: String::new(),
        })?;
    } else {
        let obs = Observation {
            channel_id: message.channel_id.clone(),
            thread_ts: message.ts.clone(),
            source: "harvest".into(),
            reply_count: Some(rc),
            latest_reply: Some(latest.clone()),
            reply_users: Vec::new(),
            observed_at: now.into(),
            first_seen: now.into(),
            last_seen: now.into(),
            sightings: 1,
            generation_id: None,
            snapshot_id: Some(snapshot_id.into()),
            device_id: String::new(),
        };
        if writer.put_observation(&obs)? {
            writer.put_link(&obs, snapshot_id)?;
        }
    }
    Ok(())
}

fn now_stamp() -> Result<String> {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    if secs < 1_763_000_000 {
        return Err(Error::msg("clock is before the stamp floor"));
    }
    let days = secs / 86_400;
    let tod = secs % 86_400;
    let hour = tod / 3600;
    let min = (tod % 3600) / 60;
    let sec = tod % 60;
    // Civil date from Unix days (Howard Hinnant), UTC.
    let z = days as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    normalize_stamp(&format!(
        "{y:04}-{m:02}-{d:02}T{hour:02}:{min:02}:{sec:02}.000000Z"
    ))
}

fn copy_idb(src: &Path, dest: &Path) -> Result<()> {
    if !src.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if skip_name(&name) {
            continue;
        }
        let from = entry.path();
        let to = dest.join(&name);
        if entry.file_type()?.is_dir() {
            copy_idb(&from, &to)?;
        } else if !name.eq_ignore_ascii_case("LOCK") {
            if let Some(parent) = to.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::copy(&from, &to)?;
        }
    }
    Ok(())
}

fn skip_name(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    n.contains("cookie")
        || n.contains("local storage")
        || n.contains("session storage")
        || n == "local state"
        || n.contains("login data")
        || n == "network"
        || n.starts_with('.')
}

fn scan_dir(dir: &Path) -> Result<Vec<Value>> {
    let mut out = Vec::new();
    if !dir.exists() {
        return Ok(out);
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            out.extend(scan_dir(&path)?);
        } else {
            let bytes = fs::read(&path)?;
            out.extend(extract_messages(&bytes));
        }
    }
    Ok(out)
}

pub fn extract_messages(bytes: &[u8]) -> Vec<Value> {
    let text = String::from_utf8_lossy(bytes);
    let mut out = Vec::new();
    let mut starts: Vec<usize> = Vec::new();
    let mut saw_ts: Vec<bool> = Vec::new();
    let mut in_str = false;
    let mut escape = false;
    let mut expect_key = false;
    let mut reading_key = false;
    let mut key_buf = String::new();
    let mut pending_key: Option<String> = None;
    for (i, ch) in text.char_indices() {
        if in_str {
            if escape {
                escape = false;
                if reading_key {
                    key_buf.push(ch);
                }
                continue;
            }
            if ch == '\\' {
                escape = true;
                continue;
            }
            if ch == '"' {
                in_str = false;
                if reading_key {
                    reading_key = false;
                    pending_key = Some(std::mem::take(&mut key_buf));
                }
                continue;
            }
            if reading_key {
                key_buf.push(ch);
            }
            continue;
        }
        match ch {
            '"' => {
                in_str = true;
                if expect_key {
                    reading_key = true;
                    key_buf.clear();
                    expect_key = false;
                }
            }
            '{' => {
                starts.push(i);
                saw_ts.push(false);
                pending_key = None;
                expect_key = true;
            }
            '}' => {
                let start = starts.pop();
                let top = saw_ts.pop().unwrap_or(false);
                pending_key = None;
                expect_key = false;
                if top {
                    if let Some(start) = start {
                        if let Ok(value) = serde_json::from_str::<Value>(&text[start..=i]) {
                            if value.get("ts").is_some()
                                && (value.get("text").is_some() || value.get("blocks").is_some())
                            {
                                out.push(value);
                            }
                        }
                    }
                }
            }
            ':' => {
                if pending_key.take().as_deref() == Some("ts") {
                    if let Some(flag) = saw_ts.last_mut() {
                        *flag = true;
                    }
                }
            }
            ',' => {
                pending_key = None;
                if !starts.is_empty() {
                    expect_key = true;
                }
            }
            c if c.is_whitespace() => {}
            _ => {
                pending_key = None;
                expect_key = false;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_a_message_from_a_blob() {
        let blob = b"noise {\"ts\":\"10.000000\",\"text\":\"hello\",\"user\":\"U1\",\"channel\":\"CTEST\"} tail";
        let found = extract_messages(blob);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0]["text"], "hello");
    }

    #[test]
    fn nested_object_before_ts_keeps_the_enclosing_message() {
        let blob = br#"noise {"blocks":[{"type":"rich_text","elements":[{"text":"inner"}]}],"ts":"10.100000","text":"outer","user":"U1","channel":"CTEST"} tail"#;
        let found = extract_messages(blob);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0]["text"], "outer");
        assert_eq!(found[0]["ts"], "10.100000");
        assert_eq!(found[0]["channel"], "CTEST");
    }

    #[test]
    fn idle_harvest_writes_no_versions() {
        let root = std::env::temp_dir().join(format!("slackcache-idle-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let device = "01TESTDEVICE000000000000000000";
        let first = harvest_once(&root, device, &[]).unwrap();
        let second = harvest_once(&root, device, &[]).unwrap();
        assert_eq!(first.versions_new, 0);
        assert_eq!(second.versions_new, 0);
        let cat = crate::catalog::Catalog::load(&root).unwrap();
        assert!(cat.versions.is_empty());
        assert!(cat.messages.is_empty());
        assert!(!cat.snapshots.is_empty());
        let _ = fs::remove_dir_all(&root);
    }
}
