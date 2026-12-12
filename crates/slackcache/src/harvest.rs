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
use crate::model::{Message, Snapshot, Version};
use crate::stamp::normalize_stamp;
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
    let known: std::collections::BTreeSet<(String, String)> = catalog
        .messages
        .iter()
        .map(|m| (m.channel_id.clone(), m.ts.clone()))
        .collect();
    let writer = DeviceWriter::create(live_root, device_id)?;
    let now = now_stamp()?;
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
            if known.contains(&(channel.to_string(), ts.clone())) {
                skipped += 1;
                continue;
            }
            let sha = content_sha256(&msg);
            let text = msg
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let version = Version {
                channel_id: channel.into(),
                ts: ts.clone(),
                content_sha256: sha.clone(),
                text: text.clone(),
                search_text: text.clone(),
                user_id: msg.get("user").and_then(Value::as_str).map(str::to_string),
                thread_ts: msg
                    .get("thread_ts")
                    .and_then(Value::as_str)
                    .map(str::to_string),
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
            let _ = writer.put_message(&Message {
                channel_id: channel.into(),
                ts,
                workspace_key: "unknown".into(),
                user_id: version.user_id.clone(),
                bot_id: msg
                    .get("bot_id")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                thread_ts: version.thread_ts.clone(),
                is_reply: version.thread_ts.is_some(),
                subtype: version.subtype.clone(),
                text,
                search_text: version.search_text.clone(),
                current_sha256: sha,
                deleted_state: "none".into(),
                is_edit_artifact: false,
                ingested_at: now.clone(),
                first_seen: now.clone(),
                last_seen: now.clone(),
                reply_count: None,
                latest_reply: None,
                reply_users: Vec::new(),
            })?;
        }
        let _ = fs::remove_dir_all(&scratch);
    }
    let snapshot = Snapshot {
        snapshot_id: format!("snap{}", now.replace(['-', ':', '.'], "")),
        started_at: now.clone(),
        finished_at: now,
        trigger: "harvest".into(),
        states_decoded: seen as i64,
        status: "ok".into(),
        device_id: device_id.into(),
    };
    writer.put_snapshot(&snapshot)?;
    Ok(HarvestReport {
        snapshots: 1,
        versions_new,
        messages_seen: seen,
        skipped_known: skipped,
    })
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
    let mut rest = text.as_ref();
    while let Some(at) = rest.find("\"ts\"") {
        let head = &rest[..at];
        let Some(start) = head.rfind('{') else {
            rest = &rest[at + 4..];
            continue;
        };
        if let Some(value) = parse_object(&rest[start..]) {
            if value.get("text").is_some() || value.get("blocks").is_some() {
                out.push(value);
            }
            rest = &rest[at + 4..];
        } else {
            rest = &rest[at + 4..];
        }
    }
    out
}

fn parse_object(text: &str) -> Option<Value> {
    let mut depth = 0i32;
    let mut in_str = false;
    let mut escape = false;
    for (i, ch) in text.char_indices() {
        if in_str {
            if escape {
                escape = false;
            } else if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_str = false;
            }
            continue;
        }
        match ch {
            '"' => in_str = true,
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return serde_json::from_str(&text[..=i]).ok();
                }
            }
            _ => {}
        }
    }
    None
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
