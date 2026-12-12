use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::canon::sha256_hex;

pub const FORMAT_VERSION: &str = "1";
/// Issue #32 names schema 13 as the acceptance generation. Folder format is 1.
pub const ACCEPTANCE_SCHEMA: i64 = 13;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Message {
    pub channel_id: String,
    pub ts: String,
    pub workspace_key: String,
    pub user_id: Option<String>,
    pub bot_id: Option<String>,
    pub thread_ts: Option<String>,
    pub is_reply: bool,
    pub subtype: Option<String>,
    pub text: String,
    pub search_text: String,
    pub current_sha256: String,
    pub deleted_state: String,
    pub is_edit_artifact: bool,
    pub ingested_at: String,
    pub first_seen: String,
    pub last_seen: String,
    pub reply_count: Option<i64>,
    pub latest_reply: Option<String>,
    #[serde(default)]
    pub reply_users: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Version {
    pub channel_id: String,
    pub ts: String,
    pub content_sha256: String,
    pub text: String,
    pub search_text: String,
    pub user_id: Option<String>,
    pub thread_ts: Option<String>,
    pub subtype: Option<String>,
    pub edited_ts: Option<String>,
    pub is_deletion: bool,
    pub is_edit_artifact: bool,
    pub source_rank: i64,
    pub first_seen: String,
    pub last_seen: String,
    pub ingested_at: String,
    /// Sanitized Slack payload. Kept so get_message can show the version.
    #[serde(default)]
    pub raw: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Sighting {
    pub channel_id: String,
    pub ts: String,
    pub content_sha256: String,
    pub device_id: String,
    pub source: String,
    pub first_seen: String,
    pub last_seen: String,
    pub sightings: i64,
    pub first_snapshot_id: Option<String>,
    pub last_snapshot_id: Option<String>,
    pub ingested_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Observation {
    pub channel_id: String,
    pub thread_ts: String,
    pub source: String,
    pub reply_count: Option<i64>,
    pub latest_reply: Option<String>,
    #[serde(default)]
    pub reply_users: Vec<String>,
    pub observed_at: String,
    pub first_seen: String,
    pub last_seen: String,
    pub sightings: i64,
    pub generation_id: Option<String>,
    pub snapshot_id: Option<String>,
    /// Filled from the device directory at load. Not written into the file.
    #[serde(skip)]
    pub device_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Reject {
    pub channel_id: String,
    pub thread_ts: String,
    pub source: String,
    pub reply_count: Option<i64>,
    pub latest_reply: Option<String>,
    pub reason: String,
    pub cap: Option<i64>,
    pub first_seen: String,
    pub last_seen: String,
    pub n: i64,
    /// Filled from the device directory at load. Not written into the file.
    #[serde(skip)]
    pub device_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ThreadInfo {
    pub channel_id: String,
    pub thread_ts: String,
    pub workspace_key: String,
    pub coverage_state: String,
    pub count_source: Option<String>,
    pub reply_count_reported: Option<i64>,
    pub last_reply_ts: Option<String>,
    #[serde(default)]
    pub reply_users: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Snapshot {
    pub snapshot_id: String,
    pub started_at: String,
    pub finished_at: String,
    pub trigger: String,
    pub states_decoded: i64,
    pub status: String,
    pub device_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Generation {
    pub state_sha256: String,
    pub workspace_key: String,
    pub first_seen: String,
    pub last_seen: String,
    pub first_snapshot_id: String,
    pub device_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DirectoryRecord {
    pub kind: String,
    pub id: String,
    pub name: Option<String>,
    pub workspace_key: Option<String>,
    /// Workspaces this user belongs to. Empty for channels and workspaces.
    #[serde(default)]
    pub workspaces: Vec<String>,
    pub updated_hlc: String,
    #[serde(default)]
    pub raw: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ImportReport {
    pub device_id: String,
    pub observations_seen: u64,
    pub thread_files: u64,
    pub merged_duplicates: u64,
    pub merged_null_rc: u64,
    pub moved_lag: u64,
    pub moved_stale: u64,
    pub moved_regression: u64,
    pub deleted_unmatched_idb: u64,
    pub messages: u64,
    pub versions: u64,
    pub version_digest: String,
    pub threads_lost_raw: Vec<String>,
}

impl Observation {
    pub fn pair_key(&self) -> String {
        let rc = self
            .reply_count
            .map(|n| n.to_string())
            .unwrap_or_else(|| "-1".into());
        let lr = self.latest_reply.clone().unwrap_or_default();
        sha256_hex(format!("{}|{rc}|{lr}", self.source).as_bytes())
    }

    pub fn is_historical(&self) -> bool {
        self.source.contains("historical")
    }

    pub fn is_derived(&self) -> bool {
        self.source.starts_with("derived.")
            || self.source == "captured_floor"
            || self.source == "recovered_backup"
    }

    pub fn is_idb(&self) -> bool {
        self.source.starts_with("idb.") || self.source.starts_with("edge.idb.")
    }

    pub fn is_raw(&self) -> bool {
        !self.is_derived() && self.reply_count.is_some() && self.latest_reply.is_some()
    }

    pub fn is_live(&self) -> bool {
        self.is_raw() && !self.is_historical()
    }
}

pub fn canonical_users(users: &[String]) -> Vec<String> {
    let mut out = users.to_vec();
    out.sort();
    out.dedup();
    out
}

pub fn users_are_canonical(users: &[String]) -> bool {
    let canon = canonical_users(users);
    users == canon.as_slice()
}

/// `ms-counter-device`. Compared as integers, never as strings.
pub fn parse_hlc(value: &str) -> Option<(u128, u128, &str)> {
    let (ms, rest) = value.split_once('-')?;
    let (counter, device) = rest.split_once('-')?;
    if device.is_empty() || !ms.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    if !counter.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    Some((ms.parse().ok()?, counter.parse().ok()?, device))
}

pub fn hlc_cmp(left: &str, right: &str) -> Option<std::cmp::Ordering> {
    let (lm, lc, _) = parse_hlc(left)?;
    let (rm, rc, _) = parse_hlc(right)?;
    Some(lm.cmp(&rm).then(lc.cmp(&rc)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_hlc_orders_counter_10_after_9() {
        let low = "1000-9-01DEVICE";
        let high = "1000-10-01DEVICE";
        assert!(hlc_cmp(high, low).unwrap().is_gt());
        assert!(high < low, "lexical order puts counter 10 before 9");
    }
}
