use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};
use crate::model::{
    hlc_cmp, DirectoryRecord, Generation, ImportReport, Message, Observation, Reject, Sighting,
    Snapshot, ThreadInfo, Version,
};
use crate::store::{list_device_ids, read_json};

#[derive(Debug, Default)]
pub struct Catalog {
    pub live_root: PathBuf,
    pub devices: Vec<String>,
    pub messages: Vec<Message>,
    pub versions: Vec<Version>,
    pub sightings: Vec<Sighting>,
    pub observations: Vec<Observation>,
    pub rejects: Vec<Reject>,
    pub threads: Vec<ThreadInfo>,
    pub snapshots: Vec<Snapshot>,
    pub generations: Vec<Generation>,
    pub directory: Vec<DirectoryRecord>,
    pub links: Vec<Link>,
    pub reports: Vec<ImportReport>,
    pub conflict_files: Vec<PathBuf>,
    pub bytes: u64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Link {
    pub channel_id: String,
    pub thread_ts: String,
    pub source: String,
    pub pair_key: String,
    pub snapshot_id: String,
    /// Filled from the device directory at load. Not written into the file.
    #[serde(skip)]
    pub device_id: String,
}

impl Catalog {
    pub fn load(live_root: &Path) -> Result<Self> {
        let mut cat = Catalog {
            live_root: live_root.to_path_buf(),
            ..Catalog::default()
        };
        if !live_root.exists() {
            return Ok(cat);
        }
        cat.devices = list_device_ids(live_root)?;
        for device in &cat.devices {
            let root = live_root.join(device);
            let report = root.join("import-report.json");
            if report.is_file() {
                cat.reports.push(read_json(&report)?);
            }
            let mut files = Vec::new();
            collect(&root, &mut files, &mut cat.conflict_files, &mut cat.bytes)?;
            for path in files {
                let rel = path.strip_prefix(&root).unwrap_or(&path);
                let kind = rel
                    .components()
                    .next()
                    .and_then(|c| c.as_os_str().to_str())
                    .unwrap_or("");
                match kind {
                    "message" => cat.messages.push(read_json(&path)?),
                    "version" => cat.versions.push(read_json(&path)?),
                    "sighting" => cat.sightings.push(read_json(&path)?),
                    "thread" => {
                        let mut row: Observation = read_json(&path)?;
                        row.device_id.clone_from(device);
                        cat.observations.push(row);
                    }
                    "reject" => {
                        let mut row: Reject = read_json(&path)?;
                        row.device_id.clone_from(device);
                        cat.rejects.push(row);
                    }
                    "summary" => cat.threads.push(read_json(&path)?),
                    "snapshot" => cat.snapshots.push(read_json(&path)?),
                    "generation" => cat.generations.push(read_json(&path)?),
                    "directory" => cat.directory.push(read_json(&path)?),
                    "link" => {
                        let mut row: Link = read_json(&path)?;
                        row.device_id.clone_from(device);
                        cat.links.push(row);
                    }
                    _ => {}
                }
            }
        }
        dedup(&mut cat);
        Ok(cat)
    }
}

/// Versions written under one device directory, ignoring every other laptop.
pub fn device_version_digest(live_root: &Path, device_id: &str) -> Result<String> {
    let root = live_root.join(device_id).join("version");
    let mut files = Vec::new();
    let mut conflicts = Vec::new();
    let mut bytes = 0u64;
    collect(&root, &mut files, &mut conflicts, &mut bytes)?;
    let mut versions = Vec::new();
    for path in files {
        versions.push(read_json(&path)?);
    }
    Ok(version_digest(&versions))
}

fn dedup(cat: &mut Catalog) {
    cat.messages = merge_messages(std::mem::take(&mut cat.messages));
    cat.versions = keep(
        std::mem::take(&mut cat.versions),
        |v| (v.channel_id.clone(), v.ts.clone(), v.content_sha256.clone()),
        |new, old| new.text < old.text,
    );
    cat.sightings = keep(
        std::mem::take(&mut cat.sightings),
        |s| {
            (
                s.device_id.clone(),
                s.channel_id.clone(),
                s.ts.clone(),
                s.content_sha256.clone(),
                s.source.clone(),
            )
        },
        |_, _| false,
    );
    cat.observations = keep(
        std::mem::take(&mut cat.observations),
        |o| {
            (
                o.device_id.clone(),
                o.channel_id.clone(),
                o.thread_ts.clone(),
                o.source.clone(),
                o.reply_count,
                o.latest_reply.clone(),
            )
        },
        |new, old| (&new.first_seen, &new.last_seen) < (&old.first_seen, &old.last_seen),
    );
    cat.threads = keep(
        std::mem::take(&mut cat.threads),
        |t| (t.channel_id.clone(), t.thread_ts.clone()),
        |new, old| {
            (
                coverage_rank(&new.coverage_state),
                new.reply_count_reported.unwrap_or(0),
            ) > (
                coverage_rank(&old.coverage_state),
                old.reply_count_reported.unwrap_or(0),
            )
        },
    );
    cat.snapshots = keep(
        std::mem::take(&mut cat.snapshots),
        |s| (s.device_id.clone(), s.snapshot_id.clone()),
        |_, _| false,
    );
    cat.generations = keep(
        std::mem::take(&mut cat.generations),
        |g| g.state_sha256.clone(),
        |new, old| new.last_seen > old.last_seen,
    );
    cat.directory = keep(
        std::mem::take(&mut cat.directory),
        |d| (d.kind.clone(), d.id.clone()),
        |new, old| hlc_cmp(&new.updated_hlc, &old.updated_hlc).is_some_and(|ord| ord.is_gt()),
    );
    cat.links = keep(
        std::mem::take(&mut cat.links),
        |l| {
            (
                l.device_id.clone(),
                l.channel_id.clone(),
                l.thread_ts.clone(),
                l.source.clone(),
                l.pair_key.clone(),
                l.snapshot_id.clone(),
            )
        },
        |_, _| false,
    );
    cat.rejects = dedup_rejects(std::mem::take(&mut cat.rejects));
}

fn merge_messages(items: Vec<crate::model::Message>) -> Vec<crate::model::Message> {
    let mut map: BTreeMap<(String, String), crate::model::Message> = BTreeMap::new();
    for item in items {
        let key = (item.channel_id.clone(), item.ts.clone());
        match map.get_mut(&key) {
            Some(old) => {
                let first_seen = min_stamp(&old.first_seen, &item.first_seen);
                let ingested_at = min_stamp(&old.ingested_at, &item.ingested_at);
                let last_seen = max_stamp(&old.last_seen, &item.last_seen);
                if (&item.last_seen, &item.ingested_at) > (&old.last_seen, &old.ingested_at) {
                    *old = item;
                }
                old.first_seen = first_seen;
                old.ingested_at = ingested_at;
                old.last_seen = last_seen;
            }
            None => {
                map.insert(key, item);
            }
        }
    }
    map.into_values().collect()
}

fn min_stamp(a: &str, b: &str) -> String {
    if a <= b {
        a.into()
    } else {
        b.into()
    }
}

fn max_stamp(a: &str, b: &str) -> String {
    if a >= b {
        a.into()
    } else {
        b.into()
    }
}

fn coverage_rank(state: &str) -> i32 {
    match state {
        "complete" => 4,
        "partial" => 3,
        "never_opened" => 2,
        "no_replies" => 1,
        _ => 0,
    }
}

fn keep<T, K: Ord>(
    items: Vec<T>,
    key: impl Fn(&T) -> K,
    replace: impl Fn(&T, &T) -> bool,
) -> Vec<T> {
    let mut map: BTreeMap<K, T> = BTreeMap::new();
    for item in items {
        let k = key(&item);
        if map.get(&k).is_some_and(|old| !replace(&item, old)) {
            continue;
        }
        map.insert(k, item);
    }
    map.into_values().collect()
}

fn dedup_rejects(items: Vec<Reject>) -> Vec<Reject> {
    let mut map: BTreeMap<
        (
            String,
            String,
            String,
            String,
            String,
            Option<i64>,
            Option<String>,
        ),
        Reject,
    > = BTreeMap::new();
    for item in items {
        let key = (
            item.device_id.clone(),
            item.channel_id.clone(),
            item.thread_ts.clone(),
            item.source.clone(),
            item.reason.clone(),
            item.reply_count,
            item.latest_reply.clone(),
        );
        if let Some(old) = map.get_mut(&key) {
            old.n += item.n;
            if item.first_seen < old.first_seen {
                old.first_seen.clone_from(&item.first_seen);
            }
            if item.last_seen > old.last_seen {
                old.last_seen.clone_from(&item.last_seen);
            }
        } else {
            map.insert(key, item);
        }
    }
    map.into_values().collect()
}

fn collect(
    dir: &Path,
    files: &mut Vec<PathBuf>,
    conflicts: &mut Vec<PathBuf>,
    bytes: &mut u64,
) -> Result<()> {
    if !dir.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(dir).map_err(Error::from)? {
        let entry = entry?;
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().to_string();
        if name == "writer.lock" || name.ends_with(".tmp") || name == "FORMAT" {
            continue;
        }
        if name.contains(" (") || name.to_ascii_lowercase().contains("conflict") {
            conflicts.push(path);
            continue;
        }
        let ft = entry.file_type()?;
        if ft.is_dir() {
            collect(&path, files, conflicts, bytes)?;
        } else if ft.is_file() {
            *bytes += entry.metadata()?.len();
            if name.ends_with(".json") && name != "import-report.json" {
                files.push(path);
            }
        }
    }
    Ok(())
}

pub fn version_digest(versions: &[Version]) -> String {
    let mut rows: Vec<String> = versions
        .iter()
        .map(|v| serde_json::json!([v.channel_id, v.ts, v.content_sha256, v.text]).to_string())
        .collect();
    rows.sort();
    crate::canon::sha256_hex(rows.join("\n").as_bytes())
}
