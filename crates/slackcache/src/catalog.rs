use std::fs;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};
use crate::model::{
    DirectoryRecord, Generation, ImportReport, Message, Observation, Reject, Sighting, Snapshot,
    ThreadInfo, Version,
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
                    "thread" => cat.observations.push(read_json(&path)?),
                    "reject" => cat.rejects.push(read_json(&path)?),
                    "summary" => cat.threads.push(read_json(&path)?),
                    "snapshot" => cat.snapshots.push(read_json(&path)?),
                    "generation" => cat.generations.push(read_json(&path)?),
                    "directory" => cat.directory.push(read_json(&path)?),
                    "link" => cat.links.push(read_json(&path)?),
                    _ => {}
                }
            }
        }
        Ok(cat)
    }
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
