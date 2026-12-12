//! One device tree under `live/{device_id}/`. Writers refuse every other device id.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use fs2::FileExt;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::canon::canonical_from;
use crate::error::{join_under, path_component, Error, Result};
use crate::model::{
    DirectoryRecord, Generation, ImportReport, Message, Observation, Reject, Sighting, Snapshot,
    ThreadInfo, Version, FORMAT_VERSION,
};

pub struct DeviceWriter {
    root: PathBuf,
    device_id: String,
    _lock: File,
}

impl DeviceWriter {
    pub fn create(live_root: &Path, device_id: &str) -> Result<Self> {
        let root = join_under(live_root, &[device_id])?;
        fs::create_dir_all(&root)?;
        let lock_path = root.join("writer.lock");
        let lock = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&lock_path)?;
        lock.try_lock_exclusive()
            .map_err(|_| Error::msg(format!("device {device_id} is already open for writing")))?;
        let writer = Self {
            root,
            device_id: device_id.to_string(),
            _lock: lock,
        };
        writer.write_format()?;
        Ok(writer)
    }

    pub fn device_id(&self) -> &str {
        &self.device_id
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Pick a snapshot filename that does not exist yet. The file is written later.
    pub fn reserve_snapshot_id(&self, base: &str) -> Result<String> {
        let dir = self.root.join("snapshot");
        fs::create_dir_all(&dir)?;
        for n in 0..1001 {
            let id = if n == 0 {
                base.to_string()
            } else {
                format!("{base}-{n}")
            };
            path_component(&id)?;
            if !dir.join(format!("{id}.json")).is_file() {
                return Ok(id);
            }
        }
        Err(Error::msg("snapshot id collision"))
    }

    pub fn write_format(&self) -> Result<()> {
        let path = self.root.join("FORMAT");
        if path.exists() {
            let text = fs::read_to_string(&path)?;
            if text.trim() != FORMAT_VERSION {
                return Err(Error::msg(format!(
                    "FORMAT is {}, expected {FORMAT_VERSION}",
                    text.trim()
                )));
            }
            return Ok(());
        }
        atomic_create(&path, format!("{FORMAT_VERSION}\n").as_bytes())?;
        Ok(())
    }

    pub fn put_message(&self, message: &Message) -> Result<bool> {
        self.create_json(
            &["message", &message.channel_id, &message.ts],
            "json",
            message,
        )
    }

    pub fn put_version(&self, version: &Version) -> Result<bool> {
        self.create_json(
            &[
                "version",
                &version.channel_id,
                &version.ts,
                &version.content_sha256,
            ],
            "json",
            version,
        )
    }

    pub fn put_sighting(&self, sighting: &Sighting) -> Result<bool> {
        if sighting.device_id != self.device_id {
            return Err(Error::msg(format!(
                "refusing to write sighting for device {}",
                sighting.device_id
            )));
        }
        self.create_json(
            &[
                "sighting",
                &sighting.channel_id,
                &sighting.ts,
                &sighting.content_sha256,
                &sighting.source,
            ],
            "json",
            sighting,
        )
    }

    pub fn put_observation(&self, obs: &Observation) -> Result<bool> {
        self.create_json(
            &[
                "thread",
                &obs.channel_id,
                &obs.thread_ts,
                &obs.source,
                &obs.pair_key(),
            ],
            "json",
            obs,
        )
    }

    pub fn put_link(&self, obs: &Observation, snapshot_id: &str) -> Result<bool> {
        self.create_json(
            &[
                "link",
                &obs.channel_id,
                &obs.thread_ts,
                &obs.source,
                &obs.pair_key(),
                snapshot_id,
            ],
            "json",
            &serde_json::json!({
                "channel_id": obs.channel_id,
                "thread_ts": obs.thread_ts,
                "source": obs.source,
                "pair_key": obs.pair_key(),
                "snapshot_id": snapshot_id,
            }),
        )
    }

    pub fn put_reject(&self, reject: &Reject) -> Result<bool> {
        let key = crate::canon::sha256_hex(
            format!(
                "{}|{}|{}|{}",
                reject.source,
                reject.reason,
                reject
                    .reply_count
                    .map(|n| n.to_string())
                    .unwrap_or_default(),
                reject.latest_reply.clone().unwrap_or_default()
            )
            .as_bytes(),
        );
        self.create_json(
            &[
                "reject",
                &reject.channel_id,
                &reject.thread_ts,
                &reject.reason,
                &key,
            ],
            "json",
            reject,
        )
    }

    pub fn put_thread(&self, thread: &ThreadInfo) -> Result<bool> {
        self.create_json(
            &["summary", &thread.channel_id, &thread.thread_ts],
            "json",
            thread,
        )
    }

    pub fn put_snapshot(&self, snapshot: &Snapshot) -> Result<bool> {
        if snapshot.device_id != self.device_id {
            return Err(Error::msg("refusing snapshot for another device"));
        }
        self.create_json(&["snapshot", &snapshot.snapshot_id], "json", snapshot)
    }

    pub fn put_generation(&self, generation: &Generation) -> Result<bool> {
        if generation.device_id != self.device_id {
            return Err(Error::msg("refusing generation for another device"));
        }
        self.create_json(
            &["generation", &generation.state_sha256],
            "json",
            generation,
        )
    }

    pub fn put_directory(&self, record: &DirectoryRecord) -> Result<bool> {
        self.create_json(&["directory", &record.kind, &record.id], "json", record)
    }

    pub fn put_embedding(&self, text_sha256: &str, bytes: &[u8]) -> Result<bool> {
        if text_sha256.len() != 64 || bytes.len() % 4 != 0 {
            return Err(Error::msg("embedding must be a sha256 name and f32 bytes"));
        }
        let path = join_under(&self.root, &["emb", text_sha256])?.with_extension("f32");
        atomic_create(&path, bytes)
    }

    pub fn put_import_report(&self, report: &ImportReport) -> Result<()> {
        let path = self.root.join("import-report.json");
        atomic_replace(&path, canonical_from(report)?.as_bytes())?;
        Ok(())
    }

    pub fn replace_message(&self, message: &Message) -> Result<()> {
        let parent = join_under(&self.root, &["message", &message.channel_id])?;
        let stem = path_component(&message.ts)?;
        let path = parent.join(format!("{stem}.json"));
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        atomic_replace(&path, format!("{}\n", canonical_from(message)?).as_bytes())
    }

    fn create_json<T: Serialize>(&self, parts: &[&str], _stem: &str, value: &T) -> Result<bool> {
        let parent = join_under(&self.root, &parts[..parts.len() - 1])?;
        let stem = path_component(parts[parts.len() - 1])?;
        let path = parent.join(format!("{stem}.json"));
        atomic_create(&path, format!("{}\n", canonical_from(value)?).as_bytes())
    }
}

fn atomic_create(path: &Path, bytes: &[u8]) -> Result<bool> {
    if path.exists() {
        return Ok(false);
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = temp_path(path);
    {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    match fs::rename(&tmp, path) {
        Ok(()) => Ok(true),
        Err(err) => {
            let _ = fs::remove_file(&tmp);
            if path.exists() {
                Ok(false)
            } else {
                Err(err.into())
            }
        }
    }
}

fn atomic_replace(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = temp_path(path);
    {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    Ok(())
}

fn temp_path(path: &Path) -> PathBuf {
    let mut tmp = path.as_os_str().to_os_string();
    tmp.push(".tmp");
    PathBuf::from(tmp)
}

pub fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let text = fs::read_to_string(path)?;
    Ok(serde_json::from_str(&text)?)
}

pub fn list_device_ids(live_root: &Path) -> Result<Vec<String>> {
    if !live_root.exists() {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    for entry in fs::read_dir(live_root)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('.') {
            continue;
        }
        ids.push(name);
    }
    ids.sort();
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Message;

    fn sample(ts: &str) -> Message {
        Message {
            channel_id: "CTESTCHAN1".into(),
            ts: ts.into(),
            workspace_key: "TTEST".into(),
            user_id: Some("U1".into()),
            bot_id: None,
            thread_ts: None,
            is_reply: false,
            subtype: None,
            text: "hello".into(),
            search_text: "hello".into(),
            current_sha256: "abc".into(),
            deleted_state: "none".into(),
            is_edit_artifact: false,
            ingested_at: "2026-12-01T00:00:00.000000Z".into(),
            first_seen: "2026-12-01T00:00:00.000000Z".into(),
            last_seen: "2026-12-01T00:00:00.000000Z".into(),
            reply_count: None,
            latest_reply: None,
            reply_users: Vec::new(),
        }
    }

    #[test]
    fn create_if_absent_and_device_guard() {
        let dir = std::env::temp_dir().join(format!("slackcache-store-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let writer = DeviceWriter::create(&dir, "DEVICE1").unwrap();
        let msg = sample("1.000000");
        assert!(writer.put_message(&msg).unwrap());
        assert!(!writer.put_message(&msg).unwrap());
        let foreign = Sighting {
            channel_id: "CTESTCHAN1".into(),
            ts: "1.000000".into(),
            content_sha256: "abc".into(),
            device_id: "OTHER".into(),
            source: "redux.messages".into(),
            first_seen: msg.first_seen.clone(),
            last_seen: msg.last_seen.clone(),
            sightings: 1,
            first_snapshot_id: None,
            last_snapshot_id: None,
            ingested_at: msg.ingested_at.clone(),
        };
        assert!(writer.put_sighting(&foreign).is_err());
        let _ = fs::remove_dir_all(&dir);
    }
}
