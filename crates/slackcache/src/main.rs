use std::fs;
use std::path::{Path, PathBuf};

use clap::{Parser, Subcommand};
use serde_json::Value;

use slackcache::catalog::Catalog;
use slackcache::verify::verify;

#[derive(Parser)]
#[command(name = "slackcache")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Read-only acceptance report for the live folder.
    Verify {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        live: Option<PathBuf>,
    },
    /// Copy one old archive.db into this device's tree. Read-only on the database.
    Import {
        #[arg(long)]
        archive: PathBuf,
        #[arg(long)]
        live: Option<PathBuf>,
        #[arg(long)]
        device_id: Option<String>,
    },
    Doctor {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        live: Option<PathBuf>,
    },
    /// Remove this device's `*.tmp` files. Never deletes archive.db or another device.
    Cleanup {
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        live: Option<PathBuf>,
    },
    Harvest {
        #[arg(long)]
        once: bool,
        #[arg(long)]
        live: Option<PathBuf>,
        #[arg(long)]
        profile: Vec<PathBuf>,
    },
    Snapshot {
        #[arg(long)]
        once: bool,
    },
    Daemon,
    Mcp {
        #[arg(long)]
        live: Option<PathBuf>,
    },
}

fn main() {
    if let Err(err) = run() {
        eprintln!("slackcache: {err}");
        std::process::exit(1);
    }
}

fn run() -> slackcache::Result<()> {
    match Cli::parse().cmd {
        Cmd::Verify { json, live } => {
            let live = live.unwrap_or_else(default_live);
            let report = verify(&Catalog::load(&live)?);
            if json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                println!("ok={} bytes={}", report.ok, report.bytes);
                for check in &report.checks {
                    println!(
                        "{} {} actual={} expected={}",
                        check.id, check.pass, check.actual, check.expected
                    );
                }
            }
            if !report.ok {
                std::process::exit(1);
            }
        }
        Cmd::Import {
            archive,
            live,
            device_id,
        } => {
            let live = live.unwrap_or_else(default_live);
            let device_id = match device_id {
                Some(id) => id,
                None => read_device_id(&default_data())?,
            };
            let report = slackcache::import::import_archive(&archive, &live, &device_id)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Cmd::Doctor { json, live } => {
            let live = live.unwrap_or_else(default_live);
            let cat = Catalog::load(&live)?;
            let body = serde_json::json!({
                "format": slackcache::model::FORMAT_VERSION,
                "schema_version": slackcache::model::ACCEPTANCE_SCHEMA,
                "live": live,
                "devices": cat.devices,
                "messages": cat.messages.len(),
                "versions": cat.versions.len(),
                "observations": cat.observations.len(),
                "bytes": cat.bytes,
                "archive_db_retained": default_data().join("archive.db").exists(),
            });
            print_body(json, &body)?;
        }
        Cmd::Cleanup {
            dry_run,
            json,
            live,
        } => {
            let live = live.unwrap_or_else(default_live);
            let device = read_device_id(&default_data())?;
            slackcache::error::path_component(&device)?;
            let _lock = slackcache::store::DeviceWriter::create(&live, &device)?;
            let root = live.join(&device);
            let mut removed = Vec::new();
            if root.is_dir() {
                collect_tmp(&root, &mut removed)?;
            }
            if !dry_run {
                for path in &removed {
                    let _ = fs::remove_file(path);
                }
            }
            print_body(
                json,
                &serde_json::json!({
                    "dry_run": dry_run,
                    "device_id": device,
                    "candidates": removed,
                    "kept": ["archive.db", "backup-pre-issue29", "other-device-trees"],
                }),
            )?;
        }
        Cmd::Harvest { live, profile, .. } => {
            let live = live.unwrap_or_else(default_live);
            let device = read_device_id(&default_data())?;
            let report = slackcache::harvest::harvest_once(&live, &device, &profile)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Cmd::Snapshot { .. } => {
            let device = read_device_id(&default_data())?;
            let report = slackcache::harvest::harvest_once(&default_live(), &device, &[])?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Cmd::Daemon => {
            let device = read_device_id(&default_data())?;
            let live = default_live();
            loop {
                let report = slackcache::harvest::harvest_once(&live, &device, &[])?;
                eprintln!("{}", serde_json::to_string(&report)?);
                std::thread::sleep(std::time::Duration::from_secs(900));
            }
        }
        Cmd::Mcp { live } => {
            slackcache::mcp::serve(&live.unwrap_or_else(default_live))?;
        }
    }
    Ok(())
}

fn print_body(json: bool, body: &Value) -> slackcache::Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(body)?);
    } else {
        println!("{body}");
    }
    Ok(())
}

fn default_data() -> PathBuf {
    let local = std::env::var("LOCALAPPDATA").unwrap_or_else(|_| ".".into());
    PathBuf::from(local).join("slackcache")
}

fn default_live() -> PathBuf {
    if let Ok(path) = std::env::var("SLACKCACHE_LIVE") {
        return PathBuf::from(path);
    }
    if let Ok(one) = std::env::var("OneDriveCommercial").or_else(|_| std::env::var("OneDrive")) {
        return PathBuf::from(one)
            .join("Projects")
            .join("slackcache")
            .join("live");
    }
    default_data().join("live")
}

fn read_device_id(data: &Path) -> slackcache::Result<String> {
    let text = fs::read_to_string(data.join("device.json"))?;
    let value: Value = serde_json::from_str(&text)?;
    value
        .get("device_id")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| slackcache::Error::msg("device.json has no device_id"))
}

fn collect_tmp(dir: &Path, out: &mut Vec<PathBuf>) -> slackcache::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            collect_tmp(&path, out)?;
        } else if path.extension().and_then(|e| e.to_str()) == Some("tmp") {
            out.push(path);
        }
    }
    Ok(())
}
