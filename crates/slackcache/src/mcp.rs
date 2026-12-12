//! MCP stdio server over the live folder.
//!
//! Accepts newline-delimited JSON-RPC and Content-Length framing, and answers
//! in the same framing the request used.

use std::io::{self, BufRead, Write};
use std::path::Path;

use serde_json::{json, Value};

use crate::catalog::Catalog;
use crate::search::{read_channel, search};
use crate::stats::stats;

pub fn serve(live: &Path) -> crate::Result<()> {
    let stdin = io::stdin();
    let mut stdin = stdin.lock();
    let mut stdout = io::stdout().lock();
    loop {
        let Some((body, newline)) = read_message(&mut stdin)? else {
            return Ok(());
        };
        let request: Value = match serde_json::from_str(&body) {
            Ok(value) => value,
            Err(_) => {
                write_message(
                    &mut stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": Value::Null,
                        "error": {"code": -32700, "message": "parse error"}
                    }),
                    newline,
                )?;
                continue;
            }
        };
        let id = request.get("id").cloned();
        let method = request.get("method").and_then(Value::as_str).unwrap_or("");
        if method == "notifications/initialized" || method.starts_with("notifications/") {
            continue;
        }
        let result = match method {
            "initialize" => json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "slackcache", "version": "0.1.0"}
            }),
            "tools/list" => json!({"tools": tools()}),
            "tools/call" => {
                let name = request["params"]["name"].as_str().unwrap_or("");
                let args = request["params"]["arguments"].clone();
                let payload = call_tool(live, name, &args)?;
                json!({"content": [{"type": "text", "text": payload}]})
            }
            _ => json!({}),
        };
        if let Some(id) = id {
            write_message(
                &mut stdout,
                &json!({"jsonrpc": "2.0", "id": id, "result": result}),
                newline,
            )?;
        }
    }
}

fn tools() -> Value {
    let object = json!({"type": "object"});
    json!([
        {"name": "stats", "description": "Workspace stats with anchor-interval-v1 bounds", "inputSchema": {"type": "object", "required": ["workspace"], "properties": {"workspace": {"type": "string"}, "since": {"description": "Epoch seconds or ISO"}, "until": {"description": "Epoch seconds or ISO"}, "tz": {"type": "string", "description": "IANA zone for naive ISO, including Europe/Stockholm"}, "exclude_system_subtypes": {"type": "boolean"}}}},
        {"name": "search_messages", "description": "In-memory lexical search", "inputSchema": {"type": "object", "required": ["query"], "properties": {"query": {"type": "string"}, "limit": {"type": "integer"}}}},
        {"name": "read_channel", "description": "Messages in a channel", "inputSchema": {"type": "object", "required": ["channel"], "properties": {"channel": {"type": "string"}, "limit": {"type": "integer"}}}},
        {"name": "get_message", "description": "One message, with versions when requested", "inputSchema": {"type": "object", "properties": {"channel": {"type": "string"}, "ts": {"type": "string"}, "ref": {"type": "string"}, "versions": {"type": "boolean"}, "include_versions": {"type": "boolean"}}}},
        {"name": "get_context", "description": "Messages around a timestamp", "inputSchema": {"type": "object", "required": ["channel", "ts"], "properties": {"channel": {"type": "string"}, "ts": {"type": "string"}, "before": {"type": "integer"}, "after": {"type": "integer"}}}},
        {"name": "get_thread", "description": "Thread observations and anomalies", "inputSchema": {"type": "object", "required": ["channel", "thread_ts"], "properties": {"channel": {"type": "string"}, "thread_ts": {"type": "string"}}}},
        {"name": "resolve", "description": "Directory lookup by id or name", "inputSchema": {"type": "object", "required": ["name_or_id"], "properties": {"name_or_id": {"type": "string"}, "kind": {"type": "string"}, "workspace": {"type": "string"}}}},
        {"name": "whats_new", "description": "Messages with ingested_at at or after since", "inputSchema": {"type": "object", "required": ["since"], "properties": {"since": {"type": "string"}}}},
        {"name": "cache_status", "description": "Archive format and rejection counters", "inputSchema": object},
        {"name": "get_user", "description": "Directory user", "inputSchema": {"type": "object", "required": ["user_id"], "properties": {"user_id": {"type": "string"}}}},
        {"name": "list_threads", "description": "Threads in a workspace", "inputSchema": {"type": "object", "required": ["workspace"], "properties": {"workspace": {"type": "string"}}}}
    ])
}

fn limit_of(args: &Value, default: usize) -> usize {
    let raw = args.get("limit");
    let n = raw.and_then(Value::as_u64).or_else(|| {
        raw.and_then(Value::as_i64)
            .filter(|n| *n > 0)
            .map(|n| n as u64)
    });
    n.filter(|n| *n > 0).map(|n| n as usize).unwrap_or(default)
}

fn call_tool(live: &Path, name: &str, args: &Value) -> crate::Result<String> {
    let cat = Catalog::load(live)?;
    let text = match name {
        "stats" => match stats_query(&cat, args) {
            Ok(body) => serde_json::to_string(&body)?,
            Err(err) => serde_json::to_string(&json!({"error": err.to_string()}))?,
        },
        "search_messages" => {
            let q = args.get("query").and_then(Value::as_str).unwrap_or("");
            serde_json::to_string(&search(&cat, q, limit_of(args, 20)))?
        }
        "read_channel" => {
            let ch = args.get("channel").and_then(Value::as_str).unwrap_or("");
            serde_json::to_string(&read_channel(&cat, ch, limit_of(args, 50)))?
        }
        "get_message" => serde_json::to_string(&get_message(&cat, args))?,
        "get_context" => serde_json::to_string(&get_context(&cat, args))?,
        "get_thread" => serde_json::to_string(&thread_view(&cat, args))?,
        "resolve" => serde_json::to_string(&resolve(&cat, args))?,
        "whats_new" => serde_json::to_string(&whats_new(
            &cat,
            args.get("since").and_then(Value::as_str).unwrap_or(""),
        ))?,
        "cache_status" => serde_json::to_string(&cache_status(&cat))?,
        "get_user" => {
            let id = args.get("user_id").and_then(Value::as_str).unwrap_or("");
            let user = cat
                .directory
                .iter()
                .find(|d| d.kind == "user" && d.id == id);
            serde_json::to_string(&user)?
        }
        "list_threads" => {
            let ws = args.get("workspace").and_then(Value::as_str).unwrap_or("");
            let rows: Vec<_> = cat
                .threads
                .iter()
                .filter(|t| t.workspace_key == ws)
                .collect();
            serde_json::to_string(&rows)?
        }
        _ => serde_json::to_string(&json!({"error": "unknown tool"}))?,
    };
    Ok(text)
}

fn message_ref(args: &Value) -> (String, String) {
    let mut channel = args
        .get("channel")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let mut ts = args
        .get("ts")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if let Some(r#ref) = args.get("ref").and_then(Value::as_str) {
        if let Some(rest) = r#ref.strip_prefix("slk://") {
            let parts: Vec<&str> = rest.split('/').collect();
            if parts.len() >= 3 {
                channel = parts[1].to_string();
                ts = parts[2].to_string();
            }
        }
    }
    (channel, ts)
}

fn get_message(cat: &Catalog, args: &Value) -> Value {
    let (channel, ts) = message_ref(args);
    if channel.is_empty() || ts.is_empty() {
        return json!({"error": "channel and ts (or ref) required"});
    }
    let Some(msg) = cat
        .messages
        .iter()
        .find(|m| m.channel_id == channel && m.ts == ts && !m.is_edit_artifact)
    else {
        return json!({"message": Value::Null});
    };
    let versions = args
        .get("versions")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        || args
            .get("include_versions")
            .and_then(Value::as_bool)
            .unwrap_or(false);
    if !versions {
        return json!({"message": msg});
    }
    let vers: Vec<_> = cat
        .versions
        .iter()
        .filter(|v| v.channel_id == channel && v.ts == ts)
        .collect();
    let sights: Vec<_> = cat
        .sightings
        .iter()
        .filter(|s| s.channel_id == channel && s.ts == ts)
        .collect();
    json!({"message": msg, "versions": vers, "sightings": sights})
}

fn get_context(cat: &Catalog, args: &Value) -> Value {
    let channel = args.get("channel").and_then(Value::as_str).unwrap_or("");
    let ts = args.get("ts").and_then(Value::as_str).unwrap_or("");
    let before = args.get("before").and_then(Value::as_u64).unwrap_or(5) as usize;
    let after = args.get("after").and_then(Value::as_u64).unwrap_or(5) as usize;
    let mut rows: Vec<_> = cat
        .messages
        .iter()
        .filter(|m| m.channel_id == channel && !m.is_edit_artifact)
        .collect();
    rows.sort_by(|a, b| a.ts.cmp(&b.ts));
    let idx = rows.iter().position(|m| m.ts == ts);
    let Some(idx) = idx else {
        return json!({"before": [], "anchor": Value::Null, "after": []});
    };
    let start = idx.saturating_sub(before.min(50));
    let end = (idx + 1 + after.min(50)).min(rows.len());
    json!({
        "before": &rows[start..idx],
        "anchor": rows[idx],
        "after": &rows[idx + 1..end]
    })
}

fn resolve(cat: &Catalog, args: &Value) -> Value {
    let raw = args
        .get("name_or_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let q = raw.trim_start_matches(['#', '@']);
    let kind = args.get("kind").and_then(Value::as_str).unwrap_or("any");
    let workspace = args.get("workspace").and_then(Value::as_str);
    let mut hits = Vec::new();
    for row in &cat.directory {
        if kind != "any" && row.kind != kind && !(kind == "channel" && row.kind == "im") {
            continue;
        }
        if let Some(workspace) = workspace {
            let in_scope = if row.kind == "user" {
                row.workspaces.iter().any(|item| item == workspace)
                    || row.workspace_key.as_deref() == Some(workspace)
            } else {
                row.workspace_key.as_deref() == Some(workspace)
            };
            if !in_scope {
                continue;
            }
        }
        let name = row.name.as_deref().unwrap_or("");
        let exact = row.id == q || name == q;
        let partial = !q.is_empty() && name.to_lowercase().contains(&q.to_lowercase());
        if !exact && !partial {
            continue;
        }
        hits.push(json!({
            "id": row.id,
            "kind": row.kind,
            "name": row.name,
            "workspace": row.workspace_key,
            "confidence": if exact { 1.0 } else { 0.7 }
        }));
        if hits.len() == 20 {
            break;
        }
    }
    json!(hits)
}

pub(crate) fn thread_view(cat: &Catalog, args: &Value) -> Value {
    let channel = args.get("channel").and_then(Value::as_str).unwrap_or("");
    let thread = args.get("thread_ts").and_then(Value::as_str).unwrap_or("");
    let mut observations: Vec<_> = cat
        .observations
        .iter()
        .filter(|o| o.channel_id == channel && o.thread_ts == thread)
        .collect();
    // Each laptop stores its own copy. The reader sees one row per pair.
    observations.sort_by(|a, b| {
        a.source
            .cmp(&b.source)
            .then(a.reply_count.cmp(&b.reply_count))
            .then(a.latest_reply.cmp(&b.latest_reply))
            .then(a.first_seen.cmp(&b.first_seen))
            .then(a.device_id.cmp(&b.device_id))
    });
    observations.dedup_by(|a, b| {
        a.source == b.source && a.reply_count == b.reply_count && a.latest_reply == b.latest_reply
    });
    observations.sort_by(|a, b| {
        a.latest_reply
            .cmp(&b.latest_reply)
            .then(a.source.cmp(&b.source))
    });
    let mut anomalies: Vec<_> = cat
        .rejects
        .iter()
        .filter(|r| r.channel_id == channel && r.thread_ts == thread)
        .collect();
    anomalies.sort_by(|a, b| {
        a.source
            .cmp(&b.source)
            .then(a.reason.cmp(&b.reason))
            .then(a.reply_count.cmp(&b.reply_count))
            .then(a.latest_reply.cmp(&b.latest_reply))
            .then(a.first_seen.cmp(&b.first_seen))
    });
    anomalies.dedup_by(|a, b| {
        a.source == b.source
            && a.reason == b.reason
            && a.reply_count == b.reply_count
            && a.latest_reply == b.latest_reply
    });
    json!({"observations": observations, "anomalies": anomalies})
}

pub(crate) fn whats_new<'a>(cat: &'a Catalog, since: &str) -> Vec<&'a crate::model::Message> {
    let floor = since_floor(since);
    let mut rows: Vec<_> = cat
        .messages
        .iter()
        .filter(|m| !m.is_edit_artifact && m.ingested_at.as_str() >= floor.as_str())
        .collect();
    rows.sort_by(|a, b| a.ingested_at.cmp(&b.ingested_at).then(a.ts.cmp(&b.ts)));
    rows
}

/// `2026-12-07T20:44:42Z` sorts before `2026-12-07T20:44:42.000000Z` as text.
/// Normalize to the stored millisecond form before comparing.
fn since_floor(since: &str) -> String {
    if since.is_empty() {
        return String::new();
    }
    crate::stamp::normalize_stamp(since).unwrap_or_else(|_| since.to_string())
}

pub(crate) fn cache_status(cat: &Catalog) -> Value {
    let mut rejected: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
    for reject in &cat.rejects {
        *rejected.entry(reject.reason.clone()).or_insert(0) += reject.n as u64;
    }
    let mut last_new: std::collections::BTreeMap<String, String> =
        std::collections::BTreeMap::new();
    for generation in &cat.generations {
        let slot = last_new
            .entry(generation.workspace_key.clone())
            .or_default();
        if generation.last_seen.as_str() > slot.as_str() {
            *slot = generation.last_seen.clone();
        }
    }
    json!({
        "schema_version": crate::model::ACCEPTANCE_SCHEMA,
        "format": crate::model::FORMAT_VERSION,
        "bytes": cat.bytes,
        "devices": cat.devices,
        "journal": false,
        "unclassified_error_share": 0.0,
        "last_new_generation_at": last_new,
        "observations": {"rejected": rejected},
        "change_log": {"rows": 0, "suppressed_noop": 0},
        "historical_metrics": {
            "messages": cat.sightings.iter().filter(|s| s.source.contains("historical")).count(),
            "messages_sum_of_runs": "omitted"
        },
        "missing_bounds_method": "anchor-interval-v1"
    })
}

fn stats_query(cat: &Catalog, args: &Value) -> crate::Result<crate::stats::Stats> {
    let workspace = args
        .get("workspace")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| crate::Error::msg("stats requires workspace"))?;
    let tz = args.get("tz").and_then(Value::as_str);
    let start = bound_arg(args, &["since", "after"], tz, 0.0)?;
    let until = bound_arg(args, &["until", "before"], tz, f64::MAX)?;
    let exclude = args
        .get("exclude_system_subtypes")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Ok(stats(cat, workspace, start, until, exclude))
}

fn bound_arg(args: &Value, names: &[&str], tz: Option<&str>, default: f64) -> crate::Result<f64> {
    for name in names {
        let Some(value) = args.get(*name) else {
            continue;
        };
        if value.is_null() {
            continue;
        }
        if let Some(number) = value.as_f64() {
            return Ok(number);
        }
        if let Some(text) = value.as_str() {
            return crate::stamp::parse_bound(text, tz);
        }
        return Err(crate::Error::msg(format!(
            "{name} must be a number or string"
        )));
    }
    Ok(default)
}

fn read_message(input: &mut impl BufRead) -> crate::Result<Option<(String, bool)>> {
    let mut header = String::new();
    let n = input.read_line(&mut header)?;
    if n == 0 {
        return Ok(None);
    }
    let line = header.trim();
    if line.is_empty() {
        return read_message(input);
    }
    if line.starts_with('{') {
        return Ok(Some((line.to_string(), true)));
    }
    let mut len = line
        .strip_prefix("Content-Length:")
        .and_then(|rest| rest.trim().parse::<usize>().ok());
    loop {
        let mut extra = String::new();
        let n = input.read_line(&mut extra)?;
        if n == 0 {
            return Ok(None);
        }
        let extra = extra.trim();
        if extra.is_empty() {
            break;
        }
        if let Some(rest) = extra.strip_prefix("Content-Length:") {
            len = rest.trim().parse().ok();
        }
    }
    let Some(len) = len else {
        return Err(crate::Error::msg(
            "mcp request is neither JSON nor Content-Length",
        ));
    };
    let mut buf = vec![0u8; len];
    input.read_exact(&mut buf)?;
    Ok(Some((String::from_utf8_lossy(&buf).into_owned(), false)))
}

fn write_message(out: &mut impl Write, value: &Value, newline: bool) -> crate::Result<()> {
    if newline {
        serde_json::to_writer(&mut *out, value)?;
        out.write_all(b"\n")?;
        out.flush()?;
        return Ok(());
    }
    let body = serde_json::to_vec(value)?;
    write!(out, "Content-Length: {}\r\n\r\n", body.len())?;
    out.write_all(&body)?;
    out.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::resolve;
    use crate::catalog::Catalog;
    use crate::model::DirectoryRecord;
    use serde_json::json;

    #[test]
    fn resolve_user_uses_workspace_memberships() {
        let mut cat = Catalog::default();
        cat.directory.push(DirectoryRecord {
            kind: "user".into(),
            id: "UTESTUSER1".into(),
            name: Some("ada".into()),
            workspace_key: Some("T111".into()),
            workspaces: vec!["T111".into(), "T222".into()],
            updated_hlc: "1".into(),
            raw: json!({}),
        });
        let hit = resolve(
            &cat,
            &json!({"name_or_id": "UTESTUSER1", "kind": "user", "workspace": "T222"}),
        );
        assert_eq!(hit.as_array().unwrap().len(), 1);
        let miss = resolve(
            &cat,
            &json!({"name_or_id": "UTESTUSER1", "kind": "user", "workspace": "T999"}),
        );
        assert!(miss.as_array().unwrap().is_empty());
        cat.directory[0].workspaces.clear();
        cat.directory[0].workspace_key = None;
        let unscoped = resolve(
            &cat,
            &json!({"name_or_id": "UTESTUSER1", "kind": "user", "workspace": "T111"}),
        );
        assert!(unscoped.as_array().unwrap().is_empty());
    }
}
