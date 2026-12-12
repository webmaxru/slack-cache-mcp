//! Port of `ingest/hashing.py` `content_sha256`.
//!
//! Version file names are this hash so an import digest matches `message_versions`.

use serde_json::{Map, Value};

use crate::canon::{canonical_value, sha256_hex};

pub fn content_sha256(msg: &Value) -> String {
    let payload = canonical_message_fields(msg);
    sha256_hex(canonical_value(&payload).as_bytes())
}

fn canonical_message_fields(msg: &Value) -> Value {
    let mut out = Map::new();
    let text = msg.get("text").and_then(Value::as_str).unwrap_or("");
    out.insert("text".into(), Value::String(text.to_string()));
    let blocks_text = blocks_visible_text(msg.get("blocks"));
    if !blocks_text.is_empty() && blocks_text != text {
        out.insert("blocks_text".into(), Value::String(blocks_text));
    }
    let att = attachment_visible_text(msg.get("attachments"), false);
    if !att.is_empty() {
        out.insert("attachments_text".into(), Value::String(att));
    }
    for key in ["subtype", "user", "bot_id"] {
        if let Some(val) = msg.get(key) {
            if !val.is_null() && val.as_str() != Some("") {
                out.insert(key.into(), val.clone());
            }
        }
    }
    let thread_ts = normalize_ts(msg.get("thread_ts"));
    let msg_ts = normalize_ts(msg.get("ts"));
    if !thread_ts.is_empty() && thread_ts != msg_ts {
        out.insert("thread_ts".into(), Value::String(thread_ts));
    }
    if let Some(edited) = edited_ts_only(msg) {
        out.insert("edited_ts".into(), Value::String(edited));
    }
    let files = file_ids(msg);
    if !files.is_empty() {
        let arr = files
            .into_iter()
            .map(|id| {
                let mut m = Map::new();
                m.insert("id".into(), Value::String(id));
                Value::Object(m)
            })
            .collect();
        out.insert("files".into(), Value::Array(arr));
    }
    Value::Object(out)
}

pub fn normalize_ts(value: Option<&Value>) -> String {
    let Some(value) = value else {
        return String::new();
    };
    if value.is_null() {
        return String::new();
    }
    if let Some(n) = value.as_f64() {
        return format!("{n:.6}");
    }
    if let Some(n) = value.as_i64() {
        return format!("{n}.000000");
    }
    let s = value.as_str().unwrap_or("");
    if s.is_empty() {
        return String::new();
    }
    if s.chars().all(|c| c.is_ascii_digit()) {
        return format!("{s}.000000");
    }
    if let Some((whole, frac)) = s.split_once('.') {
        if whole.chars().all(|c| c.is_ascii_digit()) && frac.chars().all(|c| c.is_ascii_digit()) {
            let frac: String = frac.chars().take(6).collect();
            return format!("{whole}.{frac:0<6}");
        }
    }
    s.to_string()
}

fn edited_ts_only(msg: &Value) -> Option<String> {
    let edited = msg.get("edited")?;
    if let Some(obj) = edited.as_object() {
        if obj.get("ts").is_some() {
            let ts = normalize_ts(obj.get("ts"));
            if !ts.is_empty() {
                return Some(ts);
            }
        }
    }
    if let Some(s) = edited.as_str() {
        if !s.is_empty() {
            let ts = normalize_ts(Some(&Value::String(s.to_string())));
            if !ts.is_empty() {
                return Some(ts);
            }
        }
    }
    None
}

fn file_ids(msg: &Value) -> Vec<String> {
    let mut ids = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut add = |fid: &str| {
        if !fid.is_empty() && seen.insert(fid.to_string()) {
            ids.push(fid.to_string());
        }
    };
    match msg.get("files") {
        Some(Value::Array(files)) => {
            for file in files {
                match file {
                    Value::Object(obj) => {
                        if let Some(id) = obj.get("id").and_then(Value::as_str) {
                            add(id);
                        }
                    }
                    Value::String(id) => add(id),
                    _ => {}
                }
            }
        }
        Some(Value::Object(files)) => {
            for (key, file) in files {
                if let Some(id) = file.get("id").and_then(Value::as_str) {
                    add(id);
                } else {
                    add(key);
                }
            }
        }
        _ => {}
    }
    if let Some(file) = msg.get("file") {
        match file {
            Value::Object(obj) => {
                if let Some(id) = obj.get("id").and_then(Value::as_str) {
                    add(id);
                }
            }
            Value::String(id) => add(id),
            _ => {}
        }
    }
    if let Some(id) = msg.get("file_id").and_then(Value::as_str) {
        add(id);
    }
    if let Some(Value::Array(raw)) = msg.get("file_ids") {
        for fid in raw {
            if let Some(id) = fid.as_str() {
                add(id);
            }
        }
    }
    ids.sort();
    ids
}

fn blocks_visible_text(blocks: Option<&Value>) -> String {
    let Some(Value::Array(blocks)) = blocks else {
        return String::new();
    };
    let mut parts = Vec::new();
    for block in blocks {
        walk_block(block, &mut parts);
    }
    parts.join("\n")
}

fn walk_block(node: &Value, parts: &mut Vec<String>) {
    match node {
        Value::Object(map) => {
            if let Some(Value::Object(text)) = map.get("text") {
                if let Some(body) = text.get("text").and_then(Value::as_str) {
                    if !body.is_empty() {
                        parts.push(body.to_string());
                        if let Some(url) = text.get("url").and_then(Value::as_str) {
                            if !url.is_empty() {
                                parts.push(url.to_string());
                            }
                        }
                        let mut keys: Vec<&String> = map.keys().collect();
                        keys.sort();
                        for key in keys {
                            if key == "text" {
                                continue;
                            }
                            walk_block(&map[key], parts);
                        }
                        return;
                    }
                }
            }
            if let Some(body) = map.get("text").and_then(Value::as_str) {
                if !body.is_empty() {
                    parts.push(body.to_string());
                }
            }
            if let Some(url) = map.get("url").and_then(Value::as_str) {
                if !url.is_empty() {
                    parts.push(url.to_string());
                }
            }
            if let Some(uid) = map.get("user_id").and_then(Value::as_str) {
                if !uid.is_empty() {
                    parts.push(format!("@{uid}"));
                }
            }
            if let Some(cid) = map.get("channel_id").and_then(Value::as_str) {
                if !cid.is_empty() {
                    parts.push(format!("#{cid}"));
                }
            }
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            for key in keys {
                walk_block(&map[key], parts);
            }
        }
        Value::Array(items) => {
            for item in items {
                walk_block(item, parts);
            }
        }
        _ => {}
    }
}

fn attachment_visible_text(attachments: Option<&Value>, include_fallback: bool) -> String {
    let Some(Value::Array(items)) = attachments else {
        return String::new();
    };
    let keys: &[&str] = if include_fallback {
        &["fallback", "text", "title", "pretext"]
    } else {
        &["text", "title", "pretext"]
    };
    let mut parts = Vec::new();
    for att in items {
        let Some(obj) = att.as_object() else {
            continue;
        };
        for key in keys {
            if let Some(text) = obj.get(*key).and_then(Value::as_str) {
                if !text.is_empty() {
                    parts.push(text.to_string());
                }
            }
        }
    }
    parts.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn matches_python_vectors() {
        let cases = [
            (
                json!({"text":"hello","user":"U1","ts":"1.000000"}),
                "01c1d9770435c915890504163918c6fa5ebd578841e471651fa9c59db8a54633",
            ),
            (
                json!({"text":"hello","user":"U1","ts":"1.000000","thread_ts":"1.000000"}),
                "01c1d9770435c915890504163918c6fa5ebd578841e471651fa9c59db8a54633",
            ),
            (
                json!({"text":"hello","user":"U1","ts":"2.000000","thread_ts":"1.000000","subtype":"thread_broadcast"}),
                "bd98711232c789ae88e6c35d8b7a7f9f849a982c88e1703461929e9afcea0fa6",
            ),
            (
                json!({"text":"café","user":"U1","ts":"3.000100"}),
                "cc2a7428e0d9f9d8cbe4bf047babecebe82df0601322f1c3351a932d46580703",
            ),
            (
                json!({"text":"hi","bot_id":"B1","subtype":"bot_message","ts":"4.000000"}),
                "5c45b55a1e706166e1798ad677e77e23e07bae50c49563ef344c8a18c0d939d4",
            ),
            (
                json!({"text":"","blocks":[{"type":"section","text":{"type":"mrkdwn","text":"block body"}}],"ts":"5.000000","user":"U2"}),
                "d6becb7b0abdb94ac236248c4e2f0dbe4cbabc6c79a44a77c744fac23544ce05",
            ),
        ];
        for (msg, expected) in cases {
            assert_eq!(content_sha256(&msg), expected, "{msg}");
        }
    }
}
