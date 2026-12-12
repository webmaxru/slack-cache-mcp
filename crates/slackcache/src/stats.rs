//! Period stats and anchor-interval-v1 bounds over the union catalog.

use std::collections::{BTreeMap, BTreeSet};

use crate::bounds::{thread_bounds, window_bounds};
use crate::catalog::Catalog;
use crate::model::Observation;
use crate::settle::is_countable;
use crate::settle::ReplyFact;

const SYSTEM: &[&str] = &[
    "bot_add",
    "bot_remove",
    "channel_archive",
    "channel_join",
    "channel_leave",
    "channel_name",
    "channel_purpose",
    "channel_topic",
    "channel_unarchive",
    "group_archive",
    "group_join",
    "group_leave",
    "group_name",
    "group_purpose",
    "group_topic",
    "group_unarchive",
];

#[derive(Debug, Clone, serde::Serialize)]
pub struct Stats {
    pub workspace: String,
    pub messages: i64,
    pub top_level: i64,
    pub replies: i64,
    pub excluded_edit_artifacts: i64,
    pub system_subtype_messages: i64,
    pub threads_started: BTreeMap<String, i64>,
    pub missing_min: i64,
    pub missing_max: i64,
    pub missing_bounds_method: &'static str,
    pub inconsistent_anchors: Vec<String>,
    pub threads: Vec<ThreadStat>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ThreadStat {
    pub channel_id: String,
    pub thread_ts: String,
    pub min: i64,
    pub max: i64,
    pub inconsistent: u64,
}

pub fn ts_num(ts: &str) -> f64 {
    ts.parse().unwrap_or(0.0)
}

pub fn stats(
    cat: &Catalog,
    workspace: &str,
    start: f64,
    until: f64,
    exclude_system: bool,
) -> Stats {
    let system: BTreeSet<&str> = SYSTEM.iter().copied().collect();
    let mut messages = 0i64;
    let mut top_level = 0i64;
    let mut replies = 0i64;
    let mut edits = 0i64;
    let mut system_n = 0i64;
    for msg in &cat.messages {
        if msg.workspace_key != workspace {
            continue;
        }
        let n = ts_num(&msg.ts);
        if n < start || n >= until {
            continue;
        }
        if msg.is_edit_artifact {
            edits += 1;
            continue;
        }
        let is_system = msg.subtype.as_deref().is_some_and(|s| system.contains(s));
        if is_system {
            system_n += 1;
        }
        if exclude_system && is_system {
            continue;
        }
        messages += 1;
        let top = msg.thread_ts.as_deref().is_none_or(|t| t == msg.ts);
        if top {
            top_level += 1;
        } else {
            replies += 1;
        }
    }

    let facts = reply_facts(cat);
    let mut started = BTreeMap::from([
        ("complete".into(), 0),
        ("partial".into(), 0),
        ("never_opened".into(), 0),
        ("no_replies".into(), 0),
        ("total".into(), 0),
    ]);
    let mut missing_min = 0i64;
    let mut missing_max = 0i64;
    let mut inconsistent = Vec::new();
    let mut threads = Vec::new();
    for thread in cat.threads.iter().filter(|t| t.workspace_key == workspace) {
        let root = ts_num(&thread.thread_ts);
        let started_here = root >= start && root < until;
        if started_here {
            if exclude_system {
                if let Some(root_msg) = cat.messages.iter().find(|m| {
                    m.channel_id == thread.channel_id
                        && m.ts == thread.thread_ts
                        && !m.is_edit_artifact
                }) {
                    if root_msg
                        .subtype
                        .as_deref()
                        .is_some_and(|s| system.contains(s))
                    {
                        continue;
                    }
                }
            }
            let state = if started.contains_key(&thread.coverage_state) {
                thread.coverage_state.clone()
            } else {
                "partial".into()
            };
            *started.get_mut(&state).unwrap() += 1;
            if state != "no_replies" {
                *started.get_mut("total").unwrap() += 1;
            }
        }
        let captured = captured_ts(&facts, &thread.channel_id, &thread.thread_ts);
        let anchors = anchors_for(&cat.observations, &thread.channel_id, &thread.thread_ts);
        if anchors.is_empty() && captured.is_empty() {
            continue;
        }
        let bounds = thread_bounds(root, &captured, &anchors);
        let (min_v, max_v) = window_bounds(&bounds, start, until);
        missing_min += min_v;
        missing_max += max_v;
        if bounds.inconsistent > 0 {
            inconsistent.push(format!(
                "{} {} inconsistent={}",
                thread.channel_id, thread.thread_ts, bounds.inconsistent
            ));
        }
        if min_v > 0 || max_v > 0 || bounds.inconsistent > 0 {
            threads.push(ThreadStat {
                channel_id: thread.channel_id.clone(),
                thread_ts: thread.thread_ts.clone(),
                min: min_v,
                max: max_v,
                inconsistent: bounds.inconsistent,
            });
        }
    }
    Stats {
        workspace: workspace.into(),
        messages,
        top_level,
        replies,
        excluded_edit_artifacts: edits,
        system_subtype_messages: system_n,
        threads_started: started,
        missing_min,
        missing_max,
        missing_bounds_method: "anchor-interval-v1",
        inconsistent_anchors: inconsistent,
        threads,
    }
}

pub fn reply_facts(cat: &Catalog) -> Vec<ReplyFact> {
    cat.messages
        .iter()
        .map(|m| ReplyFact {
            channel_id: m.channel_id.clone(),
            thread_ts: m.thread_ts.clone().unwrap_or_default(),
            ts: m.ts.clone(),
            ts_num: ts_num(&m.ts),
            is_reply: m.is_reply,
            is_edit_artifact: m.is_edit_artifact,
            deleted_state: m.deleted_state.clone(),
            subtype: m.subtype.clone(),
            bot_id: m.bot_id.clone(),
        })
        .collect()
}

fn captured_ts(facts: &[ReplyFact], channel: &str, thread: &str) -> Vec<f64> {
    facts
        .iter()
        .filter(|r| r.channel_id == channel && r.thread_ts == thread && is_countable(r))
        .map(|r| r.ts_num)
        .collect()
}

fn anchors_for(rows: &[Observation], channel: &str, thread: &str) -> Vec<(f64, i64)> {
    let mut best: BTreeMap<String, i64> = BTreeMap::new();
    for row in rows {
        if row.channel_id != channel || row.thread_ts != thread || !row.is_raw() {
            continue;
        }
        let Some(lr) = &row.latest_reply else {
            continue;
        };
        let rc = row.reply_count.unwrap_or(0);
        if rc <= 0 {
            continue;
        }
        best.entry(lr.clone())
            .and_modify(|v| *v = (*v).max(rc))
            .or_insert(rc);
    }
    let mut out: Vec<(f64, i64)> = best.into_iter().map(|(lr, rc)| (ts_num(&lr), rc)).collect();
    out.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
    out
}
