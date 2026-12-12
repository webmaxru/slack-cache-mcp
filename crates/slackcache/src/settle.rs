//! One countable-reply rule, then the observation filters from issue #32.
//!
//! Countable replies are `is_reply`, not an edit artifact, and not `deleted`.
//! `suspected` stays captured: the frozen Dec 1–4 bound for
//! `C09J9G50PSQ 1795866889.189929` is `[4, 4]` only when those three suspected
//! replies remain in the set. Excluding them yields `[4, 6]`.
//!
//! `thread_broadcast`, `bot_message`, and `bot_id` without a subtype stay in
//! the set. No subtype filter makes both F1 examples match Slack's reply_count
//! at once, so lag rows (including the Spotify tombstone's extra
//! `thread_broadcast`) are rejected instead of reclassified.

use crate::model::{canonical_users, Observation, Reject};

#[derive(Debug, Clone)]
pub struct ReplyFact {
    pub channel_id: String,
    pub thread_ts: String,
    pub ts: String,
    pub ts_num: f64,
    pub is_reply: bool,
    pub is_edit_artifact: bool,
    pub deleted_state: String,
    pub subtype: Option<String>,
    pub bot_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SettleCounts {
    pub seen: u64,
    pub kept: u64,
    pub merged_duplicates: u64,
    pub merged_null_rc: u64,
    pub moved_lag: u64,
    pub moved_stale: u64,
    pub moved_regression: u64,
    pub deleted_unmatched_idb: u64,
    pub threads_lost_raw: Vec<String>,
}

pub struct Settled {
    pub observations: Vec<Observation>,
    pub rejects: Vec<Reject>,
    pub counts: SettleCounts,
}

pub fn is_countable(reply: &ReplyFact) -> bool {
    reply.is_reply && !reply.is_edit_artifact && reply.deleted_state != "deleted"
}

pub fn captured_at(replies: &[ReplyFact], channel: &str, thread: &str, latest: f64) -> i64 {
    replies
        .iter()
        .filter(|reply| {
            reply.channel_id == channel
                && reply.thread_ts == thread
                && is_countable(reply)
                && reply.ts_num <= latest + 1e-6
        })
        .count() as i64
}

pub fn settle(rows: Vec<Observation>, replies: &[ReplyFact]) -> Settled {
    let seen = rows.len() as u64;
    let mut rows: Vec<Observation> = rows
        .into_iter()
        .map(|mut row| {
            row.reply_users = canonical_users(&row.reply_users);
            row
        })
        .collect();

    let mut merged_null_rc = 0u64;
    rows = drop_null_shadows(rows, &mut merged_null_rc);
    let mut merged_duplicates = 0u64;
    rows = merge_pairs(rows, &mut merged_duplicates);

    let mut rejects = Vec::new();
    let mut moved_lag = 0u64;
    rows = drop_lag(rows, replies, &mut rejects, &mut moved_lag);
    let mut moved_regression = 0u64;
    rows = drop_regressions(rows, &mut rejects, &mut moved_regression);
    let mut moved_stale = 0u64;
    rows = drop_stale(rows, &mut rejects, &mut moved_stale);
    let mut deleted_unmatched_idb = 0u64;
    let mut threads_lost_raw = Vec::new();
    rows = drop_unmatched_idb(
        rows,
        &mut rejects,
        &mut deleted_unmatched_idb,
        &mut threads_lost_raw,
    );
    rows = merge_generation(rows, &mut merged_duplicates);
    for row in &mut rows {
        if row.is_historical() || row.is_derived() {
            row.last_seen = row.first_seen.clone();
            row.sightings = 1;
        } else {
            row.sightings = 1;
        }
        if !row.is_idb() {
            row.generation_id = None;
        }
    }
    rows.sort_by(|a, b| {
        (&a.channel_id, &a.thread_ts, &a.source, &a.first_seen).cmp(&(
            &b.channel_id,
            &b.thread_ts,
            &b.source,
            &b.first_seen,
        ))
    });
    let kept = rows.len() as u64;
    Settled {
        observations: rows,
        rejects,
        counts: SettleCounts {
            seen,
            kept,
            merged_duplicates,
            merged_null_rc,
            moved_lag,
            moved_stale,
            moved_regression,
            deleted_unmatched_idb,
            threads_lost_raw,
        },
    }
}

fn drop_unmatched_idb(
    rows: Vec<Observation>,
    rejects: &mut Vec<Reject>,
    deleted: &mut u64,
    lost: &mut Vec<String>,
) -> Vec<Observation> {
    let before: std::collections::BTreeSet<(String, String)> = rows
        .iter()
        .filter(|row| row.is_raw())
        .map(|row| (row.channel_id.clone(), row.thread_ts.clone()))
        .collect();
    let mut kept = Vec::new();
    for row in rows {
        if row.is_idb() && !valid_generation(row.generation_id.as_deref()) {
            *deleted += 1;
            rejects.push(reject_of(&row, "unmatched_idb", None));
            continue;
        }
        kept.push(row);
    }
    let after: std::collections::BTreeSet<(String, String)> = kept
        .iter()
        .filter(|row| row.is_raw())
        .map(|row| (row.channel_id.clone(), row.thread_ts.clone()))
        .collect();
    for (channel, thread) in before.difference(&after) {
        lost.push(format!("{channel} {thread}"));
    }
    kept
}

pub fn valid_generation(value: Option<&str>) -> bool {
    let Some(value) = value else {
        return false;
    };
    value.len() == 32
        && value
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}

fn drop_null_shadows(rows: Vec<Observation>, removed: &mut u64) -> Vec<Observation> {
    use std::collections::BTreeSet;
    let mut concrete = BTreeSet::new();
    for row in &rows {
        if row.reply_count.is_some() {
            if let Some(lr) = &row.latest_reply {
                concrete.insert((
                    row.channel_id.clone(),
                    row.thread_ts.clone(),
                    row.source.clone(),
                    lr.clone(),
                ));
            }
        }
    }
    let mut out = Vec::new();
    for row in rows {
        let shadow = row.reply_count.is_none()
            && row.latest_reply.as_ref().is_some_and(|lr| {
                concrete.contains(&(
                    row.channel_id.clone(),
                    row.thread_ts.clone(),
                    row.source.clone(),
                    lr.clone(),
                ))
            });
        if shadow {
            *removed += 1;
        } else {
            out.push(row);
        }
    }
    out
}

fn merge_pairs(rows: Vec<Observation>, extras: &mut u64) -> Vec<Observation> {
    use std::collections::BTreeMap;
    let mut groups: BTreeMap<
        (String, String, String, Option<i64>, Option<String>),
        Vec<Observation>,
    > = BTreeMap::new();
    for row in rows {
        groups
            .entry((
                row.channel_id.clone(),
                row.thread_ts.clone(),
                row.source.clone(),
                row.reply_count,
                row.latest_reply.clone(),
            ))
            .or_default()
            .push(row);
    }
    let mut out = Vec::new();
    for mut group in groups.into_values() {
        group.sort_by(|a, b| a.first_seen.cmp(&b.first_seen));
        if group.len() > 1 {
            *extras += (group.len() - 1) as u64;
        }
        let mut keep = group[0].clone();
        if keep.is_historical() || keep.is_derived() {
            keep.last_seen = keep.first_seen.clone();
        }
        if keep.generation_id.is_none() {
            keep.generation_id = group.iter().find_map(|row| row.generation_id.clone());
        }
        out.push(keep);
    }
    out
}

fn drop_regressions(
    rows: Vec<Observation>,
    rejects: &mut Vec<Reject>,
    moved: &mut u64,
) -> Vec<Observation> {
    use std::collections::BTreeMap;
    let mut groups: BTreeMap<(String, String, String), Vec<Observation>> = BTreeMap::new();
    for row in rows {
        groups
            .entry((
                row.channel_id.clone(),
                row.thread_ts.clone(),
                row.source.clone(),
            ))
            .or_default()
            .push(row);
    }
    let mut out = Vec::new();
    for mut group in groups.into_values() {
        group.sort_by(|a, b| {
            a.first_seen
                .cmp(&b.first_seen)
                .then(a.observed_at.cmp(&b.observed_at))
        });
        let mut last_live: Option<Observation> = None;
        for row in group {
            if !row.is_live() {
                out.push(row);
                continue;
            }
            if let Some(prev) = &last_live {
                if regresses(prev, &row) {
                    *moved += 1;
                    rejects.push(reject_of(&row, "regression", None));
                    continue;
                }
            }
            last_live = Some(row.clone());
            out.push(row);
        }
    }
    out
}

fn regresses(prev: &Observation, row: &Observation) -> bool {
    let Some(lr) = row.latest_reply.as_deref() else {
        return false;
    };
    let Some(prev_lr) = prev.latest_reply.as_deref() else {
        return false;
    };
    let lr_n: f64 = lr.parse().unwrap_or(0.0);
    let prev_n: f64 = prev_lr.parse().unwrap_or(0.0);
    lr_n + 1e-9 < prev_n
        || ((lr_n - prev_n).abs() <= 1e-6
            && row.reply_count.unwrap_or(0) < prev.reply_count.unwrap_or(0))
}

fn drop_lag(
    rows: Vec<Observation>,
    replies: &[ReplyFact],
    rejects: &mut Vec<Reject>,
    moved: &mut u64,
) -> Vec<Observation> {
    let mut out = Vec::new();
    for row in rows {
        if !row.is_raw() {
            out.push(row);
            continue;
        }
        let lr: f64 = row
            .latest_reply
            .as_deref()
            .unwrap_or("0")
            .parse()
            .unwrap_or(0.0);
        let cap = captured_at(replies, &row.channel_id, &row.thread_ts, lr);
        if row.reply_count.unwrap_or(0) < cap {
            *moved += 1;
            rejects.push(reject_of(&row, "lag", Some(cap)));
            continue;
        }
        out.push(row);
    }
    out
}

fn drop_stale(
    rows: Vec<Observation>,
    rejects: &mut Vec<Reject>,
    moved: &mut u64,
) -> Vec<Observation> {
    let mut rows = rows;
    loop {
        let live: Vec<Observation> = rows.iter().filter(|row| row.is_live()).cloned().collect();
        let stale = rows.iter().position(|row| {
            if !row.is_live() {
                return false;
            }
            let lr: f64 = row
                .latest_reply
                .as_deref()
                .unwrap_or("0")
                .parse()
                .unwrap_or(0.0);
            live.iter().any(|other| {
                other.channel_id == row.channel_id
                    && other.thread_ts == row.thread_ts
                    && other.latest_reply != row.latest_reply
                    && other
                        .latest_reply
                        .as_deref()
                        .unwrap_or("0")
                        .parse::<f64>()
                        .unwrap_or(0.0)
                        > lr + 1e-9
                    && row.last_seen > other.first_seen
            })
        });
        let Some(idx) = stale else {
            break;
        };
        let row = rows.remove(idx);
        *moved += 1;
        rejects.push(reject_of(&row, "stale_read", None));
    }
    rows
}

fn merge_generation(rows: Vec<Observation>, extras: &mut u64) -> Vec<Observation> {
    use std::collections::BTreeMap;
    let mut plain = Vec::new();
    let mut groups: BTreeMap<(String, String, String, String), Vec<Observation>> = BTreeMap::new();
    for row in rows {
        if let Some(gen) = row.generation_id.clone() {
            groups
                .entry((
                    row.channel_id.clone(),
                    row.thread_ts.clone(),
                    row.source.clone(),
                    gen,
                ))
                .or_default()
                .push(row);
        } else {
            plain.push(row);
        }
    }
    for mut group in groups.into_values() {
        group.sort_by(|a, b| {
            let ar = a
                .latest_reply
                .as_deref()
                .unwrap_or("0")
                .parse::<f64>()
                .unwrap_or(0.0);
            let br = b
                .latest_reply
                .as_deref()
                .unwrap_or("0")
                .parse::<f64>()
                .unwrap_or(0.0);
            br.partial_cmp(&ar)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(b.reply_count.cmp(&a.reply_count))
        });
        if group.len() > 1 {
            *extras += (group.len() - 1) as u64;
        }
        plain.push(group[0].clone());
    }
    plain
}

fn reject_of(row: &Observation, reason: &str, cap: Option<i64>) -> Reject {
    Reject {
        channel_id: row.channel_id.clone(),
        thread_ts: row.thread_ts.clone(),
        source: row.source.clone(),
        reply_count: row.reply_count,
        latest_reply: row.latest_reply.clone(),
        reason: reason.into(),
        cap,
        first_seen: row.first_seen.clone(),
        last_seen: row.last_seen.clone(),
        n: 1,
        device_id: row.device_id.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obs(source: &str, rc: Option<i64>, lr: Option<&str>, seen: &str) -> Observation {
        Observation {
            channel_id: "CTEST".into(),
            thread_ts: "1.000000".into(),
            source: source.into(),
            reply_count: rc,
            latest_reply: lr.map(str::to_string),
            reply_users: vec!["U2".into(), "U1".into(), "U1".into()],
            observed_at: seen.into(),
            first_seen: seen.into(),
            last_seen: seen.into(),
            sightings: 9,
            generation_id: None,
            snapshot_id: None,
            device_id: String::new(),
        }
    }

    fn reply(ts: &str, subtype: Option<&str>, bot: bool, deleted: &str) -> ReplyFact {
        ReplyFact {
            channel_id: "CTEST".into(),
            thread_ts: "1.000000".into(),
            ts: ts.into(),
            ts_num: ts.parse().unwrap(),
            is_reply: true,
            is_edit_artifact: false,
            deleted_state: deleted.into(),
            subtype: subtype.map(str::to_string),
            bot_id: bot.then(|| "B1".into()),
        }
    }

    #[test]
    fn countable_includes_broadcast_bots_and_suspected() {
        let rows = [
            reply("2.000000", Some("thread_broadcast"), false, "none"),
            reply("3.000000", Some("bot_message"), true, "none"),
            reply("4.000000", None, true, "none"),
            reply("5.000000", None, false, "suspected"),
            reply("6.000000", None, false, "deleted"),
        ];
        assert_eq!(captured_at(&rows, "CTEST", "1.000000", 9.0), 4);
    }

    #[test]
    fn lag_duplicate_and_users() {
        let replies = [reply("2.000000", None, false, "none")];
        let rows = vec![
            obs(
                "redux.messages",
                Some(0),
                Some("2.000000"),
                "2026-12-02T00:00:00.000000Z",
            ),
            obs(
                "redux.messages",
                Some(1),
                Some("2.000000"),
                "2026-12-01T00:00:00.000000Z",
            ),
            obs(
                "redux.messages",
                Some(1),
                Some("2.000000"),
                "2026-12-01T00:00:00.000000Z",
            ),
            obs(
                "redux.messages",
                None,
                Some("2.000000"),
                "2026-12-01T00:00:00.000000Z",
            ),
        ];
        let settled = settle(rows, &replies);
        assert_eq!(settled.counts.moved_lag, 1);
        assert_eq!(settled.counts.merged_duplicates, 1);
        assert_eq!(settled.counts.merged_null_rc, 1);
        assert_eq!(settled.observations.len(), 1);
        assert_eq!(
            settled.observations[0].reply_users,
            vec!["U1".to_string(), "U2".to_string()]
        );
        assert!(
            settled.counts.seen - settled.counts.kept
                == settled.counts.merged_duplicates
                    + settled.counts.merged_null_rc
                    + settled.counts.moved_lag
                    + settled.counts.moved_stale
                    + settled.counts.moved_regression
                    + settled.counts.deleted_unmatched_idb
        );
    }
}
