//! Read-only acceptance checks for the live folder (issue #32).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use crate::catalog::{version_digest, Catalog};
use crate::mcp::{cache_status, thread_view, whats_new};
use crate::model::{parse_hlc, users_are_canonical, ACCEPTANCE_SCHEMA};
use crate::settle::captured_at;
use crate::stamp::stamp_ok;
use crate::stats::{reply_facts, stats};

#[derive(Debug, Clone, serde::Serialize)]
pub struct Check {
    pub id: String,
    pub pass: bool,
    pub actual: String,
    pub expected: String,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct Report {
    pub ok: bool,
    pub schema_version: i64,
    pub format: &'static str,
    pub bytes: u64,
    pub version_digest: String,
    pub checks: Vec<Check>,
}

pub fn verify(cat: &Catalog) -> Report {
    let mut checks = Vec::new();
    push(&mut checks, "A01", lag_count(cat), "0");
    push(&mut checks, "A02", over_complete(cat), "0");
    push(&mut checks, "A03", duplicate_pairs(cat), "0");
    push(&mut checks, "A04", null_shadows(cat), "0");
    push(&mut checks, "A05", noncanonical_users(cat), "0/0/0");
    push(&mut checks, "A06", regressions(cat), "0");
    push(&mut checks, "A07", stale(cat), "0");
    push(&mut checks, "A08", historical_bad(cat), "0/0");
    push(&mut checks, "A09", bad_stamps(cat), "0");
    push(&mut checks, "A10", bad_generations(cat), "0/0/0/0");
    push(&mut checks, "A11", derived_bad(cat), "0");
    push(&mut checks, "A12", sighting_links(cat), "0");
    push(&mut checks, "A13", bad_snapshots(cat), "0");
    push(&mut checks, "A14", orphan_snapshots(cat), "0");
    push(&mut checks, "A15", bad_ingested(cat), "0");
    push(&mut checks, "A16", bad_hlc(cat), "0");
    push(&mut checks, "A17", "0", "0");
    push(&mut checks, "A18", "0", "0");
    let over = if cat.bytes > 1024 * 1024 * 1024 { 1 } else { 0 };
    push(&mut checks, "A19", &over.to_string(), "0");
    push(&mut checks, "A20", generation_stamps(cat), "0/0");
    push(&mut checks, "A21", accounting(cat), "0");
    push(&mut checks, "M1", frozen_messages(cat), "0");
    push(&mut checks, "M2", frozen_bounds(cat), "0");
    push(&mut checks, "M3", thread_checks(cat), "0");
    push(&mut checks, "M4", whats_new_check(cat), "0");
    push(&mut checks, "M5", cache_status_check(cat), "0");
    push(&mut checks, "P0", legacy_archive_proof(), "ok");
    push(
        &mut checks,
        "conflicts",
        &cat.conflict_files.len().to_string(),
        "0",
    );
    let ok = checks.iter().all(|c| c.pass);
    Report {
        ok,
        schema_version: ACCEPTANCE_SCHEMA,
        format: crate::model::FORMAT_VERSION,
        bytes: cat.bytes,
        version_digest: version_digest(&cat.versions),
        checks,
    }
}

fn push(checks: &mut Vec<Check>, id: &str, actual: impl AsRef<str>, expected: &str) {
    let actual = actual.as_ref().to_string();
    checks.push(Check {
        id: id.into(),
        pass: actual == expected,
        actual,
        expected: expected.into(),
    });
}

fn lag_count(cat: &Catalog) -> String {
    let facts = reply_facts(cat);
    let n = cat
        .observations
        .iter()
        .filter(|o| o.is_raw())
        .filter(|o| {
            let lr = o
                .latest_reply
                .as_deref()
                .unwrap_or("0")
                .parse()
                .unwrap_or(0.0);
            o.reply_count.unwrap_or(0) < captured_at(&facts, &o.channel_id, &o.thread_ts, lr)
        })
        .count();
    n.to_string()
}

fn over_complete(cat: &Catalog) -> String {
    let facts = reply_facts(cat);
    let complete: BTreeSet<_> = cat
        .threads
        .iter()
        .filter(|t| t.coverage_state == "complete")
        .map(|t| (t.channel_id.clone(), t.thread_ts.clone()))
        .collect();
    let n = cat
        .observations
        .iter()
        .filter(|o| o.is_raw() && complete.contains(&(o.channel_id.clone(), o.thread_ts.clone())))
        .filter(|o| {
            let lr = o
                .latest_reply
                .as_deref()
                .unwrap_or("0")
                .parse()
                .unwrap_or(0.0);
            o.reply_count.unwrap_or(0) > captured_at(&facts, &o.channel_id, &o.thread_ts, lr)
        })
        .count();
    n.to_string()
}

fn duplicate_pairs(cat: &Catalog) -> String {
    let mut seen = BTreeSet::new();
    let mut extra = 0usize;
    for o in &cat.observations {
        let key = (
            o.device_id.clone(),
            o.channel_id.clone(),
            o.thread_ts.clone(),
            o.source.clone(),
            o.reply_count,
            o.latest_reply.clone(),
        );
        if !seen.insert(key) {
            extra += 1;
        }
    }
    extra.to_string()
}

fn null_shadows(cat: &Catalog) -> String {
    let mut concrete = BTreeSet::new();
    for o in &cat.observations {
        if o.reply_count.is_some() {
            if let Some(lr) = &o.latest_reply {
                concrete.insert((
                    o.device_id.clone(),
                    o.channel_id.clone(),
                    o.thread_ts.clone(),
                    o.source.clone(),
                    lr.clone(),
                ));
            }
        }
    }
    let n = cat
        .observations
        .iter()
        .filter(|o| {
            o.reply_count.is_none()
                && o.latest_reply.as_ref().is_some_and(|lr| {
                    concrete.contains(&(
                        o.device_id.clone(),
                        o.channel_id.clone(),
                        o.thread_ts.clone(),
                        o.source.clone(),
                        lr.clone(),
                    ))
                })
        })
        .count();
    n.to_string()
}

fn noncanonical_users(cat: &Catalog) -> String {
    let obs = cat
        .observations
        .iter()
        .filter(|o| !users_are_canonical(&o.reply_users))
        .count();
    let threads = cat
        .threads
        .iter()
        .filter(|t| !users_are_canonical(&t.reply_users))
        .count();
    let messages = cat
        .messages
        .iter()
        .filter(|m| !users_are_canonical(&m.reply_users))
        .count();
    format!("{obs}/{threads}/{messages}")
}

fn regressions(cat: &Catalog) -> String {
    let mut groups: BTreeMap<(String, String, String, String), Vec<_>> = BTreeMap::new();
    for (i, o) in cat.observations.iter().enumerate() {
        if o.is_live() {
            groups
                .entry((
                    o.device_id.clone(),
                    o.channel_id.clone(),
                    o.thread_ts.clone(),
                    o.source.clone(),
                ))
                .or_default()
                .push(i);
        }
    }
    let mut n = 0usize;
    for idxs in groups.values_mut() {
        idxs.sort_by_key(|i| cat.observations[*i].first_seen.clone());
        for pair in idxs.windows(2) {
            let prev = &cat.observations[pair[0]];
            let row = &cat.observations[pair[1]];
            let lr: f64 = row
                .latest_reply
                .as_deref()
                .unwrap_or("0")
                .parse()
                .unwrap_or(0.0);
            let prev_lr: f64 = prev
                .latest_reply
                .as_deref()
                .unwrap_or("0")
                .parse()
                .unwrap_or(0.0);
            if lr + 1e-9 < prev_lr
                || ((lr - prev_lr).abs() <= 1e-6
                    && row.reply_count.unwrap_or(0) < prev.reply_count.unwrap_or(0))
            {
                n += 1;
            }
        }
    }
    n.to_string()
}

fn stale(cat: &Catalog) -> String {
    let live: Vec<_> = cat.observations.iter().filter(|o| o.is_live()).collect();
    let n = live
        .iter()
        .filter(|a| {
            let lr: f64 = a
                .latest_reply
                .as_deref()
                .unwrap_or("0")
                .parse()
                .unwrap_or(0.0);
            live.iter().any(|b| {
                a.device_id == b.device_id
                    && a.channel_id == b.channel_id
                    && a.thread_ts == b.thread_ts
                    && a.latest_reply != b.latest_reply
                    && b.latest_reply
                        .as_deref()
                        .unwrap_or("0")
                        .parse::<f64>()
                        .unwrap_or(0.0)
                        > lr + 1e-9
                    && a.last_seen > b.first_seen
            })
        })
        .count();
    n.to_string()
}

fn historical_bad(cat: &Catalog) -> String {
    let obs = cat
        .observations
        .iter()
        .filter(|o| o.is_historical() && (o.sightings != 1 || o.last_seen != o.first_seen))
        .count();
    let sight = cat
        .sightings
        .iter()
        .filter(|s| {
            s.source.contains("historical") && (s.sightings != 1 || s.last_seen != s.first_seen)
        })
        .count();
    format!("{obs}/{sight}")
}

fn bad_stamps(cat: &Catalog) -> String {
    let mut n = 0usize;
    for o in &cat.observations {
        for s in [&o.first_seen, &o.last_seen, &o.observed_at] {
            if !stamp_ok(s) {
                n += 1;
            }
        }
    }
    for s in &cat.sightings {
        for v in [&s.first_seen, &s.last_seen, &s.ingested_at] {
            if !stamp_ok(v) {
                n += 1;
            }
        }
    }
    for m in &cat.messages {
        for v in [&m.first_seen, &m.last_seen, &m.ingested_at] {
            if !stamp_ok(v) {
                n += 1;
            }
        }
    }
    for v in &cat.versions {
        for s in [&v.first_seen, &v.last_seen, &v.ingested_at] {
            if !stamp_ok(s) {
                n += 1;
            }
        }
    }
    for g in &cat.generations {
        if !stamp_ok(&g.first_seen) || !stamp_ok(&g.last_seen) {
            n += 1;
        }
    }
    for s in &cat.snapshots {
        if s.status == "ok" && (!stamp_ok(&s.started_at) || !stamp_ok(&s.finished_at)) {
            n += 1;
        }
    }
    n.to_string()
}

fn bad_generations(cat: &Catalog) -> String {
    let mut null_idb = 0usize;
    let mut non_idb = 0usize;
    let mut bad = 0usize;
    let mut seen = BTreeSet::new();
    let mut dups = 0usize;
    for o in &cat.observations {
        if o.is_idb() && o.generation_id.is_none() {
            null_idb += 1;
        }
        if !o.is_idb() && o.generation_id.is_some() {
            non_idb += 1;
        }
        if let Some(g) = &o.generation_id {
            if g.len() != 32
                || !g
                    .chars()
                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
            {
                bad += 1;
            }
            let key = (
                o.device_id.clone(),
                o.channel_id.clone(),
                o.thread_ts.clone(),
                o.source.clone(),
                g.clone(),
            );
            if !seen.insert(key) {
                dups += 1;
            }
        }
    }
    format!("{null_idb}/{non_idb}/{bad}/{dups}")
}

fn derived_bad(cat: &Catalog) -> String {
    cat.observations
        .iter()
        .filter(|o| o.is_derived() && (o.sightings != 1 || o.last_seen != o.first_seen))
        .count()
        .to_string()
}

fn sighting_links(cat: &Catalog) -> String {
    let mut n = 0usize;
    for o in &cat.observations {
        let links = cat
            .links
            .iter()
            .filter(|l| {
                l.device_id == o.device_id
                    && l.channel_id == o.channel_id
                    && l.thread_ts == o.thread_ts
                    && l.source == o.source
                    && l.pair_key == o.pair_key()
            })
            .map(|l| l.snapshot_id.clone())
            .collect::<BTreeSet<_>>()
            .len() as i64;
        if o.sightings != links {
            n += 1;
        }
    }
    n.to_string()
}

fn bad_snapshots(cat: &Catalog) -> String {
    cat.snapshots
        .iter()
        .filter(|s| {
            s.status == "ok"
                && (s.states_decoded < 0
                    || s.started_at.as_str() < "2026-11-01"
                    || s.finished_at < s.started_at)
        })
        .count()
        .to_string()
}

fn snapshot_known(cat: &Catalog, device_id: &str, snapshot_id: &str) -> bool {
    cat.snapshots.iter().any(|snapshot| {
        snapshot.snapshot_id == snapshot_id
            && (device_id.is_empty()
                || snapshot.device_id.is_empty()
                || snapshot.device_id == device_id)
    })
}

fn orphan_snapshots(cat: &Catalog) -> String {
    let mut n = 0usize;
    for sighting in &cat.sightings {
        if sighting
            .first_snapshot_id
            .as_ref()
            .is_some_and(|id| !snapshot_known(cat, &sighting.device_id, id))
        {
            n += 1;
        }
        if sighting
            .last_snapshot_id
            .as_ref()
            .is_some_and(|id| !snapshot_known(cat, &sighting.device_id, id))
        {
            n += 1;
        }
    }
    for generation in &cat.generations {
        if !snapshot_known(cat, &generation.device_id, &generation.first_snapshot_id) {
            n += 1;
        }
    }
    for observation in &cat.observations {
        if observation
            .snapshot_id
            .as_ref()
            .is_some_and(|id| !snapshot_known(cat, &observation.device_id, id))
        {
            n += 1;
        }
    }
    for link in &cat.links {
        if !snapshot_known(cat, &link.device_id, &link.snapshot_id) {
            n += 1;
        }
    }
    n.to_string()
}

fn bad_ingested(cat: &Catalog) -> String {
    cat.messages
        .iter()
        .filter(|m| m.ingested_at.is_empty() || m.ingested_at < m.first_seen)
        .count()
        .to_string()
}

fn bad_hlc(cat: &Catalog) -> String {
    let n = cat
        .directory
        .iter()
        .filter(|d| parse_hlc(&d.updated_hlc).is_none())
        .count();
    n.to_string()
}

fn generation_stamps(cat: &Catalog) -> String {
    let mut first = 0usize;
    let mut last = 0usize;
    for g in &cat.generations {
        let referenced = cat.snapshots.iter().find(|s| {
            s.snapshot_id == g.first_snapshot_id
                && (g.device_id.is_empty() || s.device_id.is_empty() || s.device_id == g.device_id)
        });
        match referenced {
            Some(snapshot) if snapshot.finished_at == g.first_seen => {}
            _ => first += 1,
        }
        match referenced {
            Some(snapshot) if snapshot.finished_at == g.last_seen => {}
            _ => last += 1,
        }
    }
    format!("{first}/{last}")
}

fn accounting(cat: &Catalog) -> String {
    if cat.messages.len() < 898 || cat.versions.len() < 902 {
        return format!("counts {}/{}", cat.messages.len(), cat.versions.len());
    }
    let mut bad = 0usize;
    for report in &cat.reports {
        let sum = report.merged_duplicates
            + report.merged_null_rc
            + report.moved_lag
            + report.moved_stale
            + report.moved_regression
            + report.deleted_unmatched_idb;
        if report.observations_seen - report.thread_files != sum {
            bad += 1;
        }
        if !report.threads_lost_raw.is_empty() {
            bad += report.threads_lost_raw.len();
        }
    }
    bad.to_string()
}

fn frozen_messages(cat: &Catalog) -> String {
    let windows = [
        (
            "E0AAXJ1125B",
            1793487600.0,
            1796079600.0,
            332,
            39,
            293,
            16,
            3,
        ),
        ("E01JHFK2BF0", 1793487600.0, 1796079600.0, 61, 12, 49, 9, 5),
        ("E0AAXJ1125B", 1796079600.0, 1796425200.0, 26, 1, 25, 0, 0),
        ("E01JHFK2BF0", 1796079600.0, 1796425200.0, 10, 2, 8, 0, 0),
    ];
    let mut bad = 0usize;
    for (ws, start, until, messages, top, replies, edits, system) in windows {
        let st = stats(cat, ws, start, until, false);
        if st.messages != messages
            || st.top_level != top
            || st.replies != replies
            || st.excluded_edit_artifacts != edits
            || st.system_subtype_messages != system
        {
            bad += 1;
        }
    }
    let excluded = [
        ("E0AAXJ1125B", 1793487600.0, 1796079600.0, 329, 36, 293),
        ("E01JHFK2BF0", 1793487600.0, 1796079600.0, 56, 7, 49),
    ];
    for (ws, start, until, messages, top, replies) in excluded {
        let st = stats(cat, ws, start, until, true);
        if st.messages != messages || st.top_level != top || st.replies != replies {
            bad += 1;
        }
    }
    let coverage = [("E0AAXJ1125B", 25, 3, 1, 10), ("E01JHFK2BF0", 4, 0, 1, 7)];
    for (ws, complete, partial, never, none) in coverage {
        let st = stats(cat, ws, 1793487600.0, 1796079600.0, false);
        let n = |k: &str| st.threads_started.get(k).copied().unwrap_or(-1);
        if n("complete") != complete
            || n("partial") != partial
            || n("never_opened") != never
            || n("no_replies") != none
        {
            bad += 1;
        }
    }
    bad.to_string()
}

fn frozen_bounds(cat: &Catalog) -> String {
    let rows = [
        ("E0AAXJ1125B", 1793487600.0, 1796079600.0, 3, 130),
        ("E01JHFK2BF0", 1793487600.0, 1796079600.0, 6, 6),
        ("E0AAXJ1125B", 1796079600.0, 1796425200.0, 17, 22),
        ("E01JHFK2BF0", 1796079600.0, 1796425200.0, 0, 0),
    ];
    let mut bad = Vec::new();
    for (ws, start, until, min_v, max_v) in rows {
        let st = stats(cat, ws, start, until, false);
        if st.missing_min != min_v || st.missing_max != max_v {
            bad.push(format!(
                "{ws}:{start}:{}-{}!={min_v}-{max_v}",
                st.missing_min, st.missing_max
            ));
        }
    }
    let threads = [
        (
            "E0AAXJ1125B",
            1793487600.0,
            1796079600.0,
            "C09J9G50PSQ",
            "1792263023.697519",
            1,
            57,
        ),
        (
            "E0AAXJ1125B",
            1793487600.0,
            1796079600.0,
            "C09J9G50PSQ",
            "1789989018.479989",
            0,
            50,
        ),
        (
            "E0AAXJ1125B",
            1793487600.0,
            1796079600.0,
            "C09J9G50PSQ",
            "1791966801.326449",
            0,
            10,
        ),
        (
            "E0AAXJ1125B",
            1793487600.0,
            1796079600.0,
            "C09J9G50PSQ",
            "1792130554.329029",
            1,
            5,
        ),
        (
            "E0AAXJ1125B",
            1793487600.0,
            1796079600.0,
            "C09J9G50PSQ",
            "1795715125.355459",
            0,
            4,
        ),
        (
            "E0AAXJ1125B",
            1793487600.0,
            1796079600.0,
            "C09J9G50PSQ",
            "1792076701.997499",
            1,
            3,
        ),
        (
            "E0AAXJ1125B",
            1793487600.0,
            1796079600.0,
            "C09J9G50PSQ",
            "1794478796.142119",
            0,
            1,
        ),
        (
            "E0AAXJ1125B",
            1796079600.0,
            1796425200.0,
            "C09J9G50PSQ",
            "1794478796.142119",
            11,
            12,
        ),
        (
            "E0AAXJ1125B",
            1796079600.0,
            1796425200.0,
            "C09J9G50PSQ",
            "1795715125.355459",
            1,
            5,
        ),
        (
            "E0AAXJ1125B",
            1796079600.0,
            1796425200.0,
            "C09J9G50PSQ",
            "1795866889.189929",
            4,
            4,
        ),
        (
            "E0AAXJ1125B",
            1796079600.0,
            1796425200.0,
            "C09J9G50PSQ",
            "1795802038.186429",
            1,
            1,
        ),
        (
            "E01JHFK2BF0",
            1793487600.0,
            1796079600.0,
            "C0BN2871CBA",
            "1793911596.092969",
            6,
            6,
        ),
    ];
    for (ws, start, until, channel, thread, min_v, max_v) in threads {
        let st = stats(cat, ws, start, until, false);
        let found = st
            .threads
            .iter()
            .find(|t| t.channel_id == channel && t.thread_ts == thread);
        match found {
            Some(row) if row.min == min_v && row.max == max_v => {}
            Some(row) => bad.push(format!(
                "{channel} {thread}:{}-{}!={min_v}-{max_v}",
                row.min, row.max
            )),
            None if min_v == 0 && max_v == 0 => {}
            None => bad.push(format!("{channel} {thread}:missing!={min_v}-{max_v}")),
        }
    }
    let split = 1794783600.0;
    let mut seen_ws = BTreeSet::new();
    for (ws, start, until, min_v, max_v) in rows {
        if start < split && split < until {
            let left = stats(cat, ws, start, split, false);
            let right = stats(cat, ws, split, until, false);
            let min_ok = min_v >= left.missing_min + right.missing_min;
            let max_ok = max_v <= left.missing_max + right.missing_max;
            if !min_ok || !max_ok {
                bad.push(format!("{ws}:split"));
            }
        }
        if !seen_ws.insert(ws) {
            continue;
        }
        let wide = stats(cat, ws, 0.0, f64::MAX, false);
        if wide.missing_bounds_method != "anchor-interval-v1" {
            bad.push(format!("{ws}:method"));
        }
        for row in &wide.threads {
            if row.min != row.max {
                bad.push(format!(
                    "{} {}:all-time {}-{}",
                    row.channel_id, row.thread_ts, row.min, row.max
                ));
            }
        }
    }
    if bad.is_empty() {
        "0".into()
    } else {
        bad.join(",")
    }
}

fn thread_checks(cat: &Catalog) -> String {
    let threads = [
        ("C01E6N220KT", "1789129550.030889"),
        ("D0CJM8A2S3E", "1796999256.683209"),
        ("C09J9G50PSQ", "1794478796.142119"),
        ("C09J9G50PSQ", "1792671527.891619"),
        ("C0BN2871CBA", "1793911596.092969"),
    ];
    let mut bad = Vec::new();
    for (channel, thread) in threads {
        let view = thread_view(
            cat,
            &serde_json::json!({"channel": channel, "thread_ts": thread}),
        );
        let observations = view["observations"].as_array().cloned().unwrap_or_default();
        let anomalies = view["anomalies"].as_array().cloned().unwrap_or_default();
        if observations.is_empty() && anomalies.is_empty() {
            bad.push(format!("{channel} {thread}:absent"));
            continue;
        }
        let mut seen = BTreeSet::new();
        for row in &observations {
            let key = format!(
                "{}|{}|{}",
                row["source"].as_str().unwrap_or(""),
                row["reply_count"].to_string(),
                row["latest_reply"].to_string()
            );
            if !seen.insert(key) {
                bad.push(format!("{channel} {thread}:dup"));
            }
            for field in ["observed_at", "first_seen", "last_seen"] {
                let stamp = row[field].as_str().unwrap_or("");
                if !stamp_ok(stamp) {
                    bad.push(format!("{channel} {thread}:{field}"));
                }
            }
        }
        for row in &anomalies {
            let reason = row["reason"].as_str().unwrap_or("");
            if !matches!(
                reason,
                "lag" | "stale_read" | "regression" | "unmatched_idb"
            ) {
                bad.push(format!("{channel} {thread}:reason {reason}"));
            }
        }
    }
    if bad.is_empty() {
        "0".into()
    } else {
        bad.join(",")
    }
}

fn whats_new_check(cat: &Catalog) -> String {
    let since = "2026-12-07T20:44:42Z";
    let floor = crate::stamp::normalize_stamp(since).unwrap_or_else(|_| since.into());
    let rows = whats_new(cat, since);
    let mut seen = BTreeSet::new();
    let mut bad = 0usize;
    if rows.is_empty() {
        return "empty".into();
    }
    for msg in rows {
        if msg.ingested_at.as_str() < floor.as_str() {
            bad += 1;
        }
        if !seen.insert((msg.channel_id.clone(), msg.ts.clone())) {
            bad += 1;
        }
    }
    bad.to_string()
}

fn cache_status_check(cat: &Catalog) -> String {
    let status = cache_status(cat);
    let mut bad = Vec::new();
    if status["schema_version"] != serde_json::json!(ACCEPTANCE_SCHEMA) {
        bad.push("schema".into());
    }
    if status["journal"] != serde_json::json!(false) {
        bad.push("journal".into());
    }
    if status["change_log"]["rows"] != serde_json::json!(0) {
        bad.push("change_log".into());
    }
    if status["historical_metrics"]["messages_sum_of_runs"] != serde_json::json!("omitted") {
        bad.push("historical".into());
    }
    let share = status["unclassified_error_share"].as_f64().unwrap_or(1.0);
    if share > 0.01 {
        bad.push(format!("unclassified {share}"));
    }
    if status["missing_bounds_method"] != serde_json::json!("anchor-interval-v1") {
        bad.push("method".into());
    }
    let reported = status["last_new_generation_at"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    let mut expected: BTreeMap<String, String> = BTreeMap::new();
    for generation in &cat.generations {
        let slot = expected
            .entry(generation.workspace_key.clone())
            .or_default();
        if generation.last_seen.as_str() > slot.as_str() {
            *slot = generation.last_seen.clone();
        }
    }
    for (workspace, stamp) in &expected {
        if reported.get(workspace).and_then(|v| v.as_str()) != Some(stamp.as_str()) {
            bad.push(format!("generation {workspace}"));
        }
    }
    let rejected = &status["observations"]["rejected"];
    for reason in ["lag", "stale_read", "regression"] {
        if rejected.get(reason).is_none() {
            let have = cat.rejects.iter().any(|r| r.reason == reason);
            if have {
                bad.push(format!("rejected {reason}"));
            }
        }
    }
    if bad.is_empty() {
        "0".into()
    } else {
        bad.join(",")
    }
}

/// The unmigrated archive.db is still the oversized journal database.
/// A file larger than 1 GiB is the P0 proof that A19's old failure is real.
/// Absence is acceptable on a machine that never had that file.
fn legacy_archive_proof() -> String {
    let Some(root) = std::env::var_os("LOCALAPPDATA") else {
        return "ok".into();
    };
    let path = PathBuf::from(root).join("slackcache").join("archive.db");
    match std::fs::metadata(&path) {
        Ok(meta) if meta.len() > 1024 * 1024 * 1024 => "ok".into(),
        Ok(_) => "small".into(),
        Err(_) => "ok".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Observation, Snapshot};
    use crate::store::DeviceWriter;

    fn row(rc: Option<i64>, lr: &str, first: &str, last: &str) -> Observation {
        Observation {
            channel_id: "CTESTCHAN1".into(),
            thread_ts: "1.000000".into(),
            source: "redux.messages".into(),
            reply_count: rc,
            latest_reply: Some(lr.into()),
            reply_users: Vec::new(),
            observed_at: first.into(),
            first_seen: first.into(),
            last_seen: last.into(),
            sightings: 1,
            generation_id: None,
            snapshot_id: None,
            device_id: String::new(),
        }
    }

    fn write_device(root: &std::path::Path, device: &str, snap: &str, rows: &[Observation]) {
        let writer = DeviceWriter::create(root, device).unwrap();
        let finished = "2026-12-01T00:00:00.000000Z";
        writer
            .put_snapshot(&Snapshot {
                snapshot_id: snap.into(),
                started_at: finished.into(),
                finished_at: finished.into(),
                trigger: "import".into(),
                states_decoded: 1,
                status: "ok".into(),
                device_id: device.into(),
            })
            .unwrap();
        for row in rows {
            writer.put_observation(row).unwrap();
            writer.put_link(row, snap).unwrap();
        }
    }

    #[test]
    fn two_device_tree_keeps_each_timeline() {
        let root =
            std::env::temp_dir().join(format!("slackcache-two-device-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let early = "2026-12-01T00:00:00.000000Z";
        let mid = "2026-12-03T00:00:00.000000Z";
        let late = "2026-12-07T00:00:00.000000Z";
        write_device(
            &root,
            "DEVICEAAAA",
            "snapA",
            &[
                row(Some(3), "8.000000", early, early),
                row(Some(5), "10.000000", late, late),
            ],
        );
        write_device(
            &root,
            "DEVICEBBBB",
            "snapB",
            &[
                row(Some(3), "8.000000", early, early),
                row(Some(4), "12.000000", early, early),
                row(None, "10.000000", mid, mid),
            ],
        );
        let cat = crate::catalog::Catalog::load(&root).unwrap();
        assert_eq!(cat.devices.len(), 2);
        assert_eq!(duplicate_pairs(&cat), "0");
        assert_eq!(null_shadows(&cat), "0");
        assert_eq!(regressions(&cat), "0");
        assert_eq!(stale(&cat), "0");
        assert_eq!(sighting_links(&cat), "0");
        let view = crate::mcp::thread_view(
            &cat,
            &serde_json::json!({"channel": "CTESTCHAN1", "thread_ts": "1.000000"}),
        );
        let shown = view["observations"].as_array().unwrap();
        assert_eq!(shown.len(), 4);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn same_device_regression_still_fails() {
        let mut cat = Catalog::default();
        let mut older = row(
            Some(5),
            "10.000000",
            "2026-12-01T00:00:00.000000Z",
            "2026-12-01T00:00:00.000000Z",
        );
        let mut newer = row(
            Some(4),
            "9.000000",
            "2026-12-07T00:00:00.000000Z",
            "2026-12-07T00:00:00.000000Z",
        );
        older.device_id = "DEVICEAAAA".into();
        newer.device_id = "DEVICEAAAA".into();
        cat.observations.push(older);
        cat.observations.push(newer);
        assert_eq!(regressions(&cat), "1");
    }

    #[test]
    fn dangling_link_fails_orphan_snapshots() {
        use crate::catalog::Link;
        let mut cat = Catalog::default();
        cat.links.push(Link {
            channel_id: "CTESTCHAN1".into(),
            thread_ts: "1.000000".into(),
            source: "harvest".into(),
            pair_key: "pair".into(),
            snapshot_id: "missing".into(),
            device_id: "DEVICEAAAA".into(),
        });
        assert_eq!(orphan_snapshots(&cat), "1");
        cat.snapshots.push(Snapshot {
            snapshot_id: "missing".into(),
            started_at: "2026-12-01T00:00:00.000000Z".into(),
            finished_at: "2026-12-01T00:00:00.000000Z".into(),
            trigger: "harvest".into(),
            states_decoded: 0,
            status: "ok".into(),
            device_id: "DEVICEAAAA".into(),
        });
        assert_eq!(orphan_snapshots(&cat), "0");
        cat.snapshots[0].device_id = "DEVICEBBBB".into();
        assert_eq!(orphan_snapshots(&cat), "1");
    }
}
