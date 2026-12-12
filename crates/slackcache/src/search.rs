use crate::catalog::Catalog;
use crate::model::Message;

#[derive(Debug, serde::Serialize)]
pub struct Hit {
    pub channel_id: String,
    pub ts: String,
    pub text: String,
    pub score: i64,
}

pub fn search(cat: &Catalog, query: &str, limit: usize) -> Vec<Hit> {
    let terms: Vec<String> = query
        .split_whitespace()
        .map(|t| t.to_lowercase())
        .filter(|t| !t.is_empty())
        .collect();
    if terms.is_empty() {
        return Vec::new();
    }
    let mut hits = Vec::new();
    for msg in messages_current(cat) {
        let hay = msg.search_text.to_lowercase();
        let score = terms.iter().filter(|t| hay.contains(t.as_str())).count() as i64;
        if score == 0 {
            continue;
        }
        hits.push(Hit {
            channel_id: msg.channel_id.clone(),
            ts: msg.ts.clone(),
            text: msg.text.clone(),
            score,
        });
    }
    hits.sort_by(|a, b| b.score.cmp(&a.score).then(a.ts.cmp(&b.ts)));
    hits.truncate(limit);
    hits
}

fn messages_current(cat: &Catalog) -> impl Iterator<Item = &Message> {
    cat.messages.iter().filter(|m| !m.is_edit_artifact)
}

pub fn read_channel<'a>(cat: &'a Catalog, channel: &str, limit: usize) -> Vec<&'a Message> {
    let mut rows: Vec<&Message> = cat
        .messages
        .iter()
        .filter(|m| m.channel_id == channel && !m.is_edit_artifact)
        .collect();
    rows.sort_by(|a, b| a.ts.cmp(&b.ts));
    if rows.len() > limit {
        return rows.split_off(rows.len() - limit);
    }
    rows
}
