//! Millisecond stamps: `YYYY-MM-DDTHH:MM:SS.mmm000Z`, never before 2026-11-01.

use crate::error::{Error, Result};

pub const STAMP_FLOOR: &str = "2026-11-01";

/// Truncate a Slack/ISO timestamp to millisecond precision with a `000` microsecond suffix.
pub fn normalize_stamp(raw: &str) -> Result<String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(Error::msg("empty stamp"));
    }
    let Some(body) = s.strip_suffix('Z') else {
        return Err(Error::msg(format!("stamp missing Z: {s}")));
    };
    let (date_time, frac) = match body.split_once('.') {
        Some((head, frac)) => (head, frac),
        None => (body, ""),
    };
    if date_time.len() != 19 || !date_time.as_bytes().get(10).is_some_and(|b| *b == b'T') {
        return Err(Error::msg(format!("stamp shape: {s}")));
    }
    let millis: String = frac
        .chars()
        .filter(|c| c.is_ascii_digit())
        .take(3)
        .collect();
    let millis = format!("{millis:0<3}");
    let out = format!("{date_time}.{millis}000Z");
    if !stamp_ok(&out) {
        return Err(Error::msg(format!("stamp out of range: {out}")));
    }
    Ok(out)
}

pub fn stamp_ok(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 27 || !value.ends_with("000Z") {
        return false;
    }
    let date = &value[..10];
    bytes[10] == b'T'
        && bytes[19] == b'.'
        && value.is_ascii()
        && date.as_bytes()[4] == b'-'
        && date >= STAMP_FLOOR
}

/// First candidate that normalizes wins.
pub fn first_valid_stamp<'a>(candidates: impl IntoIterator<Item = &'a str>) -> Result<String> {
    let mut last = String::from("no stamp candidates");
    for raw in candidates {
        if raw.is_empty() {
            continue;
        }
        match normalize_stamp(raw) {
            Ok(stamp) => return Ok(stamp),
            Err(err) => last = err.to_string(),
        }
    }
    Err(Error::msg(last))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncates_synthetic_microseconds() {
        assert_eq!(
            normalize_stamp("2026-12-09T19:19:02.000130Z").unwrap(),
            "2026-12-09T19:19:02.000000Z"
        );
        assert_eq!(
            normalize_stamp("2026-12-09T19:19:02.575159Z").unwrap(),
            "2026-12-09T19:19:02.575000Z"
        );
    }

    #[test]
    fn rejects_epoch_and_empty() {
        assert!(normalize_stamp("").is_err());
        assert!(normalize_stamp("1970-01-01T00:00:00.000000Z").is_err());
        assert!(normalize_stamp("2026-10-31T23:59:59.000000Z").is_err());
    }
}
