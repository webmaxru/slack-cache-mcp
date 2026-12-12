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
    if !value.is_ascii() || value.len() != 27 || !value.ends_with("000Z") {
        return false;
    }
    let bytes = value.as_bytes();
    let digits = [0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18, 20, 21, 22];
    if !digits.iter().all(|&i| bytes[i].is_ascii_digit()) {
        return false;
    }
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
        || bytes[19] != b'.'
    {
        return false;
    }
    let Ok(year) = value[0..4].parse::<i32>() else {
        return false;
    };
    let Ok(month) = value[5..7].parse::<u32>() else {
        return false;
    };
    let Ok(day) = value[8..10].parse::<u32>() else {
        return false;
    };
    let Ok(hour) = value[11..13].parse::<u32>() else {
        return false;
    };
    let Ok(min) = value[14..16].parse::<u32>() else {
        return false;
    };
    let Ok(sec) = value[17..19].parse::<u32>() else {
        return false;
    };
    if !(1..=12).contains(&month)
        || day < 1
        || day > days_in_month(year, month)
        || hour > 23
        || min > 59
        || sec > 59
    {
        return false;
    }
    &value[..10] >= STAMP_FLOOR
}

/// Epoch seconds for a stats/search bound.
///
/// Numbers and numeric strings are Slack epoch seconds. `Z` and numeric
/// offsets are absolute. A naive ISO value uses `tz` (`Europe/Stockholm` or
/// `+HH:MM`); with no tz it is UTC. A date alone is the start of that day.
pub fn parse_bound(raw: &str, tz: Option<&str>) -> Result<f64> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(Error::msg("empty time bound"));
    }
    if !raw.contains('-') && !raw.contains('T') {
        return raw
            .parse::<f64>()
            .map_err(|_| Error::msg(format!("bad time bound: {raw}")));
    }
    let (date, time) = match raw.split_once('T') {
        Some((date, time)) => (date, time),
        None => (raw, "00:00:00"),
    };
    if date.len() != 10
        || date.as_bytes().get(4) != Some(&b'-')
        || date.as_bytes().get(7) != Some(&b'-')
    {
        return Err(Error::msg(format!("bad time bound: {raw}")));
    }
    let year: i32 = date[0..4]
        .parse()
        .map_err(|_| Error::msg(format!("bad time bound: {raw}")))?;
    let month: u32 = date[5..7]
        .parse()
        .map_err(|_| Error::msg(format!("bad time bound: {raw}")))?;
    let day: u32 = date[8..10]
        .parse()
        .map_err(|_| Error::msg(format!("bad time bound: {raw}")))?;
    let (clock, zone) = split_zone(time);
    let mut parts = clock.split(':');
    let hour: u32 = parts
        .next()
        .unwrap_or("0")
        .parse()
        .map_err(|_| Error::msg(format!("bad time bound: {raw}")))?;
    let min: u32 = parts
        .next()
        .unwrap_or("0")
        .parse()
        .map_err(|_| Error::msg(format!("bad time bound: {raw}")))?;
    let sec_raw = parts.next().unwrap_or("0");
    let (sec_txt, frac_txt) = sec_raw.split_once('.').unwrap_or((sec_raw, "0"));
    let sec: u32 = sec_txt
        .parse()
        .map_err(|_| Error::msg(format!("bad time bound: {raw}")))?;
    let mut frac = frac_txt
        .chars()
        .filter(|c| c.is_ascii_digit())
        .take(6)
        .collect::<String>();
    while frac.len() < 6 {
        frac.push('0');
    }
    let micros: i64 = frac
        .parse()
        .map_err(|_| Error::msg(format!("bad time bound: {raw}")))?;
    if !(1..=12).contains(&month)
        || day < 1
        || day > days_in_month(year, month)
        || hour > 23
        || min > 59
        || sec > 59
    {
        return Err(Error::msg(format!("bad time bound: {raw}")));
    }
    let civil = unix_days(year, month, day) * 86_400
        + i64::from(hour) * 3600
        + i64::from(min) * 60
        + i64::from(sec);
    let offset = match zone {
        Some(off) => parse_offset(off)?,
        None => match tz.map(str::trim).filter(|s| !s.is_empty()) {
            None | Some("UTC") | Some("Z") | Some("utc") | Some("z") => 0,
            Some("Europe/Stockholm") => stockholm_offset_for_local(civil),
            Some(other) => parse_offset(other)
                .map_err(|_| Error::msg(format!("unsupported timezone: {other}")))?,
        },
    };
    Ok((civil - offset) as f64 + (micros as f64) / 1_000_000.0)
}

fn split_zone(time: &str) -> (&str, Option<&str>) {
    if let Some(rest) = time.strip_suffix('Z').or_else(|| time.strip_suffix('z')) {
        return (rest, Some("+00:00"));
    }
    if let Some(idx) = time.rfind(['+', '-']) {
        if idx > 0 {
            return (&time[..idx], Some(&time[idx..]));
        }
    }
    (time, None)
}

fn parse_offset(raw: &str) -> Result<i64> {
    let raw = raw.trim();
    if raw == "Z" || raw.eq_ignore_ascii_case("UTC") || raw == "+00:00" || raw == "+0000" {
        return Ok(0);
    }
    let sign = match raw.as_bytes().first() {
        Some(b'+') => 1,
        Some(b'-') => -1,
        _ => return Err(Error::msg(format!("bad offset: {raw}"))),
    };
    let body = &raw[1..];
    let (hour_txt, min_txt) = if let Some((h, m)) = body.split_once(':') {
        (h, m)
    } else if body.len() == 4 {
        (&body[..2], &body[2..])
    } else {
        return Err(Error::msg(format!("bad offset: {raw}")));
    };
    let hour: i64 = hour_txt
        .parse()
        .map_err(|_| Error::msg(format!("bad offset: {raw}")))?;
    let min: i64 = min_txt
        .parse()
        .map_err(|_| Error::msg(format!("bad offset: {raw}")))?;
    if hour > 23 || min > 59 {
        return Err(Error::msg(format!("bad offset: {raw}")));
    }
    Ok(sign * (hour * 3600 + min * 60))
}

fn stockholm_offset_for_local(civil_as_utc: i64) -> i64 {
    let cest = civil_as_utc - 7200;
    // CEST when the UTC instant for a +2 reading falls inside EU DST.
    // Midsummer makes both the +1 and +2 candidates fall inside DST.
    if eu_dst(cest) {
        7200
    } else {
        3600
    }
}

fn eu_dst(utc: i64) -> bool {
    let year = year_of_unix(utc);
    let start = unix_days(year, 3, last_sunday(year, 3)) * 86_400 + 3600;
    let end = unix_days(year, 10, last_sunday(year, 10)) * 86_400 + 3600;
    utc >= start && utc < end
}

fn last_sunday(year: i32, month: u32) -> u32 {
    let mut day = days_in_month(year, month);
    while weekday(year, month, day) != 0 {
        day -= 1;
    }
    day
}

fn weekday(year: i32, month: u32, day: u32) -> u32 {
    (unix_days(year, month, day) + 4).rem_euclid(7) as u32
}

fn year_of_unix(utc: i64) -> i32 {
    let days = utc.div_euclid(86_400);
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }) as i32
}

fn unix_days(year: i32, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp as u64 + 2) / 5 + day as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era as i64 * 146_097 + doe as i64 - 719_468
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap(year) => 29,
        2 => 28,
        _ => 0,
    }
}

fn leap(year: i32) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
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

    #[test]
    fn rejects_impossible_calendar_dates() {
        assert!(!stamp_ok("2026-99-99T99:99:99.123000Z"));
        assert!(!stamp_ok("2026-02-29T00:00:00.000000Z"));
        assert!(stamp_ok("2026-12-09T19:19:02.575000Z"));
    }

    #[test]
    fn stockholm_november_matches_the_frozen_epoch() {
        let epoch = parse_bound("1793487600", None).unwrap();
        assert_eq!(epoch, 1793487600.0);
        assert_eq!(parse_bound("2026-10-31T23:00:00Z", None).unwrap(), epoch);
        assert_eq!(
            parse_bound("2026-11-01T00:00:00", Some("Europe/Stockholm")).unwrap(),
            epoch
        );
        assert_eq!(
            parse_bound("2026-07-01T12:00:00", Some("Europe/Stockholm")).unwrap(),
            parse_bound("2026-07-01T10:00:00Z", None).unwrap()
        );
    }
}
