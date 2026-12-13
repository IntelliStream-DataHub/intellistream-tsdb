// SPDX-License-Identifier: AGPL-3.0-only
//! ISO-8601 / RFC 3339, relative time, duration, and epoch-millisecond parsing & formatting.
//!
//! Zero external date/time dependencies: uses Howard Hinnant's exact civil-date algorithms so
//! pre-1970, leap-year, and millisecond timestamps convert accurately in O(1).

use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;

const MS_PER_SEC: i64 = 1_000;
const MS_PER_MIN: i64 = 60 * MS_PER_SEC;
const MS_PER_HOUR: i64 = 60 * MS_PER_MIN;
const MS_PER_DAY: i64 = 24 * MS_PER_HOUR;

/// Returns the current wall-clock UTC timestamp in milliseconds since Unix epoch.
pub fn now_ms() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_millis()).unwrap_or(i64::MAX),
        Err(e) => {
            let ms = e.duration().as_millis();
            i64::try_from(ms).map(|v| -v).unwrap_or(i64::MIN)
        }
    }
}

/// Parses a JSON timestamp value (either integer epoch-ms or ISO-8601 / epoch-ms / relative string).
pub fn parse_timestamp_value(v: &Value, reference_now_ms: i64) -> Result<i64, String> {
    match v {
        Value::Number(n) => {
            if let Some(ms) = n.as_i64() {
                Ok(ms)
            } else {
                Err(format!("timestamp number {n} is not a valid 64-bit integer epoch-ms"))
            }
        }
        Value::String(s) => parse_timestamp_str(s, reference_now_ms),
        other => Err(format!(
            "invalid timestamp {other}: expected epoch-ms integer or ISO-8601 string (e.g. '2026-01-15T12:00:00Z')"
        )),
    }
}

/// Parses a string timestamp:
/// - Epoch milliseconds as integer text (e.g. `"1700000000000"`, `"-1000"`)
/// - `"now"`, `"now-15m"`, `"now+5s"`, or shorthand relative offset `"-1h"`, `"-7d"`
/// - RFC 3339 / ISO-8601 (`"2026-01-15T12:30:45Z"`, `"2026-01-15T14:30:45.123+02:00"`,
///   `"2026-01-15 12:30:45Z"`, `"2026-01-15"`)
pub fn parse_timestamp_str(input: &str, reference_now_ms: i64) -> Result<i64, String> {
    let s = input.trim();
    if s.is_empty() {
        return Err("timestamp must not be empty".to_string());
    }

    if s.eq_ignore_ascii_case("now") {
        return Ok(reference_now_ms);
    }

    // Relative forms: "now-5m", "now+10s", "-1h", "-30m"
    if let Some(rest) =
        s.strip_prefix("now").or_else(|| s.strip_prefix("NOW")).filter(|r| r.starts_with('-') || r.starts_with('+'))
    {
        let sign = if rest.starts_with('-') { -1i64 } else { 1i64 };
        let dur_ms = parse_duration_str(&rest[1..])?;
        return reference_now_ms
            .checked_add(sign.saturating_mul(dur_ms))
            .ok_or_else(|| format!("relative timestamp {input:?} overflows i64"));
    }

    // Pure signed integer -> epoch milliseconds
    if let Ok(ms) = s.parse::<i64>() {
        return Ok(ms);
    }

    // Relative shorthand like "-1h", "-7d", "-500ms" (has non-digit unit suffix)
    if let Some(rest) = s.strip_prefix('-')
        && rest.bytes().next().is_some_and(|b| b.is_ascii_digit())
        && !rest.contains('-')
        && !rest.contains(':')
        && let Ok(dur_ms) = parse_duration_str(rest)
    {
        return reference_now_ms
            .checked_sub(dur_ms)
            .ok_or_else(|| format!("relative timestamp {input:?} underflows i64"));
    }

    parse_iso8601(s)
}

/// Parses an ISO-8601 / RFC 3339 timestamp into UTC epoch milliseconds.
pub fn parse_iso8601(s: &str) -> Result<i64, String> {
    if !s.is_ascii() {
        return Err(format!("invalid timestamp {s:?}: must contain ASCII characters only"));
    }
    let b = s.as_bytes();
    if b.len() < 10 || b[4] != b'-' || b[7] != b'-' {
        return Err(format!(
            "invalid timestamp {s:?}: expected ISO-8601 (YYYY-MM-DD[THH:MM:SS[.sss](Z|±HH:MM)]), relative ('-1h', 'now'), or epoch-ms"
        ));
    }

    let year: i32 = parse_fixed_u32(&s[0..4]).ok_or_else(|| format!("invalid year in timestamp {s:?}"))? as i32;
    let month: u32 = parse_fixed_u32(&s[5..7]).ok_or_else(|| format!("invalid month in timestamp {s:?}"))?;
    let day: u32 = parse_fixed_u32(&s[8..10]).ok_or_else(|| format!("invalid day in timestamp {s:?}"))?;

    if !(1..=12).contains(&month) {
        return Err(format!("month out of range (1..=12) in {s:?}"));
    }
    let max_day = days_in_month(year, month);
    if day < 1 || day > max_day {
        return Err(format!("day {day} out of range (1..={max_day}) for {year:04}-{month:02} in {s:?}"));
    }

    let days = days_from_civil(year, month, day);
    if b.len() == 10 {
        return days.checked_mul(MS_PER_DAY).ok_or_else(|| format!("timestamp {s:?} out of i64 ms range"));
    }

    let sep = b[10];
    if sep != b'T' && sep != b't' && sep != b' ' {
        return Err(format!("invalid date/time separator in {s:?}"));
    }
    let rest = &s[11..];
    if rest.len() < 8 || rest.as_bytes()[2] != b':' || rest.as_bytes()[5] != b':' {
        return Err(format!("invalid time component in {s:?}: expected HH:MM:SS"));
    }

    let hour = parse_fixed_u32(&rest[0..2]).ok_or_else(|| format!("invalid hour in {s:?}"))?;
    let minute = parse_fixed_u32(&rest[3..5]).ok_or_else(|| format!("invalid minute in {s:?}"))?;
    let second = parse_fixed_u32(&rest[6..8]).ok_or_else(|| format!("invalid second in {s:?}"))?;
    if hour > 23 || minute > 59 || second > 59 {
        return Err(format!("time {hour:02}:{minute:02}:{second:02} out of range in {s:?}"));
    }

    let mut tail = &rest[8..];
    let mut millis: i64 = 0;
    if let Some(after_dot) = tail.strip_prefix('.') {
        let digits_len = after_dot.bytes().take_while(|c| c.is_ascii_digit()).count();
        if digits_len == 0 {
            return Err(format!("expected fractional digits after '.' in {s:?}"));
        }
        let frac = &after_dot[..digits_len];
        // Take first 3 digits right-padded with zeros to get milliseconds.
        let mut scale = 100i64;
        for ch in frac.bytes().take(3) {
            millis += i64::from(ch - b'0') * scale;
            scale /= 10;
        }
        tail = &after_dot[digits_len..];
    }

    let offset_ms: i64 = if tail.is_empty() || tail == "Z" || tail == "z" {
        0
    } else if tail.starts_with('+') || tail.starts_with('-') {
        let sign = if tail.starts_with('+') { 1i64 } else { -1i64 };
        let tz = &tail[1..];
        let (oh, om) = if tz.len() == 5 && tz.as_bytes()[2] == b':' {
            (
                parse_fixed_u32(&tz[0..2]).ok_or_else(|| format!("invalid offset hour in {s:?}"))?,
                parse_fixed_u32(&tz[3..5]).ok_or_else(|| format!("invalid offset minute in {s:?}"))?,
            )
        } else if tz.len() == 4 {
            (
                parse_fixed_u32(&tz[0..2]).ok_or_else(|| format!("invalid offset hour in {s:?}"))?,
                parse_fixed_u32(&tz[2..4]).ok_or_else(|| format!("invalid offset minute in {s:?}"))?,
            )
        } else {
            return Err(format!("invalid timezone offset {tail:?} in {s:?}: expected Z or ±HH:MM"));
        };
        if oh > 23 || om > 59 {
            return Err(format!("timezone offset {tail:?} out of range in {s:?}"));
        }
        sign * (i64::from(oh) * MS_PER_HOUR + i64::from(om) * MS_PER_MIN)
    } else {
        return Err(format!("unexpected trailing characters {tail:?} in timestamp {s:?}"));
    };

    let day_ms =
        i64::from(hour) * MS_PER_HOUR + i64::from(minute) * MS_PER_MIN + i64::from(second) * MS_PER_SEC + millis;
    days.checked_mul(MS_PER_DAY)
        .and_then(|d| d.checked_add(day_ms))
        .and_then(|t| t.checked_sub(offset_ms))
        .ok_or_else(|| format!("timestamp {s:?} out of i64 ms range"))
}

/// Formats UTC epoch milliseconds as an ISO-8601 / RFC 3339 string (`YYYY-MM-DDTHH:MM:SS[.sss]Z`).
pub fn format_iso8601(ms: i64) -> String {
    let days = ms.div_euclid(MS_PER_DAY);
    let rem = ms.rem_euclid(MS_PER_DAY);
    let (year, month, day) = civil_from_days(days);
    let hour = rem / MS_PER_HOUR;
    let rem = rem % MS_PER_HOUR;
    let minute = rem / MS_PER_MIN;
    let rem = rem % MS_PER_MIN;
    let second = rem / MS_PER_SEC;
    let millis = rem % MS_PER_SEC;

    if millis == 0 {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
    } else {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
    }
}

/// Parses a duration value from JSON (integer milliseconds or human string like `"5m"`, `"1h"`, `"7d"`, `"500ms"`).
/// For retention, `"off"` or `"none"` or `0` returns `0`.
pub fn parse_duration_value(v: &Value, allow_zero_or_off: bool) -> Result<i64, String> {
    let ms = match v {
        Value::Number(n) => {
            n.as_i64().ok_or_else(|| format!("duration number {n} must be an integer number of milliseconds"))?
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if allow_zero_or_off
                && (trimmed.eq_ignore_ascii_case("off")
                    || trimmed.eq_ignore_ascii_case("none")
                    || trimmed.eq_ignore_ascii_case("unlimited"))
            {
                return Ok(0);
            }
            if let Ok(raw) = trimmed.parse::<i64>() { raw } else { parse_duration_str(trimmed)? }
        }
        other => {
            return Err(format!(
                "invalid duration {other}: expected milliseconds integer or string like '30s', '5m', '24h', '7d'"
            ));
        }
    };
    if ms < 0 || (!allow_zero_or_off && ms == 0) {
        return Err(if allow_zero_or_off {
            format!("duration must be >= 0 ms, got {ms}")
        } else {
            format!("duration must be > 0 ms, got {ms}")
        });
    }
    Ok(ms)
}

/// Parses a positive duration string like `"500ms"`, `"30s"`, `"5m"`, `"2h"`, `"7d"`, `"1w"`,
/// or compound forms like `"1h30m"`.
pub fn parse_duration_str(input: &str) -> Result<i64, String> {
    let s = input.trim();
    if s.is_empty() {
        return Err("duration must not be empty".to_string());
    }
    if !s.is_ascii() {
        return Err(format!("invalid duration {input:?}: must contain ASCII characters only"));
    }
    let bytes = s.as_bytes();
    let mut i = 0usize;
    let mut total: i64 = 0;

    while i < bytes.len() {
        let num_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == num_start {
            return Err(format!("invalid duration {input:?}: expected number followed by unit (ms, s, m, h, d, w)"));
        }
        let n: i64 = s[num_start..i].parse().map_err(|_| format!("duration number overflow in {input:?}"))?;
        let unit_start = i;
        while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
            i += 1;
        }
        let unit = &s[unit_start..i];
        let mult: i64 = match unit {
            "ms" => 1,
            "s" | "sec" | "secs" => MS_PER_SEC,
            "m" | "min" | "mins" => MS_PER_MIN,
            "h" | "hr" | "hrs" => MS_PER_HOUR,
            "d" | "day" | "days" => MS_PER_DAY,
            "w" | "wk" | "wks" => 7 * MS_PER_DAY,
            "" => return Err(format!("missing unit in duration {input:?} (use ms, s, m, h, d, w)")),
            other => {
                return Err(format!("unknown duration unit {other:?} in {input:?} (supported: ms, s, m, h, d, w)"));
            }
        };
        let part = n.checked_mul(mult).ok_or_else(|| format!("duration {input:?} overflows i64 ms"))?;
        total = total.checked_add(part).ok_or_else(|| format!("duration {input:?} overflows i64 ms"))?;
    }

    Ok(total)
}

/// Formats a millisecond duration as a readable string (e.g. `"off"`, `"7d"`, `"1h30m"`, `"500ms"`).
pub fn format_duration(ms: i64) -> String {
    if ms <= 0 {
        return "off".to_string();
    }
    let mut rem = ms;
    let mut out = String::new();
    for (unit, size) in [("d", MS_PER_DAY), ("h", MS_PER_HOUR), ("m", MS_PER_MIN), ("s", MS_PER_SEC), ("ms", 1)] {
        let count = rem / size;
        if count > 0 {
            out.push_str(&format!("{count}{unit}"));
            rem %= size;
        }
    }
    out
}

fn parse_fixed_u32(s: &str) -> Option<u32> {
    if !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Howard Hinnant's `days_from_civil`: days since 1970-01-01.
fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let y = i64::from(year) - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

/// Howard Hinnant's `civil_from_days`: inverse of `days_from_civil`.
fn civil_from_days(z: i64) -> (i32, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year as i32, m as u32, d as u32)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn iso8601_roundtrip_and_offsets() {
        assert_eq!(parse_iso8601("1970-01-01T00:00:00Z").unwrap(), 0);
        assert_eq!(format_iso8601(0), "1970-01-01T00:00:00Z");

        let ms = parse_iso8601("2026-02-28T23:59:59.456Z").unwrap();
        assert_eq!(format_iso8601(ms), "2026-02-28T23:59:59.456Z");

        // Leap day 2024-02-29
        let leap = parse_iso8601("2024-02-29T12:00:00Z").unwrap();
        assert_eq!(format_iso8601(leap), "2024-02-29T12:00:00Z");
        assert!(parse_iso8601("2025-02-29T12:00:00Z").is_err());

        // Timezone offsets (+02:00 and -0500)
        assert_eq!(parse_iso8601("2026-01-15T14:30:00+02:00").unwrap(), parse_iso8601("2026-01-15T12:30:00Z").unwrap());
        assert_eq!(parse_iso8601("2026-01-15T07:30:00-0500").unwrap(), parse_iso8601("2026-01-15T12:30:00Z").unwrap());

        // Date only
        assert_eq!(parse_iso8601("2026-01-15").unwrap(), parse_iso8601("2026-01-15T00:00:00Z").unwrap());

        // Fractional seconds padding & truncation to ms
        assert_eq!(parse_iso8601("1970-01-01T00:00:01.5Z").unwrap(), 1500);
        assert_eq!(parse_iso8601("1970-01-01T00:00:01.25Z").unwrap(), 1250);
        assert_eq!(parse_iso8601("1970-01-01T00:00:01.123999Z").unwrap(), 1123);

        // Pre-1970 negative timestamps
        let pre = parse_iso8601("1969-12-31T23:59:59.500Z").unwrap();
        assert_eq!(pre, -500);
        assert_eq!(format_iso8601(pre), "1969-12-31T23:59:59.500Z");
    }

    #[test]
    fn epoch_ms_and_relative_parsing() {
        let now = 1_700_000_000_000i64;
        assert_eq!(parse_timestamp_value(&json!(1_700_000_000_000i64), now).unwrap(), now);
        assert_eq!(parse_timestamp_value(&json!("1700000000000"), now).unwrap(), now);
        assert_eq!(parse_timestamp_value(&json!("now"), now).unwrap(), now);
        assert_eq!(parse_timestamp_value(&json!("now-5m"), now).unwrap(), now - 300_000);
        assert_eq!(parse_timestamp_value(&json!("now+10s"), now).unwrap(), now + 10_000);
        assert_eq!(parse_timestamp_value(&json!("-1h"), now).unwrap(), now - 3_600_000);
        assert_eq!(parse_timestamp_value(&json!("-2d"), now).unwrap(), now - 2 * 86_400_000);
    }

    #[test]
    fn duration_parsing_and_formatting() {
        assert_eq!(parse_duration_str("500ms").unwrap(), 500);
        assert_eq!(parse_duration_str("30s").unwrap(), 30_000);
        assert_eq!(parse_duration_str("1h30m").unwrap(), 5_400_000);
        assert_eq!(parse_duration_value(&json!("off"), true).unwrap(), 0);
        assert!(parse_duration_value(&json!(0), false).is_err());
        assert_eq!(format_duration(0), "off");
        assert_eq!(format_duration(5_400_000), "1h30m");
        assert_eq!(format_duration(86_400_000), "1d");
    }

    #[test]
    fn non_ascii_timestamps_and_durations_return_err_without_panic() {
        let now = 1_700_000_000_000i64;
        for bad in
            ["2026-01-1é", "2026-01-15T12:30:4é", "2026-01-15T12:30:00+1é1", "2026-01-15T12:30:00+02:é", "éééé-01-01"]
        {
            assert!(parse_timestamp_str(bad, now).is_err(), "expected Err for {bad:?}");
        }
        assert!(parse_duration_str("5é").is_err());
        assert!(parse_duration_str("1h30é").is_err());
    }
}
