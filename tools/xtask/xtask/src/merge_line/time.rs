// SPDX-License-Identifier: Apache-2.0
//! Zero-dependency RFC 3339 / ISO-8601 UTC timestamp parser and formatter.
use std::time::{SystemTime, UNIX_EPOCH};

/// Current UTC time as Unix epoch seconds.
pub(crate) fn now_unix_secs() -> Result<i64, String> {
  let dur = SystemTime::now().duration_since(UNIX_EPOCH).map_err(|e| format!("system clock before Unix epoch: {e}"))?;
  i64::try_from(dur.as_secs()).map_err(|_| "system clock overflow".into())
}

/// Formats Unix epoch seconds as `YYYY-MM-DDTHH:MM:SS+00:00` (matching Python's
/// `datetime.now(timezone.utc).isoformat(timespec="seconds")`).
pub(crate) fn format_utc_rfc3339(secs: i64) -> String {
  let days = secs.div_euclid(86_400);
  let rem = secs.rem_euclid(86_400);
  let hour = rem / 3_600;
  let min = (rem % 3_600) / 60;
  let sec = rem % 60;
  let (year, month, day) = civil_from_days(days);
  format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}+00:00")
}

/// Parses an ISO-8601 / RFC 3339 timestamp (`YYYY-MM-DDTHH:MM:SS[.frac](Z|+HH:MM|-HH:MM)`) into
/// Unix epoch seconds.
pub(crate) fn parse_rfc3339_secs(raw: &str) -> Result<i64, String> {
  let s = raw.trim();
  let bytes = s.as_bytes();
  if bytes.len() < 20 || bytes[4] != b'-' || bytes[7] != b'-' || (bytes[10] != b'T' && bytes[10] != b't') {
    return Err(format!("invalid ISO-8601 timestamp `{raw}`"));
  }
  if bytes[13] != b':' || bytes[16] != b':' {
    return Err(format!("invalid ISO-8601 timestamp `{raw}`"));
  }
  let year = parse_digits(&s[0..4], raw)?;
  let month = parse_digits(&s[5..7], raw)?;
  let day = parse_digits(&s[8..10], raw)?;
  let hour = parse_digits(&s[11..13], raw)?;
  let min = parse_digits(&s[14..16], raw)?;
  let sec = parse_digits(&s[17..19], raw)?;
  if !(1..=12).contains(&month) || !(1..=days_in_month(year, month)).contains(&day) || hour > 23 || min > 59 || sec > 59
  {
    return Err(format!("out-of-range ISO-8601 timestamp `{raw}`"));
  }
  let mut rest = &s[19..];
  if let Some(after_dot) = rest.strip_prefix('.') {
    let frac_len = after_dot.bytes().take_while(u8::is_ascii_digit).count();
    if frac_len == 0 {
      return Err(format!("invalid fractional seconds in `{raw}`"));
    }
    rest = &after_dot[frac_len..];
  }
  let offset_secs: i64 = if rest == "Z" || rest == "z" {
    0
  } else if rest.len() == 6 && (rest.starts_with('+') || rest.starts_with('-')) && rest.as_bytes()[3] == b':' {
    let sign = if rest.starts_with('+') { 1i64 } else { -1i64 };
    let oh = parse_digits(&rest[1..3], raw)?;
    let om = parse_digits(&rest[4..6], raw)?;
    if oh > 23 || om > 59 {
      return Err(format!("out-of-range timezone offset in `{raw}`"));
    }
    sign * (oh * 3_600 + om * 60)
  } else {
    return Err(format!("missing or invalid timezone in `{raw}`"));
  };
  let days = days_from_civil(year, month, day);
  Ok(days * 86_400 + hour * 3_600 + min * 60 + sec - offset_secs)
}

fn parse_digits(part: &str, full: &str) -> Result<i64, String> {
  if !part.bytes().all(|b| b.is_ascii_digit()) {
    return Err(format!("invalid ISO-8601 timestamp `{full}`"));
  }
  part.parse::<i64>().map_err(|_| format!("invalid ISO-8601 timestamp `{full}`"))
}

fn is_leap_year(y: i64) -> bool {
  (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0)
}

fn days_in_month(y: i64, m: i64) -> i64 {
  match m {
    | 1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    | 4 | 6 | 9 | 11 => 30,
    | 2 => {
      if is_leap_year(y) {
        29
      } else {
        28
      }
    },
    | _ => 0,
  }
}

/// Howard Hinnant's civil-to-days algorithm (public domain), returning days since 1970-01-01.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
  let y = if month <= 2 { year - 1 } else { year };
  let era = y.div_euclid(400);
  let yoe = y - era * 400;
  let mp = if month > 2 { month - 3 } else { month + 9 };
  let doy = (153 * mp + 2) / 5 + day - 1;
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  era * 146_097 + doe - 719_468
}

/// Inverse of `days_from_civil`: days since 1970-01-01 to `(year, month, day)`.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
  let z = days + 719_468;
  let era = z.div_euclid(146_097);
  let doe = z - era * 146_097;
  let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
  let y = yoe + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let day = doy - (153 * mp + 2) / 5 + 1;
  let month = if mp < 10 { mp + 3 } else { mp - 9 };
  let year = if month <= 2 { y + 1 } else { y };
  (year, month, day)
}
