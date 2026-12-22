// SPDX-License-Identifier: Apache-2.0
//! Parsing, normalization, cause naming, receipt encoding, and legacy-issue matching for `quint-net publish`.

use std::collections::BTreeSet;

use check_domain::merge_group_gate::reports_job;

use super::model::{JobResult, Outcome, LANE_PREFIX, LANE_SUMMARY_JOB, NET_PARTS};

const TIMEOUT_PREFIX: &str = "The job has exceeded the maximum execution time of ";
const LEGACY_HEADER_LINE1: &str = "# 起票のきっかけ";
const LEGACY_HEADER_PREFIX: &str = "main への push の CI（";
const LEGACY_HEADER_MID: &str = "）で、次のジョブが落ちた。#1786 の網";

pub(super) fn validate_repo(repo: &str) -> Result<(), String> {
  let Some((owner, name)) = repo.split_once('/') else {
    return Err(format!("invalid GITHUB_REPOSITORY `{repo}`"));
  };
  let valid = |s: &str| {
    !s.is_empty()
      && s != "."
      && s != ".."
      && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
  };
  if !valid(owner) || !valid(name) || name.contains('/') {
    return Err(format!("invalid GITHUB_REPOSITORY `{repo}`"));
  }
  Ok(())
}

pub(super) fn validate_sha(sha: &str) -> Result<(), String> {
  if sha.len() != 40 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
    return Err(format!("invalid HEAD_SHA `{sha}`: expected 40-character hexadecimal SHA"));
  }
  Ok(())
}

pub(super) fn normalize_attempt_url(run_url: &str, attempt: u32) -> String {
  let base = run_url.split("/attempts/").next().unwrap_or(run_url).trim_end_matches('/');
  format!("{base}/attempts/{attempt}")
}

fn strip_shard_suffix(name: &str) -> String {
  let Some(inner) = name.strip_suffix(')') else {
    return name.to_string();
  };
  let Some((prefix, frac)) = inner.rsplit_once(' ') else {
    return name.to_string();
  };
  let Some((num, den)) = frac.split_once('/') else {
    return name.to_string();
  };
  let valid_pos = |s: &str| {
    !s.is_empty()
      && s.as_bytes()[0].is_ascii_digit()
      && s.as_bytes()[0] != b'0'
      && s.bytes().all(|b| b.is_ascii_digit())
  };
  if valid_pos(num) && valid_pos(den) {
    format!("{prefix})")
  } else {
    name.to_string()
  }
}

fn strip_matrix_value(name: &str) -> &str {
  let Some(without_close) = name.strip_suffix(')') else {
    return name;
  };
  let Some((prefix, value)) = without_close.rsplit_once(" (") else {
    return name;
  };
  if prefix.ends_with(')') && !value.contains('(') && !value.contains(')') {
    prefix
  } else {
    name
  }
}

/// Returns the canonical Quint Net part name for a job, or the original name if unrecognized.
pub(super) fn quint_part(name: &str) -> &str {
  let unsharded = strip_shard_suffix(name);
  let trimmed = strip_matrix_value(&unsharded);
  NET_PARTS.iter().copied().find(|part| trimmed.ends_with(part)).unwrap_or(name)
}

pub(super) fn is_net_part(name: &str) -> bool {
  let part = quint_part(name);
  NET_PARTS.contains(&part)
}

/// The name that failures of one job share across runs: a Quint part, or the job without its
/// matrix values.
pub(super) fn cause_name(name: &str) -> &str {
  if is_net_part(name) {
    return quint_part(name);
  }
  let mut cause = name;
  while let Some((job, _)) = cause.strip_suffix(')').and_then(|rest| rest.rsplit_once(" (")) {
    cause = job;
  }
  cause
}

/// The causes to report among the failed and timed-out jobs of one run.
pub(super) fn causes(results: &BTreeSet<JobResult>) -> BTreeSet<JobResult> {
  let named: BTreeSet<JobResult> =
    results.iter().map(|job| JobResult::new(cause_name(&job.name), job.outcome)).collect();
  let lane_failed = named.iter().any(|job| job.name.starts_with(LANE_PREFIX));
  named.into_iter().filter(|job| reports_job(true, job.name == LANE_SUMMARY_JOB, lane_failed)).collect()
}

/// Parses `The job has exceeded the maximum execution time of (?:(\d+)h)?(\d+)m(\d+)s` into seconds.
pub(super) fn parse_timeout_annotation(message: &str) -> Option<u64> {
  let mut rest = message.strip_prefix(TIMEOUT_PREFIX)?;
  let hours = if let Some((h_str, after_h)) = rest.split_once('h') {
    if h_str.is_empty() || !h_str.bytes().all(|b| b.is_ascii_digit()) {
      return None;
    }
    rest = after_h;
    h_str.parse::<u64>().ok()?
  } else {
    0
  };
  let (m_str, after_m) = rest.split_once('m')?;
  let s_str = after_m.strip_suffix('s')?;
  if m_str.is_empty()
    || s_str.is_empty()
    || !m_str.bytes().all(|b| b.is_ascii_digit())
    || !s_str.bytes().all(|b| b.is_ascii_digit())
  {
    return None;
  }
  let minutes = m_str.parse::<u64>().ok()?;
  let seconds = s_str.parse::<u64>().ok()?;
  hours.checked_mul(3_600)?.checked_add(minutes.checked_mul(60)?)?.checked_add(seconds)
}

/// Parses an ISO-8601 / RFC 3339 timestamp into nanoseconds since Unix epoch.
pub(super) fn parse_iso8601_nanos(raw: &str) -> Result<i128, String> {
  let s = raw.trim();
  let bytes = s.as_bytes();
  if bytes.len() < 20
    || bytes[4] != b'-'
    || bytes[7] != b'-'
    || !matches!(bytes[10], b'T' | b't' | b' ')
    || bytes[13] != b':'
    || bytes[16] != b':'
  {
    return Err(format!("invalid ISO-8601 timestamp `{raw}`"));
  }
  let year = parse_i64_digits(&s[0..4], raw)?;
  let month = parse_i64_digits(&s[5..7], raw)?;
  let day = parse_i64_digits(&s[8..10], raw)?;
  let hour = parse_i64_digits(&s[11..13], raw)?;
  let min = parse_i64_digits(&s[14..16], raw)?;
  let sec = parse_i64_digits(&s[17..19], raw)?;
  if !(1..=12).contains(&month) || !(1..=days_in_month(year, month)).contains(&day) || hour > 23 || min > 59 || sec > 59
  {
    return Err(format!("out-of-range ISO-8601 timestamp `{raw}`"));
  }
  let mut rest = &s[19..];
  let mut nanos: i128 = 0;
  if let Some(after_dot) = rest.strip_prefix('.') {
    let frac_len = after_dot.bytes().take_while(u8::is_ascii_digit).count();
    if frac_len == 0 {
      return Err(format!("invalid fractional seconds in `{raw}`"));
    }
    nanos = parse_frac_nanos(&after_dot[..frac_len])?;
    rest = &after_dot[frac_len..];
  }
  let offset_secs = parse_tz_offset(rest, raw)?;
  let days = days_from_civil(year, month, day);
  let total_secs = i128::from(days) * 86_400 + i128::from(hour) * 3_600 + i128::from(min) * 60 + i128::from(sec)
    - i128::from(offset_secs);
  Ok(total_secs * 1_000_000_000 + nanos)
}

fn parse_frac_nanos(frac: &str) -> Result<i128, String> {
  let mut padded = [b'0'; 9];
  for (slot, byte) in padded.iter_mut().zip(frac.bytes()) {
    *slot = byte;
  }
  let text = std::str::from_utf8(&padded).map_err(|_| "invalid fractional seconds".to_string())?;
  text.parse::<i128>().map_err(|_| "invalid fractional seconds".to_string())
}

fn parse_tz_offset(rest: &str, raw: &str) -> Result<i64, String> {
  if rest == "Z" || rest == "z" {
    return Ok(0);
  }
  if rest.len() == 6 && (rest.starts_with('+') || rest.starts_with('-')) && rest.as_bytes()[3] == b':' {
    let sign = if rest.starts_with('+') { 1 } else { -1 };
    let oh = parse_i64_digits(&rest[1..3], raw)?;
    let om = parse_i64_digits(&rest[4..6], raw)?;
    if oh > 23 || om > 59 {
      return Err(format!("out-of-range timezone offset in `{raw}`"));
    }
    return Ok(sign * (oh * 3_600 + om * 60));
  }
  Err(format!("missing or invalid timezone in `{raw}`"))
}

fn parse_i64_digits(part: &str, full: &str) -> Result<i64, String> {
  if !part.bytes().all(|b| b.is_ascii_digit()) {
    return Err(format!("invalid ISO-8601 timestamp `{full}`"));
  }
  part.parse::<i64>().map_err(|_| format!("invalid ISO-8601 timestamp `{full}`"))
}

fn days_in_month(y: i64, m: i64) -> i64 {
  match m {
    | 1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    | 4 | 6 | 9 | 11 => 30,
    | 2 => {
      if (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0) {
        29
      } else {
        28
      }
    },
    | _ => 0,
  }
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
  let y = if month <= 2 { year - 1 } else { year };
  let era = y.div_euclid(400);
  let yoe = y - era * 400;
  let mp = if month > 2 { month - 3 } else { month + 9 };
  let doy = (153 * mp + 2) / 5 + day - 1;
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  era * 146_097 + doe - 719_468
}

/// Extracts the PR number from a squash-merge commit message: the last `(#N)` on the first line.
pub(super) fn pr_number(message: &str) -> Option<String> {
  let first_line = message.lines().next().unwrap_or("");
  let bytes = first_line.as_bytes();
  let mut idx = 0;
  let mut last: Option<String> = None;
  while idx + 3 < bytes.len() {
    if bytes[idx] == b'(' && bytes[idx + 1] == b'#' {
      let start = idx + 2;
      let mut end = start;
      while end < bytes.len() && bytes[end].is_ascii_digit() {
        end += 1;
      }
      if end > start && end < bytes.len() && bytes[end] == b')' {
        last = Some(first_line[start..end].to_string());
        idx = end + 1;
        continue;
      }
    }
    idx += 1;
  }
  last
}

/// Returns the 1-based line number of `MERGE_GROUP_SELECTIVE = True|False`.
pub(super) fn switch_line(text: &str) -> Option<usize> {
  text
    .lines()
    .enumerate()
    .find(|(_, line)| matches!(line.trim(), "MERGE_GROUP_SELECTIVE = True" | "MERGE_GROUP_SELECTIVE = False"))
    .map(|(index, _)| index + 1)
}

/// Percent-encodes UTF-8 bytes matching Python `urllib.parse.quote(s, safe="")`.
pub(super) fn percent_encode(input: &str) -> String {
  const HEX: &[u8; 16] = b"0123456789ABCDEF";
  let mut out = String::with_capacity(input.len());
  for byte in input.bytes() {
    if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
      out.push(byte as char);
    } else {
      out.push('%');
      out.push(HEX[(byte >> 4) as usize] as char);
      out.push(HEX[(byte & 0x0F) as usize] as char);
    }
  }
  out
}

/// Decodes percent-encoded UTF-8 sequences matching Python `urllib.parse.unquote(s)`.
pub(super) fn percent_decode(input: &str) -> String {
  let bytes = input.as_bytes();
  let mut decoded = Vec::with_capacity(bytes.len());
  let mut idx = 0;
  while idx < bytes.len() {
    if bytes[idx] == b'%' && idx + 2 < bytes.len() {
      if let (Some(hi), Some(lo)) = (hex_value(bytes[idx + 1]), hex_value(bytes[idx + 2])) {
        decoded.push((hi << 4) | lo);
        idx += 3;
        continue;
      }
    }
    decoded.push(bytes[idx]);
    idx += 1;
  }
  String::from_utf8_lossy(&decoded).into_owned()
}

fn hex_value(byte: u8) -> Option<u8> {
  match byte {
    | b'0'..=b'9' => Some(byte - b'0'),
    | b'a'..=b'f' => Some(byte - b'a' + 10),
    | b'A'..=b'F' => Some(byte - b'A' + 10),
    | _ => None,
  }
}

pub(super) fn receipt(run_url: &str, name: &str, outcome: Outcome) -> String {
  format!("<!-- quint-net {run_url} {} {} -->", outcome.as_str(), percent_encode(name))
}

pub(super) fn reported_attempts(text: &str) -> Vec<(String, JobResult)> {
  let mut out = Vec::new();
  for line in text.lines() {
    let Some(inner) = line.strip_prefix("<!-- quint-net ").and_then(|s| s.strip_suffix(" -->")) else {
      continue;
    };
    let mut parts = inner.split(' ');
    let (Some(run_url), Some(result_raw), Some(encoded_name), None) =
      (parts.next(), parts.next(), parts.next(), parts.next())
    else {
      continue;
    };
    if run_url.is_empty()
      || encoded_name.is_empty()
      || run_url.chars().any(char::is_whitespace)
      || encoded_name.chars().any(char::is_whitespace)
    {
      continue;
    }
    let Some(outcome) = Outcome::parse(result_raw) else {
      continue;
    };
    let decoded = percent_decode(encoded_name);
    out.push((run_url.to_string(), JobResult::new(cause_name(&decoded), outcome)));
  }
  out
}

pub(super) fn legacy_results(text: &str) -> BTreeSet<JobResult> {
  let summary = text.split("\n\n").next().unwrap_or("");
  let mut lines = summary.lines();
  if lines.next() != Some(LEGACY_HEADER_LINE1) {
    return BTreeSet::new();
  }
  let Some(second) = lines.next() else {
    return BTreeSet::new();
  };
  let Some(after_prefix) = second.strip_prefix(LEGACY_HEADER_PREFIX) else {
    return BTreeSet::new();
  };
  let Some((url_part, _)) = after_prefix.split_once(LEGACY_HEADER_MID) else {
    return BTreeSet::new();
  };
  if url_part.is_empty() || url_part.chars().any(char::is_whitespace) {
    return BTreeSet::new();
  }
  lines
    .filter_map(|line| {
      let rest = line.strip_prefix("- ")?;
      NET_PARTS.iter().any(|part| rest.ends_with(part)).then(|| JobResult::new(quint_part(rest), Outcome::Failure))
    })
    .collect()
}

pub(super) fn reported_in_body(text: &str, run_url: &str, job: &JobResult) -> bool {
  if reported_attempts(text).iter().any(|(url, found)| url == run_url && found == job) {
    return true;
  }
  if let Some(base_url) = run_url.strip_suffix("/attempts/1") {
    return text.contains(&format!("CI（{base_url}）で")) && legacy_results(text).contains(job);
  }
  false
}

pub(super) fn has_commit_line(body: &str, sha: &str) -> bool {
  let english = format!("1. Check out commit {sha}.");
  let legacy = format!("1. コミット {sha} を取り出す。");
  body.lines().any(|line| line == english || line == legacy)
}
