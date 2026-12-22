// SPDX-License-Identifier: Apache-2.0
//! Human approval records, calendar-day validation, and Pekko baseline tags.

use std::{collections::BTreeSet, env, fs, path::Path};

use super::yaml::YamlValue;

/// Whether `value` is a `YYYY-MM-DD` string representing a real Gregorian calendar day.
pub fn is_calendar_day(value: &YamlValue) -> bool {
  let Some(text) = value.as_str() else { return false };
  is_calendar_day_str(text)
}

pub fn is_calendar_day_str(text: &str) -> bool {
  let bytes = text.as_bytes();
  if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
    return false;
  }
  let (Ok(year), Ok(month), Ok(day)) =
    (text[0..4].parse::<u32>(), text[5..7].parse::<u32>(), text[8..10].parse::<u32>())
  else {
    return false;
  };
  if !bytes[0..4].iter().all(u8::is_ascii_digit)
    || !bytes[5..7].iter().all(u8::is_ascii_digit)
    || !bytes[8..10].iter().all(u8::is_ascii_digit)
  {
    return false;
  }
  if year == 0 || !(1..=12).contains(&month) {
    return false;
  }
  let leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
  let max_day = match month {
    | 1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    | 4 | 6 | 9 | 11 => 30,
    | 2 => {
      if leap {
        29
      } else {
        28
      }
    },
    | _ => 0,
  };
  (1..=max_day).contains(&day)
}

/// Whether `item` carries direct `approved_by` (non-blank string) and `approved_at` (calendar day).
pub fn is_approved_by_human(item: &YamlValue) -> bool {
  item.get("approved_by").is_some_and(YamlValue::is_text) && item.get("approved_at").is_some_and(is_calendar_day)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CaseRecordKind {
  Excluded,
  NotBuilt,
}

/// Mirrors `excluded_approvals.is_valid_case_record(item, kind)`.
pub fn is_valid_case_record(item: &YamlValue, kind: CaseRecordKind) -> bool {
  if !item.is_map() {
    return false;
  }
  if !item.get("name").is_some_and(YamlValue::is_case_name) {
    return false;
  }
  let has_reason = item.get("reason").is_some_and(YamlValue::is_text);
  let has_extra = match kind {
    | CaseRecordKind::Excluded => true,
    | CaseRecordKind::NotBuilt => item.get("alternative").is_some_and(YamlValue::is_text),
  };
  has_reason && has_extra && is_approved_by_human(item)
}

fn is_hex_oid(value: &str) -> bool {
  value.len() == 40 && value.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Parse `tools/pekko-source/pekko-baseline.env` (or `PEKKO_BASELINE_FILE`) into known baseline
/// tags. Returns an empty set if unreadable or malformed, matching `lineage.known_baseline_tags()`.
pub fn known_baseline_tags(repo_root: &Path) -> BTreeSet<String> {
  let path = match env::var("PEKKO_BASELINE_FILE") {
    | Ok(custom) if !custom.is_empty() => Path::new(&custom).to_path_buf(),
    | _ => repo_root.join("tools").join("pekko-source").join("pekko-baseline.env"),
  };
  let Ok(text) = fs::read_to_string(&path) else {
    return BTreeSet::new();
  };
  parse_baseline_tags(&text).unwrap_or_default()
}

fn parse_baseline_tags(text: &str) -> Option<BTreeSet<String>> {
  let mut tag: Option<String> = None;
  let mut commit: Option<String> = None;
  let mut historical_raw = String::new();
  for raw in text.lines() {
    let line = raw.trim();
    if line.is_empty() || line.starts_with('#') {
      continue;
    }
    let (key, value) = line.split_once('=')?;
    match key.trim() {
      | "PEKKO_BASELINE_TAG" => tag = Some(value.trim().to_owned()),
      | "PEKKO_BASELINE_COMMIT" => commit = Some(value.trim().to_owned()),
      | "PEKKO_HISTORICAL_BASELINES" => historical_raw = value.trim().to_owned(),
      | _ => (),
    }
  }
  let tag = tag.filter(|t| !t.is_empty())?;
  let commit = commit.filter(|c| is_hex_oid(c))?;
  let mut tags = BTreeSet::new();
  if commit.is_empty() {
    return None;
  }
  tags.insert(tag.clone());
  for item in historical_raw.split(',').filter(|part| !part.is_empty()) {
    let (old_tag, old_commit) = item.split_once(':')?;
    if old_tag.is_empty() || !is_hex_oid(old_commit) || old_tag == tag {
      return None;
    }
    tags.insert(old_tag.to_owned());
  }
  Some(tags)
}
