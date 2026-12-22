// SPDX-License-Identifier: Apache-2.0
//! Runtime trace evidence JSONL record written by `quint-shim` (#1982).
use std::{fs, path::Path};

use serde_json::Value;

/// One parsed line from a `FRAKTOR_MBT_TRACE_EVIDENCE` JSONL file.
pub(super) struct EvidenceRecord {
  pub(super) spec:      String,
  pub(super) test:      String,
  pub(super) steps:     usize,
  pub(super) exit_code: i32,
  pub(super) mode:      String,
}

/// Reads and validates every non-empty JSONL line in `path`, failing closed on
/// unreadable, empty, malformed, non-zero-exit, or zero-step records.
pub(super) fn load_evidence(path: &Path) -> Result<Vec<EvidenceRecord>, String> {
  let raw = fs::read_to_string(path).map_err(|err| format!("read evidence {}: {err}", path.display()))?;
  let mut records = Vec::new();
  let mut errors = Vec::new();
  for (index, raw_line) in raw.lines().enumerate() {
    let line_no = index + 1;
    let trimmed = raw_line.trim();
    if trimmed.is_empty() {
      continue;
    }
    match parse_record(path, line_no, trimmed) {
      | Ok(record) => {
        validate_record(path, line_no, &record, &mut errors);
        records.push(record);
      },
      | Err(err) => errors.push(err),
    }
  }
  if records.is_empty() && errors.is_empty() {
    return Err(format!("evidence file {} is empty (no trace records)", path.display()));
  }
  if !errors.is_empty() {
    return Err(errors.join("\n"));
  }
  Ok(records)
}

fn parse_record(path: &Path, line_no: usize, line: &str) -> Result<EvidenceRecord, String> {
  let value: Value = serde_json::from_str(line)
    .map_err(|err| format!("{}:{line_no}: malformed JSONL evidence line: {err}", path.display()))?;
  let obj =
    value.as_object().ok_or_else(|| format!("{}:{line_no}: evidence record must be a JSON object", path.display()))?;
  let spec = obj
    .get("spec")
    .and_then(Value::as_str)
    .filter(|s| !s.is_empty())
    .ok_or_else(|| format!("{}:{line_no}: missing non-empty string field `spec`", path.display()))?;
  let test = obj
    .get("test")
    .and_then(Value::as_str)
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .ok_or_else(|| format!("{}:{line_no}: missing non-empty string field `test`", path.display()))?;
  let steps_u64 = obj
    .get("steps")
    .and_then(Value::as_u64)
    .ok_or_else(|| format!("{}:{line_no}: missing non-negative integer field `steps`", path.display()))?;
  let steps = usize::try_from(steps_u64)
    .map_err(|_| format!("{}:{line_no}: `steps` value {steps_u64} out of range", path.display()))?;
  let exit_i64 = obj
    .get("exit_code")
    .and_then(Value::as_i64)
    .ok_or_else(|| format!("{}:{line_no}: missing integer field `exit_code`", path.display()))?;
  let exit_code = i32::try_from(exit_i64)
    .map_err(|_| format!("{}:{line_no}: `exit_code` value {exit_i64} out of range", path.display()))?;
  let mode = obj
    .get("mode")
    .and_then(Value::as_str)
    .filter(|s| !s.is_empty())
    .ok_or_else(|| format!("{}:{line_no}: missing non-empty string field `mode`", path.display()))?;
  Ok(EvidenceRecord { spec: normalize_slashes(spec), test: test.to_owned(), steps, exit_code, mode: mode.to_owned() })
}

fn validate_record(path: &Path, line_no: usize, record: &EvidenceRecord, errors: &mut Vec<String>) {
  if record.mode != "quint-connect" {
    errors.push(format!(
      "{}:{line_no}: unexpected evidence mode `{}` for spec `{}` (expected `quint-connect`)",
      path.display(),
      record.mode,
      record.spec
    ));
  }
  if record.exit_code != 0 {
    errors.push(format!(
      "{}:{line_no}: trace generation for `{}` exited with non-zero code {}",
      path.display(),
      record.spec,
      record.exit_code
    ));
  }
  if record.steps == 0 {
    errors.push(format!(
      "{}:{line_no}: trace generation for `{}` recorded 0 steps (missing or empty ITF trace)",
      path.display(),
      record.spec
    ));
  }
}

pub(super) fn normalize_slashes(raw: &str) -> String {
  let replaced = raw.replace('\\', "/");
  replaced.strip_prefix("./").unwrap_or(&replaced).to_owned()
}
