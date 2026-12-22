// SPDX-License-Identifier: Apache-2.0
//! Loading and validation helpers for `mbt-replays/*.json` and `mbt-replays/frozen-fixtures.lock`.
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::Path,
};

use serde_json::Value;

pub(super) const REPLAYS_DIR: &str = "mbt-replays";
pub(super) const LOCK_REL: &str = "mbt-replays/frozen-fixtures.lock";

/// Approved categories that permit a `mode: "fixture"` registration outside the freeze lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ExceptionKind {
  Simulation,
  CliReplay,
  NegativeControl,
}

impl ExceptionKind {
  pub(super) fn parse(raw: &str) -> Option<Self> {
    match raw {
      | "simulation" => Some(Self::Simulation),
      | "cli-replay" => Some(Self::CliReplay),
      | "negative-control" => Some(Self::NegativeControl),
      | _ => None,
    }
  }

  pub(super) fn as_str(self) -> &'static str {
    match self {
      | Self::Simulation => "simulation",
      | Self::CliReplay => "cli-replay",
      | Self::NegativeControl => "negative-control",
    }
  }
}

/// Validated fixture exception metadata attached to a `mode: "fixture"` registration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ExceptionDecl {
  pub(super) kind: ExceptionKind,
  pub(super) reason: String,
  pub(super) generator: String,
}

/// Normalized policy view of one `mbt-replays/<id>.json` file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ReplayRecord {
  pub(super) path: String,
  pub(super) mode: String,
  pub(super) spec: Option<String>,
  pub(super) test: Option<String>,
  pub(super) generator: Option<String>,
  pub(super) fixture_paths: Vec<String>,
  pub(super) raw_exception_kind: Option<Value>,
  pub(super) raw_exception_reason: Option<Value>,
}

/// Normalize a repository-relative POSIX path by stripping leading `./` segments.
pub(super) fn normalize_rel_path(raw: &str) -> String {
  let mut path = raw.trim();
  while let Some(stripped) = path.strip_prefix("./") {
    path = stripped;
  }
  path.to_owned()
}

/// Reject absolute paths, Windows separators, empty segments, and `.` / `..` traversals.
pub(super) fn is_safe_rel_path(path: &str) -> bool {
  !path.is_empty()
    && !path.starts_with('/')
    && !path.contains('\\')
    && path.split('/').all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

/// Validate one `mbt-replays/<stem>.json` lock entry path.
fn is_valid_registration_path(path: &str) -> bool {
  path
    .strip_prefix("mbt-replays/")
    .and_then(|rest| rest.strip_suffix(".json"))
    .is_some_and(|stem| !stem.is_empty() && !stem.contains('/') && !stem.starts_with('.'))
}

fn collect_fixture_paths(object: &serde_json::Map<String, Value>) -> Vec<String> {
  let mut fixtures = BTreeSet::new();
  if let Some(single) = object.get("fixture").and_then(Value::as_str) {
    let normalized = normalize_rel_path(single);
    if !normalized.is_empty() {
      fixtures.insert(normalized);
    }
  }
  if let Some(many) = object.get("fixtures").and_then(Value::as_array) {
    for item in many {
      if let Some(raw) = item.as_str() {
        let normalized = normalize_rel_path(raw);
        if !normalized.is_empty() {
          fixtures.insert(normalized);
        }
      }
    }
  }
  fixtures.into_iter().collect()
}

/// Parse one JSON object into a normalized `ReplayRecord`.
pub(super) fn parse_replay_value(path: &str, value: &Value) -> Result<ReplayRecord, String> {
  let Some(object) = value.as_object() else {
    return Err(format!("[DEAD_REGISTRATION] {path}: registry entry must be a JSON object"));
  };
  Ok(ReplayRecord {
    path: path.to_owned(),
    mode: object.get("mode").and_then(Value::as_str).unwrap_or_default().to_owned(),
    spec: object.get("spec").and_then(Value::as_str).map(normalize_rel_path),
    test: object.get("test").and_then(Value::as_str).map(str::to_owned),
    generator: object.get("generator").and_then(Value::as_str).map(normalize_rel_path),
    fixture_paths: collect_fixture_paths(object),
    raw_exception_kind: object.get("fixture_exception_kind").cloned(),
    raw_exception_reason: object.get("fixture_exception_reason").cloned(),
  })
}

/// Read all direct `mbt-replays/*.json` registrations in sorted path order.
pub(super) fn load_replays(root: &Path) -> Result<BTreeMap<String, ReplayRecord>, String> {
  let dir = root.join(REPLAYS_DIR);
  let read_err = |err| format!("read {}: {err}", dir.display());
  let mut paths = Vec::new();
  for entry in fs::read_dir(&dir).map_err(read_err)? {
    let path = entry.map_err(read_err)?.path();
    if path.extension().is_some_and(|ext| ext == "json") {
      paths.push(path);
    }
  }
  paths.sort();

  let mut records = BTreeMap::new();
  for file_path in paths {
    let file_name = file_path
      .file_name()
      .and_then(|s| s.to_str())
      .ok_or_else(|| format!("invalid UTF-8 filename: {}", file_path.display()))?;
    let rel = format!("{REPLAYS_DIR}/{file_name}");
    let text = fs::read_to_string(&file_path).map_err(|err| format!("read {rel}: {err}"))?;
    let value: Value = serde_json::from_str(&text).map_err(|err| format!("parse {rel}: {err}"))?;
    records.insert(rel.clone(), parse_replay_value(&rel, &value)?);
  }
  Ok(records)
}

/// Parse `mbt-replays/frozen-fixtures.lock`, enforcing sorted, unique `mbt-replays/<id>.json` lines.
pub(super) fn parse_lock_text(text: &str, label: &str) -> Result<BTreeSet<String>, Vec<String>> {
  let mut entries = BTreeSet::new();
  let mut violations = Vec::new();
  let mut previous: Option<&str> = None;

  for (idx, raw_line) in text.lines().enumerate() {
    let line_no = idx + 1;
    let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
    if line.is_empty() || line != line.trim() {
      violations.push(format!("[INVALID_LOCK] {label}:{line_no}: blank or whitespace-padded line is forbidden"));
      continue;
    }
    if !is_valid_registration_path(line) {
      violations.push(format!("[INVALID_LOCK] {label}:{line_no}: entry `{line}` must match `mbt-replays/<id>.json`"));
      continue;
    }
    if let Some(prev) = previous {
      if line == prev {
        violations.push(format!("[INVALID_LOCK] {label}:{line_no}: duplicate lock entry `{line}`"));
        continue;
      }
      if line < prev {
        violations.push(format!(
          "[INVALID_LOCK] {label}:{line_no}: lock entries must be sorted (`{line}` appears after `{prev}`)"
        ));
      }
    }
    if !entries.insert(line.to_owned()) && previous != Some(line) {
      violations.push(format!("[INVALID_LOCK] {label}:{line_no}: duplicate lock entry `{line}`"));
    }
    previous = Some(line);
  }

  if violations.is_empty() {
    Ok(entries)
  } else {
    Err(violations)
  }
}

fn validate_kind(rec: &ReplayRecord, errors: &mut Vec<String>) -> Option<ExceptionKind> {
  match rec.raw_exception_kind.as_ref().and_then(Value::as_str) {
    | Some(raw) => match ExceptionKind::parse(raw) {
      | Some(parsed) => Some(parsed),
      | None => {
        errors.push(format!(
          "[INVALID_EXCEPTION] {}: `fixture_exception_kind` must be one of `simulation`, `cli-replay`, or \
           `negative-control`, got `{raw}`",
          rec.path
        ));
        None
      },
    },
    | None => {
      errors.push(format!(
        "[INVALID_EXCEPTION] {}: `fixture_exception_kind` must be a string (`simulation`, `cli-replay`, or \
         `negative-control`)",
        rec.path
      ));
      None
    },
  }
}

fn validate_reason(rec: &ReplayRecord, errors: &mut Vec<String>) -> Option<String> {
  match rec.raw_exception_reason.as_ref().and_then(Value::as_str) {
    | Some(raw) if !raw.trim().is_empty() && !raw.contains(['\n', '\r']) => Some(raw.trim().to_owned()),
    | Some(raw) if raw.contains(['\n', '\r']) => {
      errors.push(format!("[INVALID_EXCEPTION] {}: `fixture_exception_reason` must be a single-line string", rec.path));
      None
    },
    | _ => {
      errors.push(format!(
        "[INVALID_EXCEPTION] {}: `fixture_exception_reason` must be a non-empty string explaining why `quint-connect` \
         cannot represent this replay",
        rec.path
      ));
      None
    },
  }
}

fn validate_generator(root: &Path, rec: &ReplayRecord, errors: &mut Vec<String>) -> Option<String> {
  match rec.generator.as_deref() {
    | Some(gen_path) if is_safe_rel_path(gen_path) && root.join(gen_path).is_file() => Some(gen_path.to_owned()),
    | Some(gen_path) if !gen_path.is_empty() => {
      errors.push(format!(
        "[INVALID_EXCEPTION] {}: `generator` `{gen_path}` must point to an existing regeneration script/tool in the \
         repository",
        rec.path
      ));
      None
    },
    | _ => {
      errors.push(format!(
        "[INVALID_EXCEPTION] {}: approved fixture exception requires a non-empty `generator` pointing to an existing \
         regeneration script/tool",
        rec.path
      ));
      None
    },
  }
}

/// Validate `fixture_exception_kind`, `fixture_exception_reason`, and `generator` on one record.
pub(super) fn validate_exception(root: &Path, rec: &ReplayRecord) -> Result<Option<ExceptionDecl>, Vec<String>> {
  let has_any = rec.raw_exception_kind.is_some() || rec.raw_exception_reason.is_some();
  if rec.mode != "fixture" {
    if has_any {
      return Err(vec![format!(
        "[INVALID_EXCEPTION] {}: `fixture_exception_kind` / `fixture_exception_reason` are only valid on `mode: \
         \"fixture\"`",
        rec.path
      )]);
    }
    return Ok(None);
  }
  if !has_any {
    return Ok(None);
  }

  let mut errors = Vec::new();
  let kind = validate_kind(rec, &mut errors);
  let reason = validate_reason(rec, &mut errors);
  let generator = validate_generator(root, rec, &mut errors);
  match (errors.is_empty(), kind, reason, generator) {
    | (true, Some(kind), Some(reason), Some(generator)) => Ok(Some(ExceptionDecl { kind, reason, generator })),
    | _ => Err(errors),
  }
}
