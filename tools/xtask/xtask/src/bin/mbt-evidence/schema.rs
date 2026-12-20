// SPDX-License-Identifier: Apache-2.0
//! JSONL evidence schema, registration loader, and race-free directory writer (#1982).

use crate::decision::{normalize_rel_path, ObservedRecord, RegistrationExpectation, RegistrationKey, ScopeKind};
use serde::{Deserialize, Serialize};
use std::{
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
  time::{SystemTime, UNIX_EPOCH},
};

static RECORD_SEQ: AtomicU64 = AtomicU64::new(0);

/// Serialized JSONL line emitted by MBT test harnesses when runtime evidence is enabled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct EvidenceRecord {
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) package: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) manifest: Option<String>,
  pub(crate) target: String,
  pub(crate) test: String,
  pub(crate) spec: String,
  pub(crate) steps_replayed: u64,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) mode: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) role: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RegistrationJson {
  package: Option<String>,
  manifest: Option<String>,
  target: String,
  test: String,
  spec: String,
}

fn build_scope(package: Option<String>, manifest: Option<String>) -> Result<ScopeKind, String> {
  match (package, manifest) {
    | (Some(pkg), None) if !pkg.trim().is_empty() => Ok(ScopeKind::Package(pkg.trim().to_string())),
    | (None, Some(man)) if !man.trim().is_empty() => Ok(ScopeKind::Manifest(normalize_rel_path(&man))),
    | (Some(_), Some(_)) => Err("exactly one of `package` or `manifest` must be set, found both".to_string()),
    | _ => Err("expected non-empty `package` or `manifest`".to_string()),
  }
}

fn validate_non_empty(field: &str, value: &str) -> Result<String, String> {
  let trimmed = value.trim();
  if trimmed.is_empty() {
    return Err(format!("field `{field}` must be non-empty"));
  }
  Ok(trimmed.to_string())
}

/// Loads one `mbt-replays/<id>.json` file relative to `root` (or absolute).
pub(crate) fn load_registration(root: &Path, path: &Path) -> Result<RegistrationExpectation, String> {
  let resolved = if path.is_absolute() { path.to_path_buf() } else { root.join(path) };
  let raw = fs::read_to_string(&resolved).map_err(|err| format!("{}: {err}", resolved.display()))?;
  let parsed: RegistrationJson =
    serde_json::from_str(&raw).map_err(|err| format!("{}: invalid registration JSON: {err}", resolved.display()))?;

  let id = resolved
    .file_stem()
    .and_then(|stem| stem.to_str())
    .filter(|stem| !stem.is_empty())
    .ok_or_else(|| format!("{}: missing registration file stem", resolved.display()))?
    .to_string();

  let scope = build_scope(parsed.package, parsed.manifest).map_err(|err| format!("{}: {err}", resolved.display()))?;
  let target = validate_non_empty("target", &parsed.target).map_err(|err| format!("{}: {err}", resolved.display()))?;
  let test = validate_non_empty("test", &parsed.test).map_err(|err| format!("{}: {err}", resolved.display()))?;
  let spec = normalize_rel_path(
    &validate_non_empty("spec", &parsed.spec).map_err(|err| format!("{}: {err}", resolved.display()))?,
  );

  Ok(RegistrationExpectation { id, key: RegistrationKey { scope, target, test }, expected_spec: spec })
}

fn parse_jsonl_file(path: &Path, records: &mut Vec<ObservedRecord>, malformed: &mut Vec<String>) -> Result<(), String> {
  let raw = fs::read_to_string(path).map_err(|err| format!("{}: {err}", path.display()))?;
  for (idx, line) in raw.lines().enumerate() {
    let trimmed = line.trim();
    if trimmed.is_empty() {
      continue;
    }
    let line_no = idx + 1;
    let parsed: EvidenceRecord = match serde_json::from_str(trimmed) {
      | Ok(record) => record,
      | Err(err) => {
        malformed.push(format!("{}:{line_no}: invalid JSONL record: {err}", path.display()));
        continue;
      },
    };
    let scope = match build_scope(parsed.package, parsed.manifest) {
      | Ok(scope) => scope,
      | Err(err) => {
        malformed.push(format!("{}:{line_no}: {err}", path.display()));
        continue;
      },
    };
    let target = match validate_non_empty("target", &parsed.target) {
      | Ok(v) => v,
      | Err(err) => {
        malformed.push(format!("{}:{line_no}: {err}", path.display()));
        continue;
      },
    };
    let test = match validate_non_empty("test", &parsed.test) {
      | Ok(v) => v,
      | Err(err) => {
        malformed.push(format!("{}:{line_no}: {err}", path.display()));
        continue;
      },
    };
    let spec = match validate_non_empty("spec", &parsed.spec) {
      | Ok(v) => normalize_rel_path(&v),
      | Err(err) => {
        malformed.push(format!("{}:{line_no}: {err}", path.display()));
        continue;
      },
    };
    records.push(ObservedRecord {
      key: RegistrationKey { scope, target, test },
      spec,
      steps_replayed: parsed.steps_replayed,
      mode: parsed.mode,
      role: parsed.role,
    });
  }
  Ok(())
}

/// Loads all JSONL evidence records from a single file or a directory of `*.jsonl` files.
pub(crate) fn load_evidence(path: &Path) -> Result<(Vec<ObservedRecord>, Vec<String>), String> {
  if !path.exists() {
    return Err(format!("evidence path does not exist: {}", path.display()));
  }
  let mut records = Vec::new();
  let mut malformed = Vec::new();
  if path.is_dir() {
    let mut files = Vec::new();
    let entries = fs::read_dir(path).map_err(|err| format!("{}: {err}", path.display()))?;
    for entry in entries {
      let entry = entry.map_err(|err| format!("{}: {err}", path.display()))?;
      let file_path = entry.path();
      if file_path.is_file() && file_path.extension().and_then(|ext| ext.to_str()) == Some("jsonl") {
        files.push(file_path);
      }
    }
    files.sort();
    for file in files {
      parse_jsonl_file(&file, &mut records, &mut malformed)?;
    }
  } else {
    parse_jsonl_file(path, &mut records, &mut malformed)?;
  }
  Ok((records, malformed))
}

fn is_directory_destination(dest: &Path) -> bool {
  if dest.is_dir() {
    return true;
  }
  if dest.is_file() {
    return false;
  }
  dest.extension().and_then(|ext| ext.to_str()) != Some("jsonl")
}

/// Writes one JSONL record either to a unique file inside a directory or by appending to a `.jsonl` file.
pub(crate) fn write_evidence_record(dest: &Path, record: &EvidenceRecord) -> Result<PathBuf, String> {
  let line = serde_json::to_string(record).map_err(|err| format!("failed to serialize record: {err}"))?;
  if is_directory_destination(dest) {
    fs::create_dir_all(dest).map_err(|err| format!("{}: {err}", dest.display()))?;
    let pid = process::id();
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos());
    for _ in 0..64 {
      let seq = RECORD_SEQ.fetch_add(1, Ordering::Relaxed);
      let file_path = dest.join(format!("evidence-{pid}-{nanos}-{seq}.jsonl"));
      match OpenOptions::new().write(true).create_new(true).open(&file_path) {
        | Ok(mut file) => {
          writeln!(file, "{line}").map_err(|err| format!("{}: {err}", file_path.display()))?;
          return Ok(file_path);
        },
        | Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
        | Err(err) => return Err(format!("{}: {err}", file_path.display())),
      }
    }
    return Err(format!("{}: could not allocate unique evidence file name", dest.display()));
  }

  if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
    fs::create_dir_all(parent).map_err(|err| format!("{}: {err}", parent.display()))?;
  }
  let mut file =
    OpenOptions::new().create(true).append(true).open(dest).map_err(|err| format!("{}: {err}", dest.display()))?;
  writeln!(file, "{line}").map_err(|err| format!("{}: {err}", dest.display()))?;
  Ok(dest.to_path_buf())
}
