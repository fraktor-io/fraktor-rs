// SPDX-License-Identifier: Apache-2.0
//! Loads `mode: "quint-connect"` registrations from `mbt-replays/*.json` (#1982).
use std::{fs, path::Path};

use serde_json::Value;

use super::evidence_record::normalize_slashes;

/// One `mode: "quint-connect"` registration under `mbt-replays/`.
#[derive(Clone, Debug)]
pub(super) struct ReplayEntry {
  pub(super) id:       String,
  pub(super) spec:     String,
  pub(super) step:     String,
  pub(super) target:   String,
  pub(super) test:     String,
  pub(super) package:  Option<String>,
  pub(super) manifest: Option<String>,
}

impl ReplayEntry {
  pub(super) fn unit_key(&self) -> &str {
    self.package.as_deref().or(self.manifest.as_deref()).unwrap_or("")
  }
}

/// Reads all `mbt-replays/*.json` registrations with `mode == "quint-connect"`,
/// optionally filtered to a single CI job name.
pub(super) fn load_quint_connect_entries(root: &Path, job_filter: Option<&str>) -> Result<Vec<ReplayEntry>, String> {
  let directory = root.join("mbt-replays");
  let read_dir = fs::read_dir(&directory).map_err(|err| format!("read {}: {err}", directory.display()))?;
  let mut paths = Vec::new();
  for entry in read_dir {
    let path = entry.map_err(|err| format!("read {}: {err}", directory.display()))?.path();
    if path.extension().is_some_and(|ext| ext == "json") {
      paths.push(path);
    }
  }
  paths.sort();
  let mut found = Vec::new();
  for path in paths {
    let id = path
      .file_stem()
      .and_then(|s| s.to_str())
      .ok_or_else(|| format!("invalid registration filename: {}", path.display()))?;
    let label = format!("mbt-replays/{id}.json");
    let text = fs::read_to_string(&path).map_err(|err| format!("read {label}: {err}"))?;
    let value: Value = serde_json::from_str(&text).map_err(|err| format!("parse {label}: {err}"))?;
    if !value.is_object() {
      return Err(format!("{label}: registration must be a JSON object"));
    }
    if value["mode"].as_str() != Some("quint-connect") {
      continue;
    }
    let job = required_string(&value, "job", &label)?;
    if job_filter.is_some_and(|expected| job != expected) {
      continue;
    }
    found.push(ReplayEntry {
      id:       id.to_owned(),
      spec:     normalize_slashes(required_string(&value, "spec", &label)?),
      step:     required_string(&value, "step", &label)?.to_owned(),
      target:   required_string(&value, "target", &label)?.to_owned(),
      test:     required_string(&value, "test", &label)?.to_owned(),
      package:  value["package"].as_str().map(str::to_owned),
      manifest: value["manifest"].as_str().map(str::to_owned),
    });
  }
  Ok(found)
}

fn required_string<'a>(value: &'a Value, field: &str, label: &str) -> Result<&'a str, String> {
  value[field]
    .as_str()
    .filter(|s| !s.is_empty())
    .ok_or_else(|| format!("{label}: missing non-empty string field `{field}`"))
}
