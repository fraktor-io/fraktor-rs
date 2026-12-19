// SPDX-License-Identifier: Apache-2.0
//! Read the registry once so references can point to later files and across layers.
use std::{collections::BTreeMap, fs, path::Path};

use check_domain::replay_control::{classify, ControlLink};
use serde_json::Value;

/// Replay registrations keyed by the file stem used in `negative_controls`.
pub(super) type Entries = BTreeMap<String, Value>;

/// Read all registrations in path order and propagate directory and file errors.
pub(super) fn load(root: &Path) -> Result<Entries, String> {
  let directory = root.join("mbt-replays");
  let read_error = |err| format!("read {}: {err}", directory.display());
  let mut paths = Vec::new();
  for entry in fs::read_dir(&directory).map_err(read_error)? {
    let path = entry.map_err(read_error)?.path();
    if path.extension().is_some_and(|ext| ext == "json") {
      paths.push(path);
    }
  }
  paths.sort();
  let mut entries = Entries::new();
  for path in paths {
    let id = path.file_stem().and_then(|s| s.to_str()).ok_or_else(|| format!("invalid ID: {}", path.display()))?;
    let name = format!("mbt-replays/{id}.json");
    let text = fs::read_to_string(&path).map_err(|err| format!("read {name}: {err}"))?;
    let entry: Value = serde_json::from_str(&text).map_err(|err| format!("parse {name}: {err}"))?;
    if !entry.is_object() {
      return Err(format!("[DEAD_REGISTRATION] {name}: registry entry must be a JSON object"));
    }
    entries.insert(id.to_owned(), entry);
  }
  Ok(entries)
}

/// Yield each registered negative Rust test for the assertion check.
pub(super) fn negative_tests(entries: &Entries) -> impl Iterator<Item = (String, String, String)> + '_ {
  entries.iter().filter_map(|(id, entry)| {
    let source = entry["source"].as_str()?;
    let test = entry["test"].as_str()?;
    (entry["role"] == "negative" && source.ends_with(".rs"))
      .then(|| (format!("mbt-replays/{id}.json"), source.to_owned(), test.to_owned()))
  })
}

fn problem(entries: &Entries, entry: &Value, reference: Option<&Value>) -> Option<String> {
  let id = reference.and_then(Value::as_str);
  let target = id.and_then(|key| entries.get(key));
  let negative = target.is_some_and(|r| r["role"] == "negative");
  let spec = entry["spec"].as_str().filter(|s| !s.is_empty());
  let same_spec = spec.is_some_and(|s| target.is_some_and(|r| r["spec"] == s));
  let name = || id.map(str::to_owned).unwrap_or_else(|| reference.unwrap_or(&Value::Null).to_string());
  match classify(reference.is_some(), target.is_some(), negative, same_spec) {
    | ControlLink::Valid => None,
    | ControlLink::Missing => Some("`role: positive` requires non-empty `negative_controls`".into()),
    | ControlLink::Unknown => Some(format!("negative control `{}` does not exist", name())),
    | ControlLink::WrongRole => Some(format!("negative control `{}` must have `role: negative`", name())),
    | ControlLink::DifferentSpec => Some(format!("negative control `{}` targets different spec", name())),
  }
}

/// Report each broken link, including failures after the first valid link.
pub(super) fn violations(entries: &Entries) -> Vec<String> {
  let mut errors = Vec::new();
  for (id, entry) in entries {
    if entry["role"] == "negative" {
      continue;
    }
    let controls = entry["negative_controls"].as_array().map(Vec::as_slice).unwrap_or_default();
    let refs = controls.iter().map(Some).chain(controls.is_empty().then_some(None));
    for reference in refs {
      if let Some(reason) = problem(entries, entry, reference) {
        let code = if reference.is_none() { "MISSING_NEGATIVE_CONTROL" } else { "INVALID_NEGATIVE_CONTROL_REF" };
        errors.push(format!("[{code}] mbt-replays/{id}.json: {reason}"));
      }
    }
  }
  errors
}
