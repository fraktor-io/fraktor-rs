// SPDX-License-Identifier: Apache-2.0
//! `xtask itf-cache verify` implementation.

use std::{collections::BTreeMap, fs, io, path::Path, time::Instant};

use super::{
  domain::{validate_entry_schema, verify_entry, Manifest, ObservedEntry, VerificationIssue, SCHEMA_VERSION},
  qnt_closure::collect_qnt_closure,
};

/// Load and parse the ITF cache manifest from `manifest_path`.
pub(crate) fn load_manifest(manifest_path: &Path) -> Result<Manifest, String> {
  let raw =
    fs::read_to_string(manifest_path).map_err(|err| format!("read manifest {}: {err}", manifest_path.display()))?;
  let manifest: Manifest =
    serde_json::from_str(&raw).map_err(|err| format!("parse manifest {}: {err}", manifest_path.display()))?;
  if manifest.schema_version != SCHEMA_VERSION {
    return Err(VerificationIssue::InvalidSchemaVersion { found: manifest.schema_version }.to_string());
  }
  Ok(manifest)
}

/// Verify selected entries (or all entries if `selected_entries` is empty) in `manifest_rel`.
pub(crate) fn run_verify(root: &Path, manifest_rel: &str, selected_entries: &[String]) -> Result<(), String> {
  let started = Instant::now();
  let manifest_path = root.join(manifest_rel);
  let manifest = load_manifest(&manifest_path)?;

  let target_ids: Vec<String> = if selected_entries.is_empty() {
    manifest.entries.keys().cloned().collect()
  } else {
    let mut ids = Vec::with_capacity(selected_entries.len());
    for requested in selected_entries {
      if !manifest.entries.contains_key(requested) {
        return Err(format!("[UNKNOWN_ENTRY] `{requested}` is not listed in `{manifest_rel}`"));
      }
      ids.push(requested.clone());
    }
    ids
  };

  // Memoize `.qnt` closure collection per spec path so specs with many entries are read once.
  let mut closure_cache: BTreeMap<String, Result<BTreeMap<String, Vec<u8>>, _>> = BTreeMap::new();
  let mut issues = Vec::new();

  for entry_id in &target_ids {
    let entry = &manifest.entries[entry_id];
    let schema_issues = validate_entry_schema(entry_id, entry, true);
    if !schema_issues.is_empty() {
      issues.extend(schema_issues);
      continue;
    }
    let qnt_closure =
      closure_cache.entry(entry.spec.clone()).or_insert_with(|| collect_qnt_closure(root, &entry.spec)).clone();
    let trace_bytes = match fs::read(root.join(&entry.trace)) {
      | Ok(bytes) => Some(bytes),
      | Err(err) if err.kind() == io::ErrorKind::NotFound => None,
      | Err(err) => {
        return Err(format!("read cached trace `{}` for `{entry_id}`: {err}", entry.trace));
      },
    };
    let observed = ObservedEntry { qnt_closure, trace_bytes };
    issues.extend(verify_entry(entry_id, entry, &observed));
  }

  for issue in &issues {
    eprintln!("{issue}");
  }

  let elapsed_ms = started.elapsed().as_millis();
  if issues.is_empty() {
    println!("itf-cache verify: ok ({} entries verified in {elapsed_ms}ms)", target_ids.len());
    Ok(())
  } else {
    Err(format!("itf-cache verify: {} mismatch(es) across {} checked entries", issues.len(), target_ids.len()))
  }
}
