// SPDX-License-Identifier: Apache-2.0
//! `xtask itf-cache verify` implementation (#2879, #2887).

use std::{
  collections::{BTreeMap, BTreeSet},
  fs, io,
  path::{Path, PathBuf},
  time::Instant,
};

use itf_cache_domain::{manifest_gate_verdict, validate_schema_version, CoverageFacts, ManifestVerdict};
use serde_json::Value;

use super::{
  domain::{
    check_mutant_baseline_divergence, compute_baseline_states_fingerprint, compute_sha256_hex,
    compute_trace_states_fingerprint, is_mutant_entry_id, is_safe_rel_path, validate_entry_schema, verify_coverage,
    verify_entry, Manifest, ManifestEntry, ObservedEntry, VerificationIssue,
  },
  qnt_closure::collect_qnt_closure,
};

/// Options for `xtask itf-cache verify`.
pub(crate) struct VerifyOptions {
  pub(crate) root:                  PathBuf,
  pub(crate) manifest_rel:          String,
  pub(crate) selected_entries:      Vec<String>,
  pub(crate) require_full_coverage: bool,
}

/// Load and parse the ITF cache manifest from `manifest_path`.
pub(crate) fn load_manifest(manifest_path: &Path) -> Result<Manifest, String> {
  let raw =
    fs::read_to_string(manifest_path).map_err(|err| format!("read manifest {}: {err}", manifest_path.display()))?;
  let manifest: Manifest =
    serde_json::from_str(&raw).map_err(|err| format!("parse manifest {}: {err}", manifest_path.display()))?;
  if !validate_schema_version(manifest.schema_version) {
    return Err(VerificationIssue::InvalidSchemaVersion { found: manifest.schema_version }.to_string());
  }
  Ok(manifest)
}

/// Read the cached trace at `trace`, or return `None` when no such file exists.
///
/// Entries that a run did not select are not schema-checked, so the path is checked here before the
/// file is opened.
fn read_trace(root: &Path, trace: &str) -> Result<Option<Vec<u8>>, String> {
  if !is_safe_rel_path(trace) || !trace.ends_with(".json") {
    return Err(format!("`trace` must be a safe repo-relative `.json` path, got `{trace}`"));
  }
  match fs::read(root.join(trace)) {
    | Ok(bytes) => Ok(Some(bytes)),
    | Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
    | Err(err) => Err(format!("read `{trace}`: {err}")),
  }
}

/// Fingerprint the states of the cached trace at `trace`, or return `None` when no such file
/// exists.
pub(crate) fn load_trace_fingerprint(root: &Path, trace: &str) -> Result<Option<String>, String> {
  let bytes = read_trace(root, trace)?;
  bytes.map(|bytes| compute_trace_states_fingerprint(&bytes)).transpose().map_err(|err| format!("`{trace}`: {err}"))
}

/// Fingerprint the trace of a sibling baseline entry. For the divergence guard to hold, the file
/// must exist and match the `itf_json_hash` of the entry.
pub(crate) fn load_baseline_fingerprint(root: &Path, baseline: &ManifestEntry) -> Result<String, String> {
  let trace = &baseline.trace;
  let bytes = read_trace(root, trace)?.ok_or_else(|| format!("`{trace}` does not exist"))?;
  compute_baseline_states_fingerprint(&bytes, &baseline.itf_json_hash).map_err(|err| format!("`{trace}`: {err}"))
}

/// Collect distinct `.qnt` spec paths registered under `mbt-replays/*.json` with `job == "quint"`.
fn load_quint_replay_specs(root: &Path) -> Result<BTreeSet<String>, String> {
  let replays_dir = root.join("mbt-replays");
  let entries = fs::read_dir(&replays_dir).map_err(|err| format!("read {}: {err}", replays_dir.display()))?;
  let mut specs = BTreeSet::new();
  for entry in entries {
    let entry = entry.map_err(|err| format!("read entry in {}: {err}", replays_dir.display()))?;
    let path = entry.path();
    if !path.is_file() || path.extension().and_then(|s| s.to_str()) != Some("json") {
      continue;
    }
    let raw = fs::read_to_string(&path).map_err(|err| format!("read {}: {err}", path.display()))?;
    let parsed: Value = serde_json::from_str(&raw).map_err(|err| format!("parse {}: {err}", path.display()))?;
    if !parsed.is_object() {
      return Err(format!("{} must contain a JSON object", path.display()));
    }
    if parsed.get("job").and_then(Value::as_str) != Some("quint") {
      continue;
    }
    let spec = parsed
      .get("spec")
      .and_then(Value::as_str)
      .filter(|s| !s.trim().is_empty())
      .ok_or_else(|| format!("missing or empty `spec` in {}", path.display()))?;
    specs.insert(spec.to_owned());
  }
  Ok(specs)
}

/// Verify selected entries (or all entries if `selected_entries` is empty) in `manifest_rel`, and
/// optionally enforce fail-closed 1:1 coverage against `mbt-replays/*.json` (`job == "quint"`).
pub(crate) fn run_verify(options: &VerifyOptions) -> Result<(), String> {
  if options.require_full_coverage && !options.selected_entries.is_empty() {
    return Err(
      "`--require-full-coverage` cannot be combined with `--entry` or explicit entry filters (full coverage must \
       verify every manifest entry)"
        .to_owned(),
    );
  }
  let started = Instant::now();
  let manifest_path = options.root.join(&options.manifest_rel);
  let manifest = load_manifest(&manifest_path)?;

  let target_ids: Vec<String> = if options.selected_entries.is_empty() {
    manifest.entries.keys().cloned().collect()
  } else {
    let mut ids = Vec::with_capacity(options.selected_entries.len());
    for requested in &options.selected_entries {
      if !manifest.entries.contains_key(requested) {
        return Err(format!("[UNKNOWN_ENTRY] `{requested}` is not listed in `{}`", options.manifest_rel));
      }
      ids.push(requested.clone());
    }
    ids
  };

  // Memoize `.qnt` closure collection per spec path so specs with many entries are read once.
  let mut closure_cache: BTreeMap<String, Result<BTreeMap<String, Vec<u8>>, _>> = BTreeMap::new();
  let mut baseline_states_cache: BTreeMap<String, Result<String, String>> = BTreeMap::new();
  let mut entry_issues = Vec::new();

  for entry_id in &target_ids {
    let entry = &manifest.entries[entry_id];
    let schema_issues = validate_entry_schema(entry_id, entry, true);
    if !schema_issues.is_empty() {
      entry_issues.extend(schema_issues);
      continue;
    }
    let qnt_closure = closure_cache
      .entry(entry.spec.clone())
      .or_insert_with(|| collect_qnt_closure(&options.root, &entry.spec))
      .clone();
    let trace_bytes = match fs::read(options.root.join(&entry.trace)) {
      | Ok(bytes) => Some(bytes),
      | Err(err) if err.kind() == io::ErrorKind::NotFound => None,
      | Err(err) => {
        return Err(format!("read cached trace `{}` for `{entry_id}`: {err}", entry.trace));
      },
    };
    let observed = ObservedEntry { qnt_closure, trace_bytes };
    entry_issues.extend(verify_entry(entry_id, entry, &observed));

    if is_mutant_entry_id(entry_id) {
      if let Some(bytes) = &observed.trace_bytes {
        if compute_sha256_hex(bytes) == entry.itf_json_hash {
          if let Some(issue) = check_mutant_baseline_divergence(entry_id, entry, bytes, &manifest, |sib_id, sib| {
            baseline_states_cache
              .entry(sib_id.to_owned())
              .or_insert_with(|| load_baseline_fingerprint(&options.root, sib))
              .clone()
          }) {
            entry_issues.push(issue);
          }
        }
      }
    }
  }

  let (coverage_facts, coverage_issues) = if options.require_full_coverage {
    let loaded = load_quint_replay_specs(&options.root);
    let (facts, _verdict, issues) = verify_coverage(&manifest, loaded.as_ref().map_err(String::as_str), true);
    (facts, issues)
  } else {
    (
      CoverageFacts { replays_readable: true, required_targets: 0, uncovered_targets: 0, orphaned_entries: 0 },
      Vec::new(),
    )
  };

  let all_issues: Vec<&VerificationIssue> = entry_issues.iter().chain(coverage_issues.iter()).collect();
  for issue in &all_issues {
    eprintln!("{issue}");
  }

  let gate = manifest_gate_verdict(
    manifest.schema_version,
    u32::try_from(entry_issues.len()).unwrap_or(u32::MAX),
    coverage_facts,
    options.require_full_coverage,
  );

  let elapsed_ms = started.elapsed().as_millis();
  match gate {
    | ManifestVerdict::Pass => {
      if options.require_full_coverage {
        println!(
          "itf-cache verify: ok ({} entries verified, 1:1 coverage {} target(s) in {elapsed_ms}ms)",
          target_ids.len(),
          coverage_facts.required_targets
        );
      } else {
        println!("itf-cache verify: ok ({} entries verified in {elapsed_ms}ms)", target_ids.len());
      }
      Ok(())
    },
    | ManifestVerdict::InvalidSchemaVersion | ManifestVerdict::EntryFailed | ManifestVerdict::CoverageFailed(_) => {
      Err(format!("itf-cache verify: {} issue(s) across {} checked entries", all_issues.len(), target_ids.len()))
    },
  }
}
