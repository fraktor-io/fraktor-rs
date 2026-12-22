// SPDX-License-Identifier: Apache-2.0
//! Memoized evidence verification with single-pass batched `xtask trace-read` execution (#1909).
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
};

use public_api_coverage_domain::{
  batched_ref_verdict, combine_outcomes, plan_replay_registration, AxisVerdict, BatchStepAction, ReplayOutcome,
};
use serde_json::Value;

use crate::{
  trace_read::{self, TraceRead},
  workspace_crates::WorkspaceCrate,
};

use super::{
  lean_scan::{fnmatch_case, load_lean_patterns, read_lean_proofs, LeanProofs, TARGETS_DIR},
  ledger::{Profile, LEDGER, PROFILES},
  mbt_check::{
    check_layer_crate, check_mbt_source_quality, check_negative_controls, check_replay_files_exist,
    check_required_schema, CachedSourceQuality, ReplayEntry,
  },
  quint_scan::{extract_qnt_symbols, load_quint_specs},
  rust_scan::{checks_each_case, rust_functions, validate_test_exists, FunctionMap, PBT_SHAPES},
};

struct EvidenceCache<'a> {
  root: &'a Path,
  product_crates: &'a [WorkspaceCrate],
  quint_specs: Option<Result<BTreeSet<String>, String>>,
  lean_patterns: Option<Result<Vec<String>, String>>,
  qnt_symbols: BTreeMap<String, BTreeSet<String>>,
  rust_fns: BTreeMap<String, FunctionMap>,
  lean_proofs: BTreeMap<String, LeanProofs>,
  replays: BTreeMap<String, ReplayEntry>,
  raw_sources: BTreeMap<String, String>,
  source_quality: BTreeMap<String, CachedSourceQuality>,
}

#[derive(Debug, Default)]
pub(super) struct BatchStats {
  pub(super) evaluated: usize,
  pub(super) reused: usize,
}

struct PendingMbtCheck {
  profile: String,
  reference: String,
  positive_path: String,
  control_paths: Vec<String>,
}

fn is_replay_id(text: &str) -> bool {
  let bytes = text.as_bytes();
  !bytes.is_empty()
    && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
    && bytes.iter().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(*b, b'_' | b'-'))
}

fn is_decl_name(text: &str) -> bool {
  let bytes = text.as_bytes();
  !bytes.is_empty()
    && (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
    && bytes.iter().all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'_' | b'\'' | b'.'))
}

fn normalize_posix_exact(relative: &str) -> bool {
  if relative.is_empty() || relative.starts_with('/') || relative.ends_with('/') || relative.contains('\\') {
    return false;
  }
  relative.split('/').all(|seg| !seg.is_empty() && seg != "." && seg != "..")
}

impl<'a> EvidenceCache<'a> {
  fn new(root: &'a Path, product_crates: &'a [WorkspaceCrate]) -> Self {
    Self {
      root,
      product_crates,
      quint_specs: None,
      lean_patterns: None,
      qnt_symbols: BTreeMap::new(),
      rust_fns: BTreeMap::new(),
      lean_proofs: BTreeMap::new(),
      replays: BTreeMap::new(),
      raw_sources: BTreeMap::new(),
      source_quality: BTreeMap::new(),
    }
  }

  fn file(&self, relative: &str, suffix: &str, directories: &[&str]) -> Result<PathBuf, String> {
    if !normalize_posix_exact(relative)
      || !relative.ends_with(suffix)
      || !directories.iter().any(|dir| relative.starts_with(dir))
    {
      return Err(format!("invalid {suffix} path `{relative}`"));
    }
    let full = self.root.join(relative);
    let canonical_root = self.root.canonicalize().map_err(|e| e.to_string())?;
    let inside = full.canonicalize().ok().is_some_and(|p| p.starts_with(&canonical_root));
    if !inside || !full.is_file() {
      return Err(format!("file does not exist inside the repository: `{relative}`"));
    }
    Ok(full)
  }

  fn quint_specs(&mut self) -> Result<&BTreeSet<String>, String> {
    match self.quint_specs.get_or_insert_with(|| load_quint_specs(self.root)) {
      | Ok(specs) => Ok(specs),
      | Err(e) => Err(e.clone()),
    }
  }

  fn lean_patterns(&mut self) -> Result<&[String], String> {
    match self.lean_patterns.get_or_insert_with(|| load_lean_patterns(self.root)) {
      | Ok(patterns) => Ok(patterns.as_slice()),
      | Err(e) => Err(e.clone()),
    }
  }

  fn load_replay(&mut self, replay_id: &str) -> Result<ReplayEntry, String> {
    if !is_replay_id(replay_id) {
      return Err(format!("expected an ID from mbt-replays/, got `{replay_id}`"));
    }
    if let Some(entry) = self.replays.get(replay_id) {
      return Ok(entry.clone());
    }
    let path = format!("mbt-replays/{replay_id}.json");
    let full = self.file(&path, ".json", &["mbt-replays/"])?;
    let text = fs::read_to_string(&full).map_err(|e| format!("{}: {e}", full.display()))?;
    let parsed: Value = serde_json::from_str(&text).map_err(|e| format!("{}: {e}", full.display()))?;
    let Some(map) = parsed.as_object() else {
      return Err(format!("{}: expected a JSON object", full.display()));
    };
    let entry = ReplayEntry { path, data: map.clone() };
    self.replays.insert(replay_id.to_owned(), entry.clone());
    Ok(entry)
  }

  fn check_non_mbt(&mut self, axis: &str, reference: &str) -> Result<(), String> {
    let Some((relative, name)) = reference.split_once('#') else {
      return Err("use a file path followed by # and a declaration name".into());
    };
    if !is_decl_name(name) {
      return Err("use a file path followed by # and a declaration name".into());
    }
    match axis {
      | "quint" => {
        let full = self.file(relative, ".qnt", &["crates/", "tools/"])?;
        if !self.qnt_symbols.contains_key(relative) {
          let syms = extract_qnt_symbols(&full)?;
          self.qnt_symbols.insert(relative.to_owned(), syms);
        }
        if !self.qnt_symbols[relative].contains(name) {
          return Err(format!("Quint declaration `{name}` not found in `{relative}`"));
        }
        if !self.quint_specs()?.contains(relative) {
          return Err(format!("`{relative}` is missing from quint-verify/"));
        }
        Ok(())
      },
      | "pbt" => {
        let full = self.file(relative, ".rs", &["crates/", "tools/"])?;
        if !self.rust_fns.contains_key(relative) {
          let text = fs::read_to_string(&full).map_err(|e| format!("{}: {e}", full.display()))?;
          self.rust_fns.insert(relative.to_owned(), rust_functions(&text));
        }
        let functions = &self.rust_fns[relative];
        validate_test_exists(functions, name, relative)?;
        if !checks_each_case(functions, name) {
          return Err(format!("`{reference}` must iterate and check property cases ({PBT_SHAPES})"));
        }
        Ok(())
      },
      | "lean" => {
        let full = self.file(relative, ".lean", &["tools/lean/"])?;
        if !self.lean_proofs.contains_key(relative) {
          let proofs = read_lean_proofs(&full)?;
          self.lean_proofs.insert(relative.to_owned(), proofs);
        }
        let proofs = &self.lean_proofs[relative];
        if !proofs.theorems.contains(name) {
          return Err(format!("completed theorem or lemma `{name}` not found in `{relative}`"));
        }
        if !proofs.forbidden.is_empty() {
          return Err(format!("`{relative}` contains {}", proofs.forbidden.join(", ")));
        }
        let patterns = self.lean_patterns()?;
        if !patterns.iter().any(|pat| fnmatch_case(relative, pat)) {
          return Err(format!("`{relative}` is in no lean_paths of {TARGETS_DIR}/<Name>.json"));
        }
        Ok(())
      },
      | other => Err(format!("unknown axis `{other}`")),
    }
  }

  fn prepare_mbt(&mut self, profile: &str, replay_id: &str) -> Result<PendingMbtCheck, String> {
    let positive = self.load_replay(replay_id)?;
    if positive.data.get("role").and_then(Value::as_str) != Some("positive") {
      return Err(format!("{}: an MBT reference requires role: positive", positive.path));
    }
    let mut replays_by_id = BTreeMap::new();
    replays_by_id.insert(replay_id.to_owned(), positive.clone());
    let mut ordered_replays = vec![positive.clone()];
    let mut seen_ids = BTreeSet::from([replay_id.to_owned()]);
    let mut control_paths = Vec::new();
    if let Some(controls) = positive.data.get("negative_controls").and_then(Value::as_array) {
      for control in controls {
        if let Some(id) = control.as_str() {
          let entry = self.load_replay(id)?;
          if seen_ids.insert(id.to_owned()) {
            control_paths.push(entry.path.clone());
            ordered_replays.push(entry.clone());
          }
          replays_by_id.insert(id.to_owned(), entry);
        }
      }
    }
    let mut violations = Vec::new();
    check_negative_controls(&positive, &replays_by_id, &mut violations);
    for entry in &ordered_replays {
      check_required_schema(entry, &mut violations);
      check_layer_crate(entry, &mut violations);
      check_replay_files_exist(entry, self.root, &mut self.raw_sources, &mut violations);
    }
    check_mbt_source_quality(
      self.root,
      self.product_crates,
      &ordered_replays,
      &mut self.source_quality,
      &mut violations,
    );
    if !violations.is_empty() {
      let msg =
        violations.iter().map(|v| format!("{}: {}: {}", v.path, v.code, v.detail)).collect::<Vec<_>>().join("\n");
      return Err(msg);
    }
    Ok(PendingMbtCheck {
      profile: profile.to_owned(),
      reference: replay_id.to_owned(),
      positive_path: positive.path,
      control_paths,
    })
  }
}

pub(super) fn check_evidence(
  root: &Path,
  product_crates: &[WorkspaceCrate],
  rows: &BTreeMap<String, (usize, String)>,
  profiles: &BTreeMap<String, Profile>,
  errors: &mut Vec<String>,
) -> BatchStats {
  let used: BTreeSet<&str> = rows.values().map(|(_, p)| p.as_str()).collect();
  for name in profiles.keys() {
    if !used.contains(name.as_str()) {
      errors.push(format!("[UNUSED_PROFILE] {PROFILES}: remove profile `{name}` or link it from {LEDGER}."));
    }
  }

  let mut cache = EvidenceCache::new(root, product_crates);
  let mut pending_mbt: Vec<(usize, PendingMbtCheck)> = Vec::new();
  let mut ordered_errors: Vec<(usize, String)> = Vec::new();
  let mut scheduled = BTreeSet::new();
  let mut batch_paths = Vec::new();
  let mut stats = BatchStats::default();
  let mut seq = 0usize;

  for (name, profile) in profiles {
    if !used.contains(name.as_str()) {
      continue;
    }
    for (axis, refs) in &profile.axes {
      for reference in refs {
        let slot = seq;
        seq += 1;
        if axis == "mbt" {
          match cache.prepare_mbt(name, reference) {
            | Ok(pending) => {
              let mut enqueue = |path: &str| {
                let action = plan_replay_registration(scheduled.contains(path));
                if action == BatchStepAction::Enqueue {
                  scheduled.insert(path.to_owned());
                  batch_paths.push(path.to_owned());
                } else {
                  stats.reused += 1;
                }
              };
              enqueue(&pending.positive_path);
              for ctrl in &pending.control_paths {
                enqueue(ctrl);
              }
              pending_mbt.push((slot, pending));
            },
            | Err(error) => {
              ordered_errors.push((slot, format!("[BROKEN_EVIDENCE] {PROFILES}: {name}: mbt `{reference}`: {error}")));
            },
          }
        } else if let Err(error) = cache.check_non_mbt(axis, reference) {
          ordered_errors.push((slot, format!("[BROKEN_EVIDENCE] {PROFILES}: {name}: {axis} `{reference}`: {error}")));
        }
      }
    }
  }

  if !batch_paths.is_empty() {
    match trace_read::decide(root, &batch_paths) {
      | Ok(decisions) => {
        stats.evaluated = decisions.len();
        let by_path: BTreeMap<String, TraceRead> = decisions.into_iter().collect();
        for (slot, pending) in pending_mbt {
          let mut failures = Vec::new();
          let pos_outcome = match by_path.get(&pending.positive_path) {
            | Some(TraceRead::Reads) => ReplayOutcome::Passed,
            | Some(TraceRead::NotRead(reason)) => {
              failures.push(format!("{}: {reason}", pending.positive_path));
              ReplayOutcome::Failed
            },
            | None => {
              failures.push(format!("{}: missing trace-read decision", pending.positive_path));
              ReplayOutcome::Failed
            },
          };
          let mut ctrl_outcome = ReplayOutcome::Passed;
          for ctrl_path in &pending.control_paths {
            let outcome = match by_path.get(ctrl_path) {
              | Some(TraceRead::Reads) => ReplayOutcome::Passed,
              | Some(TraceRead::NotRead(reason)) => {
                failures.push(format!("{ctrl_path}: {reason}"));
                ReplayOutcome::Failed
              },
              | None => {
                failures.push(format!("{ctrl_path}: missing trace-read decision"));
                ReplayOutcome::Failed
              },
            };
            ctrl_outcome = combine_outcomes(ctrl_outcome, outcome);
          }
          if batched_ref_verdict(true, pos_outcome, ctrl_outcome) == AxisVerdict::BrokenEvidence {
            ordered_errors.push((
              slot,
              format!(
                "[BROKEN_EVIDENCE] {PROFILES}: {}: mbt `{}`: {}",
                pending.profile,
                pending.reference,
                failures.join("\n")
              ),
            ));
          }
        }
      },
      | Err(error) => {
        stats.evaluated = batch_paths.len();
        for (slot, pending) in pending_mbt {
          ordered_errors.push((
            slot,
            format!("[BROKEN_EVIDENCE] {PROFILES}: {}: mbt `{}`: {error}", pending.profile, pending.reference),
          ));
        }
      },
    }
  }

  ordered_errors.sort_by_key(|(slot, _)| *slot);
  errors.extend(ordered_errors.into_iter().map(|(_, msg)| msg));
  stats
}
