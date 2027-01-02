// SPDX-License-Identifier: Apache-2.0
//! Adaptor layer connecting manifest JSON, SHA-256 hashing, ITF trace JSON inspection, and `.qnt`
//! symbol scanning to the proved pure verdicts in `itf-cache-domain` (#2879, #2887).

use std::{
  collections::{BTreeMap, BTreeSet},
  fmt,
};

use itf_cache_domain::{
  closure_verdict, coverage_verdict, entry_verdict, is_mutant_entry_id as domain_is_mutant_entry_id,
  is_safe_rel_path as domain_is_safe_rel_path, is_valid_sha256_hex as domain_is_valid_sha256_hex,
  mutant_divergence_verdict, mutant_edit_list_verdict, mutant_edit_verdict, schema_verdict, ClosureObservation,
  ClosureVerdict, CoverageFacts, CoverageVerdict, EntryVerdict, MutantDivergenceFacts, MutantDivergenceVerdict,
  MutantEditFacts, MutantEditListVerdict, MutantEditVerdict, SchemaFacts, SchemaVerdict, TraceKind as DomainKind,
  TraceStructureFacts, TraceStructureVerdict,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::qnt_imports::{lex_quint, Token};

#[cfg(test)]
#[path = "domain_test.rs"]
mod tests;

/// Supported schema version of `itf-cache/manifests/<spec_stem>.json`.
pub(crate) const SCHEMA_VERSION: u32 = itf_cache_domain::SCHEMA_VERSION;

/// Default repository-relative directory of the ITF trace cache manifests.
pub(crate) const DEFAULT_MANIFEST_DIR_REL: &str = itf_cache_domain::DEFAULT_MANIFEST_DIR_REL;

/// Domain-separation prefix for deterministic `.qnt` closure hashing.
pub(crate) const CLOSURE_DOMAIN_TAG: &[u8] = itf_cache_domain::CLOSURE_DOMAIN_TAG;

/// Format tag for multi-trace ITF bundles written by `xtask itf-cache generate`.
pub(crate) const BUNDLE_FORMAT_V1: &str = itf_cache_domain::BUNDLE_FORMAT_V1;

/// Domain-separation prefix for canonical ITF `states` payload fingerprinting (#2957).
const STATES_FINGERPRINT_DOMAIN_TAG: &[u8] = b"fraktor-itf-states-v1\n";

/// One literal find/replace mutation applied to a staged `.qnt` closure copy during
/// `xtask itf-cache generate`: one of `--mutant-edits` (#2957) or of the `mutant_edits` of a
/// manifest entry (#4205).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MutantEdit {
  /// Non-empty exact substring to locate in the target `.qnt` file.
  pub(crate) find:    String,
  /// Replacement text (must differ from `find`).
  pub(crate) replace: String,
  /// Optional repository-relative `.qnt` path within the spec closure (defaults to `entry.spec`).
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) file:    Option<String>,
}

/// How Quint produces traces for a manifest entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum TraceKind {
  /// Simulation traces produced by `quint run --out-itf=...`.
  Run,
  /// Named test traces produced by `quint test --match=... --out-itf=...`.
  Test,
}

impl TraceKind {
  const fn into_domain(self) -> DomainKind {
    match self {
      | Self::Run => DomainKind::Run,
      | Self::Test => DomainKind::Test,
    }
  }
}

/// Manifest binding `.qnt` specs and their transitive imports to cached ITF traces: one file, or
/// the entries of all files.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Manifest {
  pub(crate) schema_version: u32,
  #[serde(deserialize_with = "super::manifest_dir::distinct_entries")]
  pub(crate) entries:        BTreeMap<String, ManifestEntry>,
}

/// One hash-verified cached ITF trace entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ManifestEntry {
  pub(crate) spec:             String,
  pub(crate) trace:            String,
  pub(crate) kind:             TraceKind,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) main:             Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) init:             Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) step:             Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) test:             Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) seed:             Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) max_samples:      Option<usize>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) max_steps:        Option<usize>,
  #[serde(default, skip_serializing_if = "is_false")]
  pub(crate) mbt:              bool,
  /// What makes the mutant from the `.qnt` files in Git, whose hash is `qnt_closure_hash` (#4205).
  #[serde(default, skip_serializing_if = "Vec::is_empty")]
  pub(crate) mutant_edits:     Vec<MutantEdit>,
  pub(crate) qnt_closure_hash: String,
  pub(crate) itf_json_hash:    String,
}

fn is_false(value: &bool) -> bool {
  !*value
}

/// Error discovered while resolving a `.qnt` file and its transitive imports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum QntClosureError {
  MissingRoot { spec: String },
  MissingImport { from_spec: String, missing: String },
  CyclicImport { path: String },
  ParseFailed { path: String, detail: String },
  Unreadable { path: String, detail: String },
}

/// Observed state of one manifest entry's files on disk (or in memory for unit tests).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ObservedEntry {
  pub(crate) qnt_closure: Result<BTreeMap<String, Vec<u8>>, QntClosureError>,
  pub(crate) trace_bytes: Option<Vec<u8>>,
}

/// Structured verification failure emitted for a manifest entry or 1:1 coverage check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum VerificationIssue {
  InvalidSchemaVersion { found: u32 },
  InvalidEntry { entry_id: String, detail: String },
  MissingQnt { entry_id: String, spec: String },
  MissingImport { entry_id: String, from_spec: String, missing: String },
  CyclicImport { entry_id: String, path: String },
  UnparseableQnt { entry_id: String, path: String, detail: String },
  UnreadableQnt { entry_id: String, path: String, detail: String },
  QntDrift { entry_id: String, spec: String, expected: String, actual: String },
  MissingTrace { entry_id: String, trace: String },
  TraceTamper { entry_id: String, trace: String, expected: String, actual: String },
  InvalidTraceJson { entry_id: String, trace: String, detail: String },
  EmptyTraceStates { entry_id: String, trace: String },
  InvalidTraceMeta { entry_id: String, trace: String, detail: String },
  TraceKindMismatch { entry_id: String, trace: String, detail: String },
  MissingSpecSymbol { entry_id: String, spec: String, symbol: String },
  UnreadableReplays { detail: String },
  NoQuintTargets,
  UncoveredTarget { spec: String },
  OrphanedEntry { entry_id: String, spec: String },
  MutantMatchesBaseline { entry_id: String, baseline_entry_id: String, trace: String },
  UnverifiableBaseline { entry_id: String, baseline_entry_id: String, detail: String },
}

impl fmt::Display for VerificationIssue {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::InvalidSchemaVersion { found } => {
        write!(f, "[INVALID_MANIFEST] unsupported schema_version `{found}` (expected `{SCHEMA_VERSION}`)")
      },
      | Self::InvalidEntry { entry_id, detail } => write!(f, "[INVALID_ENTRY] {entry_id}: {detail}"),
      | Self::MissingQnt { entry_id, spec } => write!(f, "[MISSING_QNT] {entry_id}: spec `{spec}` does not exist"),
      | Self::MissingImport { entry_id, from_spec, missing } => {
        write!(f, "[MISSING_IMPORT] {entry_id}: `{from_spec}` imports missing `{missing}`")
      },
      | Self::CyclicImport { entry_id, path } => {
        write!(f, "[CYCLIC_IMPORT] {entry_id}: cyclic `.qnt` import involving `{path}`")
      },
      | Self::UnparseableQnt { entry_id, path, detail } => {
        write!(f, "[UNPARSEABLE_QNT] {entry_id}: `{path}`: {detail}")
      },
      | Self::UnreadableQnt { entry_id, path, detail } => write!(f, "[UNREADABLE_QNT] {entry_id}: `{path}`: {detail}"),
      | Self::QntDrift { entry_id, spec, expected, actual } => write!(
        f,
        "[QNT_DRIFT] {entry_id}: `{spec}` qnt_closure_hash mismatch (manifest={expected}, actual={actual}); \
         regenerate with `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- itf-cache generate \
         {entry_id}`"
      ),
      | Self::MissingTrace { entry_id, trace } => {
        write!(f, "[MISSING_TRACE] {entry_id}: cached ITF trace `{trace}` does not exist")
      },
      | Self::TraceTamper { entry_id, trace, expected, actual } => write!(
        f,
        "[TRACE_TAMPER] {entry_id}: `{trace}` itf_json_hash mismatch (manifest={expected}, actual={actual}); \
         regenerate with `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- itf-cache generate \
         {entry_id}`"
      ),
      | Self::InvalidTraceJson { entry_id, trace, detail } => {
        write!(f, "[INVALID_TRACE_JSON] {entry_id}: `{trace}` is not a valid ITF JSON document: {detail}")
      },
      | Self::EmptyTraceStates { entry_id, trace } => {
        write!(f, "[EMPTY_TRACE_STATES] {entry_id}: `{trace}` has zero traces or an empty `states` array")
      },
      | Self::InvalidTraceMeta { entry_id, trace, detail } => {
        write!(f, "[INVALID_TRACE_META] {entry_id}: `{trace}` has invalid ITF metadata: {detail}")
      },
      | Self::TraceKindMismatch { entry_id, trace, detail } => {
        write!(f, "[TRACE_KIND_MISMATCH] {entry_id}: `{trace}` disagrees with manifest trace kind: {detail}")
      },
      | Self::MissingSpecSymbol { entry_id, spec, symbol } => {
        write!(f, "[MISSING_SPEC_SYMBOL] {entry_id}: `{spec}` closure does not declare `{symbol}`")
      },
      | Self::UnreadableReplays { detail } => {
        write!(f, "[UNREADABLE_REPLAYS] failed to read `mbt-replays/*.json`: {detail}")
      },
      | Self::NoQuintTargets => {
        write!(f, "[NO_QUINT_TARGETS] zero `job: \"quint\"` registrations found under `mbt-replays/`")
      },
      | Self::UncoveredTarget { spec } => write!(
        f,
        "[UNCOVERED_TARGET] `{spec}` is registered in `mbt-replays/` (`job: \"quint\"`) but missing from \
         `{DEFAULT_MANIFEST_DIR_REL}/`"
      ),
      | Self::OrphanedEntry { entry_id, spec } => {
        write!(
          f,
          "[ORPHANED_ENTRY] `{entry_id}` (`{spec}`) has no matching `job: \"quint\"` registration in `mbt-replays/`"
        )
      },
      | Self::MutantMatchesBaseline { entry_id, baseline_entry_id, trace } => {
        write!(
          f,
          "[MUTANT_MATCHES_BASELINE] {entry_id}: mutant trace `{trace}` matches baseline entry `{baseline_entry_id}` \
           (raw hash or semantic states); regenerate from a mutated spec with `--mutant-spec` or `--mutant-edits`"
        )
      },
      | Self::UnverifiableBaseline { entry_id, baseline_entry_id, detail } => write!(
        f,
        "[UNVERIFIABLE_BASELINE] {entry_id}: cannot compare with baseline entry `{baseline_entry_id}`: {detail}"
      ),
    }
  }
}

/// Returns true iff `entry_id` identifies a mutated-spec negative-control entry (#2957).
pub(crate) fn is_mutant_entry_id(entry_id: &str) -> bool {
  domain_is_mutant_entry_id(entry_id)
}

/// Apply `edits` in order to a cloned copy of `closure`. `mutant_edit_verdict` decides about each
/// edit on the text that the edits before it left, and `mutant_edit_list_verdict` about the whole
/// list (#2957).
pub(crate) fn apply_mutant_edits(
  root_spec: &str,
  closure: &BTreeMap<String, Vec<u8>>,
  edits: &[MutantEdit],
) -> Result<BTreeMap<String, Vec<u8>>, String> {
  let mut mutated = closure.clone();
  for (idx, edit) in edits.iter().enumerate() {
    let target_path = edit.file.as_deref().unwrap_or(root_spec);
    let decoded = mutated.get(target_path).map(|raw| std::str::from_utf8(raw));
    let text = decoded.and_then(Result::ok).unwrap_or_default();
    let match_count = text.matches(&edit.find).count();
    let verdict = mutant_edit_verdict(MutantEditFacts {
      find_is_empty:       edit.find.is_empty(),
      replace_equals_find: edit.find == edit.replace,
      target_path_valid:   is_safe_rel_path(target_path) && target_path.ends_with(".qnt"),
      target_in_closure:   decoded.is_some(),
      target_is_utf8:      matches!(decoded, Some(Ok(_))),
      match_count:         u32::try_from(match_count).unwrap_or(u32::MAX),
    });
    let objection = match verdict {
      | MutantEditVerdict::Apply => {
        let replaced = text.replacen(&edit.find, &edit.replace, 1);
        mutated.insert(target_path.to_owned(), replaced.into_bytes());
        continue;
      },
      | MutantEditVerdict::EmptyFind => "has an empty `find` string".to_owned(),
      | MutantEditVerdict::NoOpReplacement => "is a no-op (`find` equals `replace`)".to_owned(),
      | MutantEditVerdict::InvalidTargetPath => format!("targets unsafe or non-.qnt path `{target_path}`"),
      | MutantEditVerdict::TargetOutsideClosure => {
        format!("targets `{target_path}`, which is not in `{root_spec}` closure")
      },
      | MutantEditVerdict::TargetNotUtf8 => {
        let detail = decoded.and_then(Result::err).map(|err| err.to_string()).unwrap_or_default();
        format!("target `{target_path}` is not valid UTF-8: {detail}")
      },
      | MutantEditVerdict::NoMatch => format!("did not match in `{target_path}`"),
      | MutantEditVerdict::AmbiguousMatch => {
        format!("matched {match_count} times in `{target_path}` (must match exactly once)")
      },
    };
    return Err(format!("mutant edit #{idx} {objection}"));
  }
  match mutant_edit_list_verdict(!edits.is_empty(), mutated != *closure) {
    | MutantEditListVerdict::Accept => Ok(mutated),
    | MutantEditListVerdict::NoEdits => Err("mutant edits list must contain at least one edit".to_owned()),
    | MutantEditListVerdict::ClosureUnchanged => Err(format!(
      "[MUTANT_SPEC_UNCHANGED] applying {} mutant edit(s) left `{root_spec}` closure unchanged",
      edits.len()
    )),
  }
}

fn canonicalize_json_value(value: &Value) -> Value {
  match value {
    | Value::Array(items) => Value::Array(items.iter().map(canonicalize_json_value).collect()),
    | Value::Object(map) => {
      let mut keys: Vec<&String> = map.keys().collect();
      keys.sort();
      let mut sorted = Map::with_capacity(map.len());
      for key in keys {
        if let Some(val) = map.get(key) {
          sorted.insert(key.clone(), canonicalize_json_value(val));
        }
      }
      Value::Object(sorted)
    },
    | primitive => primitive.clone(),
  }
}

/// Compute a deterministic SHA-256 over the canonicalized `states` arrays of an ITF JSON trace or
/// `fraktor-itf-bundle-v1` bundle, ignoring `#meta` timestamps/descriptions (#2957).
///
/// Fails when the document has no states to compare.
pub(crate) fn compute_trace_states_fingerprint(bytes: &[u8]) -> Result<String, String> {
  let parsed: Value = serde_json::from_slice(bytes).map_err(|err| format!("parse ITF JSON: {err}"))?;
  let traces = extract_trace_values(&parsed)?;
  if traces.is_empty() {
    return Err("ITF bundle has zero traces".to_owned());
  }
  let mut state_lists = Vec::with_capacity(traces.len());
  for trace in traces {
    match trace.get("states") {
      | Some(states @ Value::Array(items)) if !items.is_empty() => state_lists.push(canonicalize_json_value(states)),
      | _ => return Err("ITF trace has a missing or empty `states` array".to_owned()),
    }
  }
  let canonical = serde_json::to_vec(&Value::Array(state_lists)).map_err(|err| format!("serialize states: {err}"))?;
  let mut hasher = Sha256::new();
  hasher.update(STATES_FINGERPRINT_DOMAIN_TAG);
  hasher.update(&canonical);
  Ok(encode_lower_hex(&hasher.finalize()))
}

/// Fingerprint the states of a baseline trace after checking its bytes against the `itf_json_hash`
/// that the manifest records for it (#2957).
///
/// An edited or stale file no longer shows the states of the baseline, so a mutant that differs
/// from it proves nothing.
pub(crate) fn compute_baseline_states_fingerprint(bytes: &[u8], itf_json_hash: &str) -> Result<String, String> {
  let actual = compute_sha256_hex(bytes);
  if actual != itf_json_hash {
    return Err(format!("itf_json_hash mismatch (manifest={itf_json_hash}, actual={actual})"));
  }
  compute_trace_states_fingerprint(bytes)
}

/// Guard a mutant negative-control entry against matching any sibling non-mutant baseline entry for
/// the same `spec`, either by raw `itf_json_hash` or by canonical semantic `states` payload
/// (#2957).
///
/// A mutant or sibling trace without a fingerprint is an issue of its own, because divergence is
/// then not shown.
pub(crate) fn check_mutant_baseline_divergence<F>(
  entry_id: &str,
  entry: &ManifestEntry,
  mutant_trace_bytes: &[u8],
  manifest: &Manifest,
  mut sibling_states_fingerprint: F,
) -> Option<VerificationIssue>
where
  F: FnMut(&str, &ManifestEntry) -> Result<String, String>, {
  if !is_mutant_entry_id(entry_id) {
    return None;
  }
  let mut mutant_fp: Option<Result<String, String>> = None;
  for (sibling_id, sibling) in &manifest.entries {
    if sibling_id == entry_id || is_mutant_entry_id(sibling_id) || sibling.spec != entry.spec {
      continue;
    }
    let matches_baseline_trace = if entry.itf_json_hash == sibling.itf_json_hash {
      true
    } else {
      let mutant = match mutant_fp.get_or_insert_with(|| compute_trace_states_fingerprint(mutant_trace_bytes)) {
        | Ok(fingerprint) => fingerprint,
        | Err(detail) => {
          return Some(VerificationIssue::InvalidTraceJson {
            entry_id: entry_id.to_owned(),
            trace:    entry.trace.clone(),
            detail:   detail.clone(),
          });
        },
      };
      match sibling_states_fingerprint(sibling_id, sibling) {
        | Ok(baseline) => *mutant == baseline,
        | Err(detail) => {
          return Some(VerificationIssue::UnverifiableBaseline {
            entry_id: entry_id.to_owned(),
            baseline_entry_id: sibling_id.clone(),
            detail,
          });
        },
      }
    };
    if let Some(issue) = mutant_match_issue(entry_id, entry, sibling_id, matches_baseline_trace) {
      return Some(issue);
    }
  }
  None
}

/// Report mutant entry `entry_id` when its trace matches the baseline entry `baseline_entry_id`.
pub(crate) fn mutant_match_issue(
  entry_id: &str,
  entry: &ManifestEntry,
  baseline_entry_id: &str,
  matches_baseline_trace: bool,
) -> Option<VerificationIssue> {
  let facts = MutantDivergenceFacts { is_mutant_entry: is_mutant_entry_id(entry_id), matches_baseline_trace };
  (mutant_divergence_verdict(facts) == MutantDivergenceVerdict::MatchesBaseline).then(|| {
    VerificationIssue::MutantMatchesBaseline {
      entry_id:          entry_id.to_owned(),
      baseline_entry_id: baseline_entry_id.to_owned(),
      trace:             entry.trace.clone(),
    }
  })
}

/// Returns true iff `digest` is a 64-character lowercase hexadecimal SHA-256 string.
pub(crate) fn is_valid_sha256_hex(digest: &str) -> bool {
  domain_is_valid_sha256_hex(digest)
}

/// Reject absolute paths, Windows separators, empty segments, and `.` / `..` traversals.
pub(crate) fn is_safe_rel_path(path: &str) -> bool {
  domain_is_safe_rel_path(path)
}

/// Compute lowercase hex SHA-256 over raw bytes.
pub(crate) fn compute_sha256_hex(bytes: &[u8]) -> String {
  let mut hasher = Sha256::new();
  hasher.update(bytes);
  encode_lower_hex(&hasher.finalize())
}

/// Compute deterministic domain-separated SHA-256 over a sorted map of `(repo_rel_path ->
/// raw_bytes)`.
pub(crate) fn compute_qnt_closure_hash(files: &BTreeMap<String, Vec<u8>>) -> String {
  compute_framed_hash(CLOSURE_DOMAIN_TAG, files)
}

/// Compute the SHA-256 over `tag` and the length-prefixed paths and contents of `files`.
pub(crate) fn compute_framed_hash(tag: &[u8], files: &BTreeMap<String, Vec<u8>>) -> String {
  let mut hasher = Sha256::new();
  hasher.update(tag);
  hasher.update((files.len() as u64).to_be_bytes());
  for (path, bytes) in files {
    hasher.update((path.len() as u64).to_be_bytes());
    hasher.update(path.as_bytes());
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
  }
  encode_lower_hex(&hasher.finalize())
}

fn encode_lower_hex(digest: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(digest.len() * 2);
  for &byte in digest {
    out.push(HEX[(byte >> 4) as usize] as char);
    out.push(HEX[(byte & 0x0f) as usize] as char);
  }
  out
}

/// Extract pure schema facts from a manifest entry for `itf_cache_domain::schema_verdict`.
pub(crate) fn extract_schema_facts(entry_id: &str, entry: &ManifestEntry) -> SchemaFacts {
  SchemaFacts {
    entry_id_valid:          !entry_id.is_empty() && entry_id.trim() == entry_id,
    spec_path_valid:         is_safe_rel_path(&entry.spec) && entry.spec.ends_with(".qnt"),
    trace_path_valid:        is_safe_rel_path(&entry.trace) && entry.trace.ends_with(".json"),
    kind:                    entry.kind.into_domain(),
    has_test_field:          entry.test.is_some(),
    has_non_empty_test_name: entry.test.as_deref().is_some_and(|t| !t.trim().is_empty()),
    has_run_only_fields:     entry.init.is_some() || entry.step.is_some() || entry.max_steps.is_some(),
    mbt_enabled:             entry.mbt,
    qnt_hash_valid:          is_valid_sha256_hex(&entry.qnt_closure_hash),
    itf_hash_valid:          is_valid_sha256_hex(&entry.itf_json_hash),
  }
}

/// Validate static structural invariants of a manifest entry, backed by
/// `itf_cache_domain::schema_verdict`.
pub(crate) fn validate_entry_schema(
  entry_id: &str,
  entry: &ManifestEntry,
  require_hashes: bool,
) -> Vec<VerificationIssue> {
  let facts = extract_schema_facts(entry_id, entry);
  if schema_verdict(facts, require_hashes) == SchemaVerdict::Valid {
    return Vec::new();
  }
  let mut issues = Vec::new();
  let mut push = |detail: String| {
    issues.push(VerificationIssue::InvalidEntry { entry_id: entry_id.to_owned(), detail });
  };
  if !facts.entry_id_valid {
    push("entry id must be non-empty without surrounding whitespace".to_owned());
  }
  if !facts.spec_path_valid {
    push(format!("`spec` must be a safe repo-relative `.qnt` path, got `{}`", entry.spec));
  }
  if !facts.trace_path_valid {
    push(format!("`trace` must be a safe repo-relative `.json` path, got `{}`", entry.trace));
  }
  match entry.kind {
    | TraceKind::Run if facts.has_test_field => push("`kind: \"run\"` cannot specify `test`".to_owned()),
    | TraceKind::Run => {},
    | TraceKind::Test => {
      if !facts.has_non_empty_test_name {
        push("`kind: \"test\"` requires a non-empty `test` name".to_owned());
      }
      if facts.has_run_only_fields {
        push("`kind: \"test\"` cannot specify `init`, `step`, or `max_steps`".to_owned());
      }
      if facts.mbt_enabled {
        push("`kind: \"test\"` cannot enable `mbt: true`".to_owned());
      }
    },
  }
  if require_hashes {
    if !facts.qnt_hash_valid {
      push(format!("`qnt_closure_hash` must be 64 lowercase hex chars, got `{}`", entry.qnt_closure_hash));
    }
    if !facts.itf_hash_valid {
      push(format!("`itf_json_hash` must be 64 lowercase hex chars, got `{}`", entry.itf_json_hash));
    }
  }
  issues
}

struct ParsedTraceInspection {
  json_valid:           bool,
  json_detail:          String,
  has_non_empty_states: bool,
  meta_valid:           bool,
  meta_detail:          String,
  trace_has_mbt_meta:   bool,
}

impl ParsedTraceInspection {
  fn invalid_json(detail: String) -> Self {
    Self {
      json_valid:           false,
      json_detail:          detail,
      has_non_empty_states: false,
      meta_valid:           false,
      meta_detail:          String::new(),
      trace_has_mbt_meta:   false,
    }
  }

  fn empty_states() -> Self {
    Self {
      json_valid:           true,
      json_detail:          String::new(),
      has_non_empty_states: false,
      meta_valid:           true,
      meta_detail:          String::new(),
      trace_has_mbt_meta:   false,
    }
  }

  fn invalid_meta(detail: String) -> Self {
    Self {
      json_valid:           true,
      json_detail:          String::new(),
      has_non_empty_states: true,
      meta_valid:           false,
      meta_detail:          detail,
      trace_has_mbt_meta:   false,
    }
  }

  fn valid(trace_has_mbt_meta: bool) -> Self {
    Self {
      json_valid: true,
      json_detail: String::new(),
      has_non_empty_states: true,
      meta_valid: true,
      meta_detail: String::new(),
      trace_has_mbt_meta,
    }
  }
}

fn extract_trace_values(parsed: &Value) -> Result<Vec<&Value>, String> {
  let root_obj = parsed.as_object().ok_or_else(|| "top-level ITF payload must be a JSON object".to_owned())?;
  let Some(bundle_traces) = root_obj.get("traces") else {
    return Ok(vec![parsed]);
  };
  if root_obj.get("format").and_then(Value::as_str) != Some(BUNDLE_FORMAT_V1) {
    return Err(format!("bundle must declare `format: \"{BUNDLE_FORMAT_V1}\"`"));
  }
  let arr = bundle_traces.as_array().ok_or_else(|| "bundle `traces` field must be a JSON array".to_owned())?;
  Ok(arr.iter().collect())
}

fn validate_trace_meta(obj: &Map<String, Value>, expected_spec: &str) -> Result<(), String> {
  let meta = obj.get("#meta").and_then(Value::as_object).ok_or_else(|| "missing `#meta` object".to_owned())?;
  if meta.get("format").and_then(Value::as_str) != Some("ITF") {
    return Err("`#meta.format` must equal \"ITF\"".to_owned());
  }
  if let Some(raw_source) = meta.get("source") {
    let source = raw_source.as_str().ok_or_else(|| "`#meta.source` must be a string".to_owned())?;
    if source != expected_spec {
      return Err(format!("`#meta.source` (`{source}`) does not match manifest spec `{expected_spec}`"));
    }
  }
  Ok(())
}

fn inspect_single_trace(trace: &Value, expected_spec: &str) -> Result<bool, ParsedTraceInspection> {
  let obj = trace
    .as_object()
    .ok_or_else(|| ParsedTraceInspection::invalid_json("each trace entry must be a JSON object".to_owned()))?;
  let states = obj.get("states").and_then(Value::as_array).ok_or_else(ParsedTraceInspection::empty_states)?;
  if states.is_empty() || !states.iter().all(Value::is_object) {
    return Err(ParsedTraceInspection::empty_states());
  }
  validate_trace_meta(obj, expected_spec).map_err(ParsedTraceInspection::invalid_meta)?;

  let mut any_state_mbt = false;
  let mut all_states_mbt = true;
  for state in states {
    let has_mbt = state.as_object().is_some_and(|s| s.contains_key("mbt::actionTaken"));
    any_state_mbt |= has_mbt;
    all_states_mbt &= has_mbt;
  }
  if any_state_mbt && !all_states_mbt {
    return Err(ParsedTraceInspection::invalid_meta(
      "trace mixes states with and without `mbt::actionTaken` metadata".to_owned(),
    ));
  }
  Ok(any_state_mbt)
}

fn inspect_trace_json(bytes: &[u8], expected_spec: &str) -> ParsedTraceInspection {
  let parsed: Value = match serde_json::from_slice(bytes) {
    | Ok(v) => v,
    | Err(err) => return ParsedTraceInspection::invalid_json(err.to_string()),
  };
  let traces = match extract_trace_values(&parsed) {
    | Ok(list) => list,
    | Err(detail) => return ParsedTraceInspection::invalid_json(detail),
  };
  if traces.is_empty() {
    return ParsedTraceInspection::empty_states();
  }

  let mut any_mbt_meta = false;
  let mut all_mbt_meta = true;
  for trace in &traces {
    match inspect_single_trace(trace, expected_spec) {
      | Ok(has_mbt) => {
        any_mbt_meta |= has_mbt;
        all_mbt_meta &= has_mbt;
      },
      | Err(failure) => return failure,
    }
  }
  if any_mbt_meta && !all_mbt_meta {
    return ParsedTraceInspection::invalid_meta(
      "bundle mixes traces with and without `mbt::actionTaken` metadata".to_owned(),
    );
  }
  ParsedTraceInspection::valid(any_mbt_meta)
}

fn qnt_declared_symbols(closure: &BTreeMap<String, Vec<u8>>, keyword: &str) -> Vec<String> {
  let mut out = Vec::new();
  for raw in closure.values() {
    let Ok(text) = std::str::from_utf8(raw) else { continue };
    let Some(tokens) = lex_quint(text) else { continue };
    for (idx, pair) in tokens.windows(2).enumerate() {
      let after_qualifier =
        idx > 0 && matches!(tokens.get(idx - 1), Some(Token::Symbol(sym)) if sym == "." || sym == "::");
      if !after_qualifier && matches!(&pair[0], Token::Ident(kw) if kw == keyword) {
        if let Token::Ident(name) = &pair[1] {
          out.push(name.clone());
        }
      }
    }
  }
  out
}

fn qnt_declares_symbol(closure: &BTreeMap<String, Vec<u8>>, keyword: &str, symbol: &str) -> bool {
  qnt_declared_symbols(closure, keyword).iter().any(|name| name == symbol)
}

fn parse_any_action_branches(step: &str) -> Option<Vec<&str>> {
  let trimmed = step.trim();
  let rest = trimmed.strip_prefix("any")?.trim_start();
  let inner = rest.strip_prefix('{')?.strip_suffix('}')?.trim();
  if inner.is_empty() {
    return None;
  }
  let mut branches = Vec::new();
  for part in inner.split(',') {
    let ident = part.trim();
    if ident.is_empty() || !ident.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
      return None;
    }
    branches.push(ident);
  }
  Some(branches)
}

fn matches_run_pattern(pattern: &str, run_name: &str) -> bool {
  if let (Some(open), Some(close)) = (pattern.find('('), pattern.rfind(')')) {
    if open < close {
      let prefix = &pattern[..open];
      let alts = &pattern[open + 1..close];
      let suffix = &pattern[close + 1..];
      if alts.contains('|') {
        return alts.split('|').any(|alt| {
          !alt.is_empty()
            && run_name.len() == prefix.len() + alt.len() + suffix.len()
            && run_name.starts_with(prefix)
            && run_name.ends_with(suffix)
            && &run_name[prefix.len()..prefix.len() + alt.len()] == alt
        });
      }
    }
  }
  if let Some((prefix, suffix)) = pattern.split_once(".*") {
    if !suffix.contains(".*") {
      return run_name.len() >= prefix.len() + suffix.len()
        && run_name.starts_with(prefix)
        && run_name.ends_with(suffix);
    }
  }
  run_name == pattern
}

fn missing_entry_symbol(entry: &ManifestEntry, closure: &BTreeMap<String, Vec<u8>>) -> Option<String> {
  match entry.kind {
    | TraceKind::Run => {
      let init_name = entry.init.as_deref().unwrap_or("init");
      if !qnt_declares_symbol(closure, "action", init_name) {
        return Some(format!("action {init_name}"));
      }
      let step_name = entry.step.as_deref().unwrap_or("step");
      if let Some(branches) = parse_any_action_branches(step_name) {
        for branch in branches {
          if !qnt_declares_symbol(closure, "action", branch) {
            return Some(format!("action {branch}"));
          }
        }
      } else if !qnt_declares_symbol(closure, "action", step_name) {
        return Some(format!("action {step_name}"));
      }
      None
    },
    | TraceKind::Test => {
      let test_name = entry.test.as_deref().unwrap_or("");
      let declared_runs = qnt_declared_symbols(closure, "run");
      if !declared_runs.iter().any(|name| matches_run_pattern(test_name, name)) {
        return Some(format!("run {test_name}"));
      }
      None
    },
  }
}

fn observe_closure(
  entry: &ManifestEntry,
  observed: &ObservedEntry,
) -> (ClosureObservation, Option<String>, Option<String>) {
  match &observed.qnt_closure {
    | Ok(files) => {
      let actual = compute_qnt_closure_hash(files);
      let obs = if actual == entry.qnt_closure_hash {
        ClosureObservation::HashMatches
      } else {
        ClosureObservation::HashMismatch
      };
      (obs, Some(actual), missing_entry_symbol(entry, files))
    },
    | Err(QntClosureError::MissingRoot { .. }) => (ClosureObservation::MissingRoot, None, None),
    | Err(QntClosureError::MissingImport { .. }) => (ClosureObservation::MissingImport, None, None),
    | Err(QntClosureError::CyclicImport { .. }) => (ClosureObservation::CyclicImport, None, None),
    | Err(QntClosureError::ParseFailed { .. }) => (ClosureObservation::ParseFailed, None, None),
    | Err(QntClosureError::Unreadable { .. }) => (ClosureObservation::Unreadable, None, None),
  }
}

fn observe_trace(
  entry: &ManifestEntry,
  observed: &ObservedEntry,
  symbol_present: bool,
) -> (TraceStructureFacts, Option<String>, Option<ParsedTraceInspection>) {
  let Some(bytes) = &observed.trace_bytes else {
    return (
      TraceStructureFacts {
        trace_present:         false,
        hash_matches:          false,
        json_valid:            false,
        has_non_empty_states:  false,
        meta_valid:            false,
        kind:                  entry.kind.into_domain(),
        manifest_mbt:          entry.mbt,
        trace_has_mbt_meta:    false,
        symbol_present_in_qnt: symbol_present,
      },
      None,
      None,
    );
  };
  let actual = compute_sha256_hex(bytes);
  let hash_matches = actual == entry.itf_json_hash;
  let inspection = if hash_matches {
    inspect_trace_json(bytes, &entry.spec)
  } else {
    ParsedTraceInspection::invalid_json(String::new())
  };
  let facts = TraceStructureFacts {
    trace_present: true,
    hash_matches,
    json_valid: inspection.json_valid,
    has_non_empty_states: inspection.has_non_empty_states,
    meta_valid: inspection.meta_valid,
    kind: entry.kind.into_domain(),
    manifest_mbt: entry.mbt,
    trace_has_mbt_meta: inspection.trace_has_mbt_meta,
    symbol_present_in_qnt: symbol_present,
  };
  (facts, Some(actual), Some(inspection))
}

fn push_closure_issue(
  issues: &mut Vec<VerificationIssue>,
  entry_id: &str,
  entry: &ManifestEntry,
  observed: &ObservedEntry,
  closure: ClosureVerdict,
  actual_qnt_hash: Option<String>,
) {
  match closure {
    | ClosureVerdict::Ok => {},
    | ClosureVerdict::QntDrift => issues.push(VerificationIssue::QntDrift {
      entry_id: entry_id.to_owned(),
      spec:     entry.spec.clone(),
      expected: entry.qnt_closure_hash.clone(),
      actual:   actual_qnt_hash.unwrap_or_default(),
    }),
    | ClosureVerdict::MissingQnt => {
      let spec = match &observed.qnt_closure {
        | Err(QntClosureError::MissingRoot { spec }) => spec.clone(),
        | _ => entry.spec.clone(),
      };
      issues.push(VerificationIssue::MissingQnt { entry_id: entry_id.to_owned(), spec });
    },
    | ClosureVerdict::MissingImport => {
      if let Err(QntClosureError::MissingImport { from_spec, missing }) = &observed.qnt_closure {
        issues.push(VerificationIssue::MissingImport {
          entry_id:  entry_id.to_owned(),
          from_spec: from_spec.clone(),
          missing:   missing.clone(),
        });
      }
    },
    | ClosureVerdict::CyclicImport => {
      if let Err(QntClosureError::CyclicImport { path }) = &observed.qnt_closure {
        issues.push(VerificationIssue::CyclicImport { entry_id: entry_id.to_owned(), path: path.clone() });
      }
    },
    | ClosureVerdict::UnparseableQnt => {
      if let Err(QntClosureError::ParseFailed { path, detail }) = &observed.qnt_closure {
        issues.push(VerificationIssue::UnparseableQnt {
          entry_id: entry_id.to_owned(),
          path:     path.clone(),
          detail:   detail.clone(),
        });
      }
    },
    | ClosureVerdict::UnreadableQnt => {
      if let Err(QntClosureError::Unreadable { path, detail }) = &observed.qnt_closure {
        issues.push(VerificationIssue::UnreadableQnt {
          entry_id: entry_id.to_owned(),
          path:     path.clone(),
          detail:   detail.clone(),
        });
      }
    },
  }
}

struct TraceIssueContext<'a> {
  entry_id:       &'a str,
  entry:          &'a ManifestEntry,
  verdict:        TraceStructureVerdict,
  facts:          TraceStructureFacts,
  actual_hash:    Option<String>,
  detail:         Option<ParsedTraceInspection>,
  missing_symbol: Option<String>,
}

fn push_trace_issue(issues: &mut Vec<VerificationIssue>, ctx: TraceIssueContext<'_>) {
  let entry_id = ctx.entry_id;
  let entry = ctx.entry;
  match ctx.verdict {
    | TraceStructureVerdict::Valid => {},
    | TraceStructureVerdict::MissingTrace => {
      issues.push(VerificationIssue::MissingTrace { entry_id: entry_id.to_owned(), trace: entry.trace.clone() });
    },
    | TraceStructureVerdict::TraceTamper => issues.push(VerificationIssue::TraceTamper {
      entry_id: entry_id.to_owned(),
      trace:    entry.trace.clone(),
      expected: entry.itf_json_hash.clone(),
      actual:   ctx.actual_hash.unwrap_or_default(),
    }),
    | TraceStructureVerdict::InvalidTraceJson => issues.push(VerificationIssue::InvalidTraceJson {
      entry_id: entry_id.to_owned(),
      trace:    entry.trace.clone(),
      detail:   ctx.detail.map(|d| d.json_detail).unwrap_or_default(),
    }),
    | TraceStructureVerdict::EmptyTraceStates => {
      issues.push(VerificationIssue::EmptyTraceStates { entry_id: entry_id.to_owned(), trace: entry.trace.clone() });
    },
    | TraceStructureVerdict::InvalidTraceMeta => issues.push(VerificationIssue::InvalidTraceMeta {
      entry_id: entry_id.to_owned(),
      trace:    entry.trace.clone(),
      detail:   ctx.detail.map(|d| d.meta_detail).unwrap_or_default(),
    }),
    | TraceStructureVerdict::TraceKindMismatch => issues.push(VerificationIssue::TraceKindMismatch {
      entry_id: entry_id.to_owned(),
      trace:    entry.trace.clone(),
      detail:   format!(
        "manifest declares kind={:?}, mbt={}, but trace has mbt::actionTaken={}",
        entry.kind, entry.mbt, ctx.facts.trace_has_mbt_meta
      ),
    }),
    | TraceStructureVerdict::MissingSpecSymbol => issues.push(VerificationIssue::MissingSpecSymbol {
      entry_id: entry_id.to_owned(),
      spec:     entry.spec.clone(),
      symbol:   ctx.missing_symbol.unwrap_or_default(),
    }),
  }
}

/// Pure dual SHA-256, ITF structural validity, trace kind, and `.qnt` symbol verification of one
/// manifest entry against its observed files, driven by `itf_cache_domain::entry_verdict`.
pub(crate) fn verify_entry(entry_id: &str, entry: &ManifestEntry, observed: &ObservedEntry) -> Vec<VerificationIssue> {
  let schema_facts = extract_schema_facts(entry_id, entry);
  let schema_issues = validate_entry_schema(entry_id, entry, true);
  if !schema_issues.is_empty() {
    return schema_issues;
  }

  let (closure_obs, actual_qnt_hash, missing_symbol) = observe_closure(entry, observed);
  let (trace_facts, actual_trace_hash, trace_detail) = observe_trace(entry, observed, missing_symbol.is_none());

  let verdict = entry_verdict(schema_facts, closure_obs, trace_facts);
  let mut issues = Vec::new();
  match verdict {
    | EntryVerdict::Pass => {},
    | EntryVerdict::SchemaFailed(_) => issues.extend(validate_entry_schema(entry_id, entry, true)),
    | EntryVerdict::Failed { closure, trace } => {
      debug_assert_eq!(closure, closure_verdict(closure_obs));
      push_closure_issue(&mut issues, entry_id, entry, observed, closure, actual_qnt_hash);
      push_trace_issue(&mut issues, TraceIssueContext {
        entry_id,
        entry,
        verdict: trace,
        facts: trace_facts,
        actual_hash: actual_trace_hash,
        detail: trace_detail,
        missing_symbol,
      });
    },
  }
  issues
}

/// Evaluate fail-closed 1:1 coverage between `mbt-replays/*.json` (`job == "quint"`) specs and
/// `manifest.entries`, using `itf_cache_domain::coverage_verdict`.
pub(crate) fn verify_coverage(
  manifest: &Manifest,
  quint_replay_specs: Result<&BTreeSet<String>, &str>,
  require_full_coverage: bool,
) -> (CoverageFacts, CoverageVerdict, Vec<VerificationIssue>) {
  let (facts, uncovered, orphaned, read_err) = match quint_replay_specs {
    | Ok(required) => {
      let manifest_specs: BTreeSet<&str> = manifest.entries.values().map(|e| e.spec.as_str()).collect();
      let uncovered: Vec<String> =
        required.iter().filter(|spec| !manifest_specs.contains(spec.as_str())).cloned().collect();
      let orphaned: Vec<(String, String)> = manifest
        .entries
        .iter()
        .filter(|(_, entry)| !required.contains(&entry.spec))
        .map(|(id, entry)| (id.clone(), entry.spec.clone()))
        .collect();
      let facts = CoverageFacts {
        replays_readable:  true,
        required_targets:  u32::try_from(required.len()).unwrap_or(u32::MAX),
        uncovered_targets: u32::try_from(uncovered.len()).unwrap_or(u32::MAX),
        orphaned_entries:  u32::try_from(orphaned.len()).unwrap_or(u32::MAX),
      };
      (facts, uncovered, orphaned, None)
    },
    | Err(detail) => (
      CoverageFacts { replays_readable: false, required_targets: 0, uncovered_targets: 0, orphaned_entries: 0 },
      Vec::new(),
      Vec::new(),
      Some(detail.to_owned()),
    ),
  };

  let verdict = coverage_verdict(facts, require_full_coverage);
  let mut issues = Vec::new();
  match verdict {
    | CoverageVerdict::Covered | CoverageVerdict::NotRequired => {},
    | CoverageVerdict::ReplaysUnreadable => issues.push(VerificationIssue::UnreadableReplays {
      detail: read_err.unwrap_or_else(|| "unreadable mbt-replays".to_owned()),
    }),
    | CoverageVerdict::NoQuintTargets => issues.push(VerificationIssue::NoQuintTargets),
    | CoverageVerdict::UncoveredTargets | CoverageVerdict::OrphanedEntries | CoverageVerdict::UncoveredAndOrphaned => {
      for spec in uncovered {
        issues.push(VerificationIssue::UncoveredTarget { spec });
      }
      for (entry_id, spec) in orphaned {
        issues.push(VerificationIssue::OrphanedEntry { entry_id, spec });
      }
    },
  }
  (facts, verdict, issues)
}

/// Pure verification of an entire manifest against pre-collected entry observations.
#[cfg(test)]
pub(crate) fn verify_manifest(
  manifest: &Manifest,
  observations: &BTreeMap<String, ObservedEntry>,
) -> Vec<VerificationIssue> {
  if !itf_cache_domain::validate_schema_version(manifest.schema_version) {
    return vec![VerificationIssue::InvalidSchemaVersion { found: manifest.schema_version }];
  }
  let mut issues = Vec::new();
  for (entry_id, entry) in &manifest.entries {
    match observations.get(entry_id) {
      | Some(observed) => {
        issues.extend(verify_entry(entry_id, entry, observed));
        if is_mutant_entry_id(entry_id) {
          if let Some(bytes) = &observed.trace_bytes {
            if compute_sha256_hex(bytes) == entry.itf_json_hash {
              if let Some(issue) = check_mutant_baseline_divergence(entry_id, entry, bytes, manifest, |sib_id, sib| {
                observations
                  .get(sib_id)
                  .and_then(|obs| obs.trace_bytes.as_deref())
                  .ok_or_else(|| "trace does not exist".to_owned())
                  .and_then(|trace| compute_baseline_states_fingerprint(trace, &sib.itf_json_hash))
              }) {
                issues.push(issue);
              }
            }
          }
        }
      },
      | None => issues.push(VerificationIssue::InvalidEntry {
        entry_id: entry_id.clone(),
        detail:   "missing observation for manifest entry".to_owned(),
      }),
    }
  }
  issues
}
