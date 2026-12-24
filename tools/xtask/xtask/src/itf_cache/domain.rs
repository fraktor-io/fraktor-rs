// SPDX-License-Identifier: Apache-2.0
//! Pure domain schema and dual SHA-256 verification logic for the ITF trace cache (#2879).

use std::{collections::BTreeMap, fmt};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[cfg(test)]
#[path = "domain_test.rs"]
mod tests;

/// Supported schema version of `itf-cache/manifest.json`.
pub(crate) const SCHEMA_VERSION: u32 = 1;

/// Default repository-relative path of the ITF trace cache manifest.
pub(crate) const DEFAULT_MANIFEST_REL: &str = "itf-cache/manifest.json";

/// Domain-separation prefix for deterministic `.qnt` closure hashing.
pub(crate) const CLOSURE_DOMAIN_TAG: &[u8] = b"fraktor-itf-qnt-closure-v1\n";

/// Format tag for multi-trace ITF bundles written by `xtask itf-cache generate`.
pub(crate) const BUNDLE_FORMAT_V1: &str = "fraktor-itf-bundle-v1";

/// How Quint produces traces for a manifest entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum TraceKind {
  /// Simulation traces produced by `quint run --out-itf=...`.
  Run,
  /// Named test traces produced by `quint test --match=... --out-itf=...`.
  Test,
}

/// Top-level manifest binding `.qnt` specs and their transitive imports to cached ITF traces.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Manifest {
  pub(crate) schema_version: u32,
  pub(crate) entries: BTreeMap<String, ManifestEntry>,
}

/// One hash-verified cached ITF trace entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ManifestEntry {
  pub(crate) spec: String,
  pub(crate) trace: String,
  pub(crate) kind: TraceKind,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) main: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) init: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) step: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) test: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) seed: Option<String>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) max_samples: Option<usize>,
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) max_steps: Option<usize>,
  #[serde(default, skip_serializing_if = "is_false")]
  pub(crate) mbt: bool,
  pub(crate) qnt_closure_hash: String,
  pub(crate) itf_json_hash: String,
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

/// Structured verification failure emitted for a manifest entry.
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
}

impl fmt::Display for VerificationIssue {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::InvalidSchemaVersion { found } => {
        write!(f, "[INVALID_MANIFEST] unsupported schema_version `{found}` (expected `{SCHEMA_VERSION}`)")
      },
      | Self::InvalidEntry { entry_id, detail } => {
        write!(f, "[INVALID_ENTRY] {entry_id}: {detail}")
      },
      | Self::MissingQnt { entry_id, spec } => {
        write!(f, "[MISSING_QNT] {entry_id}: spec `{spec}` does not exist")
      },
      | Self::MissingImport { entry_id, from_spec, missing } => {
        write!(f, "[MISSING_IMPORT] {entry_id}: `{from_spec}` imports missing `{missing}`")
      },
      | Self::CyclicImport { entry_id, path } => {
        write!(f, "[CYCLIC_IMPORT] {entry_id}: cyclic `.qnt` import involving `{path}`")
      },
      | Self::UnparseableQnt { entry_id, path, detail } => {
        write!(f, "[UNPARSEABLE_QNT] {entry_id}: `{path}`: {detail}")
      },
      | Self::UnreadableQnt { entry_id, path, detail } => {
        write!(f, "[UNREADABLE_QNT] {entry_id}: `{path}`: {detail}")
      },
      | Self::QntDrift { entry_id, spec, expected, actual } => {
        write!(
          f,
          "[QNT_DRIFT] {entry_id}: `{spec}` qnt_closure_hash mismatch (manifest={expected}, actual={actual}); \
           regenerate with `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- itf-cache generate \
           {entry_id}`"
        )
      },
      | Self::MissingTrace { entry_id, trace } => {
        write!(f, "[MISSING_TRACE] {entry_id}: cached ITF trace `{trace}` does not exist")
      },
      | Self::TraceTamper { entry_id, trace, expected, actual } => {
        write!(
          f,
          "[TRACE_TAMPER] {entry_id}: `{trace}` itf_json_hash mismatch (manifest={expected}, actual={actual}); \
           regenerate with `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- itf-cache generate \
           {entry_id}`"
        )
      },
    }
  }
}

/// Returns true iff `digest` is a 64-character lowercase hexadecimal SHA-256 string.
pub(crate) fn is_valid_sha256_hex(digest: &str) -> bool {
  digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Reject absolute paths, Windows separators, empty segments, and `.` / `..` traversals.
pub(crate) fn is_safe_rel_path(path: &str) -> bool {
  !path.is_empty()
    && !path.starts_with('/')
    && !path.contains('\\')
    && path.split('/').all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

/// Compute lowercase hex SHA-256 over raw bytes.
pub(crate) fn compute_sha256_hex(bytes: &[u8]) -> String {
  let mut hasher = Sha256::new();
  hasher.update(bytes);
  encode_lower_hex(&hasher.finalize())
}

/// Compute deterministic domain-separated SHA-256 over a sorted map of `(repo_rel_path -> raw_bytes)`.
pub(crate) fn compute_qnt_closure_hash(files: &BTreeMap<String, Vec<u8>>) -> String {
  let mut hasher = Sha256::new();
  hasher.update(CLOSURE_DOMAIN_TAG);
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

/// Validate static structural invariants of a manifest entry (paths, kind fields, hash format).
pub(crate) fn validate_entry_schema(
  entry_id: &str,
  entry: &ManifestEntry,
  require_hashes: bool,
) -> Vec<VerificationIssue> {
  let mut issues = Vec::new();
  if entry_id.is_empty() || entry_id.trim() != entry_id {
    issues.push(VerificationIssue::InvalidEntry {
      entry_id: entry_id.to_owned(),
      detail: "entry id must be non-empty without surrounding whitespace".to_owned(),
    });
  }
  if !is_safe_rel_path(&entry.spec) || !entry.spec.ends_with(".qnt") {
    issues.push(VerificationIssue::InvalidEntry {
      entry_id: entry_id.to_owned(),
      detail: format!("`spec` must be a safe repo-relative `.qnt` path, got `{}`", entry.spec),
    });
  }
  if !is_safe_rel_path(&entry.trace) || !entry.trace.ends_with(".json") {
    issues.push(VerificationIssue::InvalidEntry {
      entry_id: entry_id.to_owned(),
      detail: format!("`trace` must be a safe repo-relative `.json` path, got `{}`", entry.trace),
    });
  }
  match entry.kind {
    | TraceKind::Run => {
      if entry.test.is_some() {
        issues.push(VerificationIssue::InvalidEntry {
          entry_id: entry_id.to_owned(),
          detail: "`kind: \"run\"` cannot specify `test`".to_owned(),
        });
      }
    },
    | TraceKind::Test => {
      if entry.test.as_deref().is_none_or(|t| t.trim().is_empty()) {
        issues.push(VerificationIssue::InvalidEntry {
          entry_id: entry_id.to_owned(),
          detail: "`kind: \"test\"` requires a non-empty `test` name".to_owned(),
        });
      }
      if entry.init.is_some() || entry.step.is_some() || entry.max_steps.is_some() {
        issues.push(VerificationIssue::InvalidEntry {
          entry_id: entry_id.to_owned(),
          detail: "`kind: \"test\"` cannot specify `init`, `step`, or `max_steps`".to_owned(),
        });
      }
    },
  }
  if require_hashes {
    if !is_valid_sha256_hex(&entry.qnt_closure_hash) {
      issues.push(VerificationIssue::InvalidEntry {
        entry_id: entry_id.to_owned(),
        detail: format!("`qnt_closure_hash` must be 64 lowercase hex chars, got `{}`", entry.qnt_closure_hash),
      });
    }
    if !is_valid_sha256_hex(&entry.itf_json_hash) {
      issues.push(VerificationIssue::InvalidEntry {
        entry_id: entry_id.to_owned(),
        detail: format!("`itf_json_hash` must be 64 lowercase hex chars, got `{}`", entry.itf_json_hash),
      });
    }
  }
  issues
}

/// Pure dual SHA-256 verification of one manifest entry against its observed files.
pub(crate) fn verify_entry(entry_id: &str, entry: &ManifestEntry, observed: &ObservedEntry) -> Vec<VerificationIssue> {
  let mut issues = validate_entry_schema(entry_id, entry, true);
  if !issues.is_empty() {
    return issues;
  }

  match &observed.qnt_closure {
    | Ok(files) => {
      let actual = compute_qnt_closure_hash(files);
      if actual != entry.qnt_closure_hash {
        issues.push(VerificationIssue::QntDrift {
          entry_id: entry_id.to_owned(),
          spec: entry.spec.clone(),
          expected: entry.qnt_closure_hash.clone(),
          actual,
        });
      }
    },
    | Err(QntClosureError::MissingRoot { spec }) => {
      issues.push(VerificationIssue::MissingQnt { entry_id: entry_id.to_owned(), spec: spec.clone() });
    },
    | Err(QntClosureError::MissingImport { from_spec, missing }) => {
      issues.push(VerificationIssue::MissingImport {
        entry_id: entry_id.to_owned(),
        from_spec: from_spec.clone(),
        missing: missing.clone(),
      });
    },
    | Err(QntClosureError::CyclicImport { path }) => {
      issues.push(VerificationIssue::CyclicImport { entry_id: entry_id.to_owned(), path: path.clone() });
    },
    | Err(QntClosureError::ParseFailed { path, detail }) => {
      issues.push(VerificationIssue::UnparseableQnt {
        entry_id: entry_id.to_owned(),
        path: path.clone(),
        detail: detail.clone(),
      });
    },
    | Err(QntClosureError::Unreadable { path, detail }) => {
      issues.push(VerificationIssue::UnreadableQnt {
        entry_id: entry_id.to_owned(),
        path: path.clone(),
        detail: detail.clone(),
      });
    },
  }

  match &observed.trace_bytes {
    | Some(bytes) => {
      let actual = compute_sha256_hex(bytes);
      if actual != entry.itf_json_hash {
        issues.push(VerificationIssue::TraceTamper {
          entry_id: entry_id.to_owned(),
          trace: entry.trace.clone(),
          expected: entry.itf_json_hash.clone(),
          actual,
        });
      }
    },
    | None => {
      issues.push(VerificationIssue::MissingTrace { entry_id: entry_id.to_owned(), trace: entry.trace.clone() });
    },
  }

  issues
}

/// Pure verification of an entire manifest against pre-collected entry observations.
#[cfg(test)]
pub(crate) fn verify_manifest(
  manifest: &Manifest,
  observations: &BTreeMap<String, ObservedEntry>,
) -> Vec<VerificationIssue> {
  if manifest.schema_version != SCHEMA_VERSION {
    return vec![VerificationIssue::InvalidSchemaVersion { found: manifest.schema_version }];
  }
  let mut issues = Vec::new();
  for (entry_id, entry) in &manifest.entries {
    match observations.get(entry_id) {
      | Some(observed) => issues.extend(verify_entry(entry_id, entry, observed)),
      | None => issues.push(VerificationIssue::InvalidEntry {
        entry_id: entry_id.clone(),
        detail: "missing observation for manifest entry".to_owned(),
      }),
    }
  }
  issues
}
