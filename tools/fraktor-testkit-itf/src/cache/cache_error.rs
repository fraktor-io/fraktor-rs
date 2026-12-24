// SPDX-License-Identifier: Apache-2.0

use std::fmt::{self, Display, Formatter};

/// Errors produced while loading or hash-verifying an ITF trace cache entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CacheError {
  /// The manifest file could not be located or read.
  ManifestIo {
    /// Display path of the manifest.
    path: String,
    /// Underlying IO error text.
    detail: String,
  },
  /// The manifest JSON is malformed or uses an unsupported schema version.
  InvalidManifest {
    /// Diagnostic explanation.
    detail: String,
  },
  /// The requested entry ID does not exist in the manifest.
  UnknownEntry {
    /// Entry identifier requested by the test.
    entry_id: String,
    /// Manifest path searched.
    manifest: String,
  },
  /// The root `.qnt` spec is missing on disk.
  MissingQnt {
    /// Entry identifier.
    entry_id: String,
    /// Repository-relative `.qnt` spec path.
    spec: String,
  },
  /// A transitively imported `.qnt` file is missing on disk.
  MissingImport {
    /// Entry identifier.
    entry_id: String,
    /// Importing `.qnt` path.
    from_spec: String,
    /// Missing imported `.qnt` path.
    missing: String,
  },
  /// A cyclic `.qnt` import was detected.
  CyclicImport {
    /// Entry identifier.
    entry_id: String,
    /// Path participating in the cycle.
    path: String,
  },
  /// A `.qnt` file could not be read or parsed for imports.
  InvalidQnt {
    /// Entry identifier.
    entry_id: String,
    /// Path to the `.qnt` file.
    path: String,
    /// Failure details.
    detail: String,
  },
  /// The live `.qnt` closure hash disagrees with the manifest hash.
  QntDrift {
    /// Entry identifier.
    entry_id: String,
    /// Repository-relative `.qnt` spec path.
    spec: String,
    /// Expected SHA-256 recorded in the manifest.
    expected: String,
    /// Actual SHA-256 computed from disk.
    actual: String,
  },
  /// The cached ITF JSON trace file does not exist on disk.
  MissingTrace {
    /// Entry identifier.
    entry_id: String,
    /// Repository-relative cached ITF trace path.
    trace: String,
  },
  /// The cached ITF JSON file bytes disagree with the manifest hash.
  TraceTamper {
    /// Entry identifier.
    entry_id: String,
    /// Repository-relative cached ITF trace path.
    trace: String,
    /// Expected SHA-256 recorded in the manifest.
    expected: String,
    /// Actual SHA-256 computed from disk.
    actual: String,
  },
}

impl Display for CacheError {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ManifestIo { path, detail } => write!(f, "[MANIFEST_IO] {path}: {detail}"),
      | Self::InvalidManifest { detail } => write!(f, "[INVALID_MANIFEST] {detail}"),
      | Self::UnknownEntry { entry_id, manifest } => {
        write!(f, "[UNKNOWN_ENTRY] `{entry_id}` is not listed in `{manifest}`")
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
      | Self::InvalidQnt { entry_id, path, detail } => {
        write!(f, "[INVALID_QNT] {entry_id}: `{path}`: {detail}")
      },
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
    }
  }
}

impl std::error::Error for CacheError {}
