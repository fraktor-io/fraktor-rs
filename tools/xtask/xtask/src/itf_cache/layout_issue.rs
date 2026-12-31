// SPDX-License-Identifier: Apache-2.0
//! The messages for a fault of the cache layout (#3889).

use std::fmt;

use itf_cache_domain::{DEFAULT_MANIFEST_DIR_REL, LEGACY_MANIFEST_REL, TRACE_DIR_REL};

/// A file, an entry or a trace that has no place in the cache.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LayoutIssue {
  LegacyManifest,
  NoManifests { dir: String },
  StrayFile { path: String },
  EmptyManifest { path: String },
  ForeignEntry { path: String, stem: String, entry_id: String },
  ForeignTrace { path: String, stem: String, entry_id: String, trace: String },
  DuplicateEntry { path: String, entry_id: String },
  OrphanTrace { trace: String },
}

impl fmt::Display for LayoutIssue {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::LegacyManifest => write!(
        f,
        "[LEGACY_MANIFEST] `{LEGACY_MANIFEST_REL}` must not exist; move its entries to \
         `{DEFAULT_MANIFEST_DIR_REL}/<spec_stem>.json` and delete it"
      ),
      | Self::NoManifests { dir } => write!(f, "[NO_MANIFESTS] `{dir}` holds no `<spec_stem>.json` file"),
      | Self::StrayFile { path } => write!(f, "[STRAY_FILE] `{path}` is not a `<spec_stem>.json` file"),
      | Self::EmptyManifest { path } => write!(f, "[EMPTY_MANIFEST] `{path}` has no entries; delete it"),
      | Self::ForeignEntry { path, stem, entry_id } => {
        write!(f, "[FOREIGN_ENTRY] {entry_id}: `{path}` may hold only entry IDs that start with `{stem}/`")
      },
      | Self::ForeignTrace { path, stem, entry_id, trace } => write!(
        f,
        "[FOREIGN_TRACE] {entry_id}: `{path}` may hold only traces under `{TRACE_DIR_REL}/{stem}/`, got `{trace}`"
      ),
      | Self::DuplicateEntry { path, entry_id } => {
        write!(f, "[DUPLICATE_ENTRY] {entry_id}: `{path}` repeats an entry of another manifest file")
      },
      | Self::OrphanTrace { trace } => write!(f, "[ORPHAN_TRACE] `{trace}` belongs to no manifest entry"),
    }
  }
}
