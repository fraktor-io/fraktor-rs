// SPDX-License-Identifier: Apache-2.0
//! Which entries a manifest file may hold, and which files may lie in the cache (#3889).

use crate::{matches_at, SEPARATOR};

#[cfg(test)]
#[path = "layout_test.rs"]
mod tests;

/// Whether the manifest of one spec stem may hold an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlacementVerdict {
  /// The entry ID and the trace path both belong to the stem.
  Owned,
  /// The entry ID does not start with `<spec_stem>/`.
  ForeignEntry,
  /// The trace path does not start with `itf-cache/traces/<spec_stem>/`.
  ForeignTrace,
}

/// How often each fault of the cache layout occurs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LayoutFacts {
  /// `itf-cache/manifest.json`, the single manifest of all specs, exists.
  pub legacy_manifest_present: bool,
  /// Files named `<spec_stem>.json` in the manifest directory.
  pub manifest_files:          u32,
  /// Anything else in the manifest directory.
  pub stray_files:             u32,
  /// Manifest files without an entry.
  pub empty_manifests:         u32,
  /// Entries whose ID or trace belongs to another spec stem.
  pub foreign_entries:         u32,
  /// Entry IDs that a second manifest file holds as well.
  pub duplicate_entries:       u32,
  /// Files in the trace directory that no entry names.
  pub orphan_traces:           u32,
}

/// Verdict on the cache layout. The first fault in this order wins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LayoutVerdict {
  /// Every manifest file is owned by its spec stem, and every trace file by an entry.
  Valid,
  /// The single manifest of all specs is back.
  LegacyManifest,
  /// The manifest directory holds something else than `<spec_stem>.json` files.
  StrayFiles,
  /// The manifest directory holds no manifest file.
  NoManifests,
  /// A manifest file has no entry.
  EmptyManifests,
  /// An entry sits in the manifest file of another spec stem, or names a trace of one.
  ForeignEntries,
  /// Two manifest files hold the same entry ID.
  DuplicateEntries,
  /// A trace file has no entry.
  OrphanTraces,
}

const TRACE_ROOT: &[u8] = b"itf-cache/traces/";

/// Evaluates whether the manifest file of `stem` owns the entry `entry_id` with the trace path
/// `trace`.
///
/// A stem without `/` is the owner of an entry ID in at most one manifest file, so two files can
/// share an entry ID only when one of them is not its owner.
pub fn placement_verdict(stem: &[u8], entry_id: &[u8], trace: &[u8]) -> PlacementVerdict {
  if !is_directory_at(entry_id, 0, stem) {
    return PlacementVerdict::ForeignEntry;
  }
  if !matches_at(trace, 0, TRACE_ROOT) || !is_directory_at(trace, TRACE_ROOT.len(), stem) {
    return PlacementVerdict::ForeignTrace;
  }
  PlacementVerdict::Owned
}

/// Whether `word` and a separator occur in `bytes` at offset `at`.
fn is_directory_at(bytes: &[u8], at: usize, word: &[u8]) -> bool {
  if !matches_at(bytes, at, word) {
    return false;
  }
  let end = at + word.len();
  end < bytes.len() && bytes[end] == SEPARATOR
}

/// Evaluates the layout of the cache: one manifest file for each spec stem, no file beside them,
/// and an entry for each trace file.
pub fn layout_verdict(facts: LayoutFacts) -> LayoutVerdict {
  if facts.legacy_manifest_present {
    return LayoutVerdict::LegacyManifest;
  }
  if facts.stray_files > 0 {
    return LayoutVerdict::StrayFiles;
  }
  if facts.manifest_files == 0 {
    return LayoutVerdict::NoManifests;
  }
  if facts.empty_manifests > 0 {
    return LayoutVerdict::EmptyManifests;
  }
  if facts.foreign_entries > 0 {
    return LayoutVerdict::ForeignEntries;
  }
  if facts.duplicate_entries > 0 {
    return LayoutVerdict::DuplicateEntries;
  }
  if facts.orphan_traces > 0 {
    return LayoutVerdict::OrphanTraces;
  }
  LayoutVerdict::Valid
}
