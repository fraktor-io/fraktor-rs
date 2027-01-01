// SPDX-License-Identifier: Apache-2.0
//! Pure domain verdict rules for the hash-verified ITF trace cache (#2879, #2887).
//!
//! Covers:
//! - Static manifest schema validation (`validate_schema_version`, `schema_verdict`),
//! - Dual SHA-256 and `.qnt` closure verification (`closure_verdict`),
//! - ITF JSON structural validity, trace-kind correspondence, and `.qnt` symbol presence
//!   (`trace_structure_verdict`, `entry_verdict`),
//! - Fail-closed 1:1 coverage between `mbt-replays/*.json` (`job == "quint"`) targets and the
//!   entries of `itf-cache/manifests/*.json` (`coverage_verdict`, `manifest_gate_verdict`),
//! - One manifest file for each spec stem, which owns its entries and their traces
//!   (`placement_verdict`, `layout_verdict`, #3889),
//! - The size cap of a trace and the shrinking list of exceptions (`size_cap_verdict`,
//!   `ratchet_verdict`, #4084),
//! - The order of the remote sources of missing traces (`source_verdict`, `advance`, #4084),
//! - Mutant negative-control regeneration and divergence guards (`mutant_generate_verdict`,
//!   `mutant_divergence_verdict`, `is_mutant_entry_id`, `mutant_edit_verdict`,
//!   `mutant_edit_list_verdict`, #2957).
#![no_std]

mod fetch_source;
pub use fetch_source::{advance, source_verdict, SourceFacts, SourceVerdict};

mod layout;
pub use layout::{layout_verdict, placement_verdict, LayoutFacts, LayoutVerdict, PlacementVerdict};

mod size_cap;
pub use size_cap::{ratchet_verdict, size_cap_verdict, RatchetVerdict, SizeCapVerdict, TRACE_CAP_BYTES};

/// Supported schema version of `itf-cache/manifests/<spec_stem>.json`.
pub const SCHEMA_VERSION: u32 = 1;

/// Default repository-relative directory of the ITF trace cache manifests, one file for each spec
/// stem (#3889).
pub const DEFAULT_MANIFEST_DIR_REL: &str = "itf-cache/manifests";

/// The single manifest file of all specs that the directory replaced. It must not come back
/// (#3889).
pub const LEGACY_MANIFEST_REL: &str = "itf-cache/manifest.json";

/// Repository-relative directory of the cached traces, with one subdirectory for each spec stem.
pub const TRACE_DIR_REL: &str = "itf-cache/traces";

/// Domain-separation prefix for deterministic `.qnt` closure hashing.
pub const CLOSURE_DOMAIN_TAG: &[u8] = b"fraktor-itf-qnt-closure-v1\n";

/// Format tag for multi-trace ITF bundles written by `xtask itf-cache generate`.
pub const BUNDLE_FORMAT_V1: &str = "fraktor-itf-bundle-v1";

/// How Quint produces traces for a manifest entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TraceKind {
  /// Simulation traces produced by `quint run --out-itf=...`.
  Run,
  /// Named test traces produced by `quint test --match=... --out-itf=...`.
  Test,
}

/// Pure boolean facts extracted from one `ManifestEntry` for static schema checking.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SchemaFacts {
  /// Entry identifier is non-empty and has no leading or trailing whitespace.
  pub entry_id_valid:          bool,
  /// `spec` is a safe repository-relative `.qnt` path.
  pub spec_path_valid:         bool,
  /// `trace` is a safe repository-relative `.json` path.
  pub trace_path_valid:        bool,
  /// Declared trace generation kind (`Run` or `Test`).
  pub kind:                    TraceKind,
  /// `test` field is present (`Some`).
  pub has_test_field:          bool,
  /// `test` field is present and non-empty after trimming.
  pub has_non_empty_test_name: bool,
  /// At least one `run`-only field (`init`, `step`, or `max_steps`) is set.
  pub has_run_only_fields:     bool,
  /// Whether `mbt` metadata mode is enabled on the manifest entry.
  pub mbt_enabled:             bool,
  /// `qnt_closure_hash` is a 64-character lowercase hex SHA-256 string.
  pub qnt_hash_valid:          bool,
  /// `itf_json_hash` is a 64-character lowercase hex SHA-256 string.
  pub itf_hash_valid:          bool,
}

/// Primary verdict of static manifest entry schema validation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaVerdict {
  /// All static schema invariants hold.
  Valid,
  /// Entry identifier is empty or has surrounding whitespace.
  InvalidEntryId,
  /// `spec` path is unsafe or does not end with `.qnt`.
  InvalidSpecPath,
  /// `trace` path is unsafe or does not end with `.json`.
  InvalidTracePath,
  /// `kind == Run` cannot specify `test`.
  RunSpecifiesTest,
  /// `kind == Test` requires a non-empty `test` name.
  TestMissingName,
  /// `kind == Test` cannot specify `init`, `step`, or `max_steps`.
  TestSpecifiesRunFields,
  /// `kind == Test` cannot enable `mbt: true`.
  TestEnablesMbt,
  /// `qnt_closure_hash` is not 64 lowercase hex characters.
  InvalidQntHash,
  /// `itf_json_hash` is not 64 lowercase hex characters.
  InvalidItfHash,
}

/// Observed state of resolving and hashing a `.qnt` spec and its transitive import closure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClosureObservation {
  /// Closure resolved and its domain-separated SHA-256 equals `qnt_closure_hash`.
  HashMatches,
  /// Closure resolved, but its SHA-256 differs from `qnt_closure_hash`.
  HashMismatch,
  /// Root `.qnt` file does not exist on disk.
  MissingRoot,
  /// A transitively imported `.qnt` file does not exist on disk.
  MissingImport,
  /// Transitive imports contain a cycle.
  CyclicImport,
  /// A `.qnt` file failed import parsing or path safety checks.
  ParseFailed,
  /// A `.qnt` file could not be read or decoded as UTF-8.
  Unreadable,
}

/// Verification verdict for the `.qnt` transitive import closure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClosureVerdict {
  /// Closure hash matches the manifest.
  Ok,
  /// Closure hash drifted from the manifest.
  QntDrift,
  /// Root `.qnt` file is missing.
  MissingQnt,
  /// Imported `.qnt` file is missing.
  MissingImport,
  /// Import graph has a cycle.
  CyclicImport,
  /// A `.qnt` file is unparseable.
  UnparseableQnt,
  /// A `.qnt` file is unreadable.
  UnreadableQnt,
}

/// Pure facts observed about a cached ITF JSON file and its correspondence with the `.qnt` spec.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TraceStructureFacts {
  /// Cached trace file exists on disk.
  pub trace_present:         bool,
  /// Raw SHA-256 of the cached trace bytes equals `itf_json_hash`.
  pub hash_matches:          bool,
  /// Trace bytes parse as a valid single ITF trace object or `fraktor-itf-bundle-v1` bundle.
  pub json_valid:            bool,
  /// Every contained trace has a non-empty `states` array of JSON objects.
  pub has_non_empty_states:  bool,
  /// Every contained trace declares `#meta.format == "ITF"` and consistent `#meta.source` (when
  /// present).
  pub meta_valid:            bool,
  /// Declared manifest trace kind (`Run` or `Test`).
  pub kind:                  TraceKind,
  /// Declared manifest `mbt` flag.
  pub manifest_mbt:          bool,
  /// Whether the trace states contain Quint `--mbt` metadata (`mbt::actionTaken`).
  pub trace_has_mbt_meta:    bool,
  /// Whether the target `init`/`step` action (`Run`) or `test` run (`Test`) is declared in the
  /// `.qnt` closure.
  pub symbol_present_in_qnt: bool,
}

/// Verification verdict for the cached ITF JSON trace file and its structural/symbol validity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TraceStructureVerdict {
  /// Trace file exists, SHA-256 matches, ITF JSON structure is valid, kind matches, and symbol
  /// exists.
  Valid,
  /// Cached trace file is missing on disk.
  MissingTrace,
  /// Cached trace SHA-256 differs from `itf_json_hash`.
  TraceTamper,
  /// Cached trace is not valid single-trace or bundle-v1 JSON.
  InvalidTraceJson,
  /// Cached trace contains zero traces or an empty/invalid `states` array.
  EmptyTraceStates,
  /// Cached trace `#meta.format` or `#meta.source` is invalid or disagrees with the entry spec.
  InvalidTraceMeta,
  /// Cached trace `--mbt` metadata disagrees with the entry's `kind` / `mbt` declaration.
  TraceKindMismatch,
  /// Declared `init`/`step` action or `test` run is absent from the `.qnt` closure.
  MissingSpecSymbol,
}

/// Combined verification verdict for one manifest entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryVerdict {
  /// Schema, `.qnt` closure, dual SHA-256, ITF structure, and `.qnt` symbol correspondence all
  /// hold.
  Pass,
  /// Static schema validation failed before any filesystem inspection.
  SchemaFailed(SchemaVerdict),
  /// Schema passed, but closure verification and/or trace verification failed.
  Failed {
    /// Verdict of `.qnt` closure verification.
    closure: ClosureVerdict,
    /// Verdict of cached ITF JSON trace verification.
    trace:   TraceStructureVerdict,
  },
}

/// Pure facts for fail-closed 1:1 coverage between `mbt-replays/*.json` (`job == "quint"`) and
/// `itf-cache/manifests/*.json`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoverageFacts {
  /// Whether `mbt-replays/` was readable and every registration JSON parsed cleanly.
  pub replays_readable:  bool,
  /// Number of distinct `spec` paths registered under `mbt-replays/*.json` with `job == "quint"`.
  pub required_targets:  u32,
  /// Number of required `job == "quint"` specs that have zero entries in `itf-cache/manifests/`.
  pub uncovered_targets: u32,
  /// Number of `itf-cache/manifests/*.json` entries whose `spec` is not in the required `job ==
  /// "quint"` set.
  pub orphaned_entries:  u32,
}

/// Verdict of the 1:1 coverage rule between `mbt-replays/*.json` and `itf-cache/manifests/*.json`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CoverageVerdict {
  /// Full 1:1 coverage holds: readable replays, at least one target, 0 uncovered, 0 orphaned.
  Covered,
  /// Full coverage check was not requested (`--require-full-coverage` disabled).
  NotRequired,
  /// `mbt-replays/` could not be read or parsed (fail-closed).
  ReplaysUnreadable,
  /// Zero `job == "quint"` targets were discovered (fail-closed).
  NoQuintTargets,
  /// One or more `job == "quint"` specs are missing from `itf-cache/manifests/`.
  UncoveredTargets,
  /// One or more `itf-cache/manifests/*.json` entries have no matching `job == "quint"` target.
  OrphanedEntries,
  /// Both uncovered targets and orphaned manifest entries exist.
  UncoveredAndOrphaned,
}

/// Top-level gate verdict for `xtask itf-cache verify`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ManifestVerdict {
  /// Schema version, all checked entries, and (if required) 1:1 coverage passed.
  Pass,
  /// Unsupported manifest `schema_version`.
  InvalidSchemaVersion,
  /// One or more manifest entries failed schema, hash, structure, or symbol checks.
  EntryFailed,
  /// Full 1:1 coverage check failed.
  CoverageFailed(CoverageVerdict),
}

/// Pure facts for deciding whether `xtask itf-cache generate` may regenerate a manifest entry
/// (#2957).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MutantGenerateFacts {
  /// Entry is a mutated-spec negative-control entry (`*/mutant/*`, `*/invariant_mutant/*`, or
  /// `*_rejects_each_mutant_*`).
  pub is_mutant_entry:              bool,
  /// Caller explicitly supplied a mutant spec override (`--mutant-spec`) or mutant edit list
  /// (`--mutant-edits`).
  pub has_mutant_source:            bool,
  /// The supplied mutant source differs from the unmutated baseline `.qnt` closure.
  pub mutant_differs_from_baseline: bool,
  /// Caller passed `--skip-mutants` to preserve mutant traces during bulk regeneration.
  pub skip_mutants:                 bool,
  /// Entry was explicitly named by entry ID rather than expanded from `--all` or a `.qnt` spec.
  pub selected_by_entry_id:         bool,
}

/// Verdict for regenerating one manifest entry under `xtask itf-cache generate` (#2957).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MutantGenerateVerdict {
  /// Normal non-mutant entry: regenerate directly from the unmutated `.qnt` spec.
  GenerateBaseline,
  /// Mutant entry with a validated non-trivial mutant source: regenerate from the mutated copy.
  GenerateMutant,
  /// Bulk regeneration with `--skip-mutants`: preserve the existing mutant trace untouched.
  SkipMutant,
  /// `--skip-mutants` cannot be combined with `--mutant-spec` or `--mutant-edits`.
  ConflictingMutantFlags,
  /// Non-mutant entry cannot be regenerated with a mutant source override.
  UnexpectedMutantSource,
  /// Mutant entry cannot be regenerated from the unmutated spec without a mutant source.
  RefuseUnmutatedOverwrite,
  /// Supplied mutant source produced no change relative to the unmutated baseline spec.
  MutantSourceUnchanged,
  /// `--skip-mutants` cannot skip a mutant entry that the caller named explicitly by entry ID.
  CannotSkipExplicitMutant,
}

/// Pure facts for verifying that a mutant negative-control trace diverges from sibling baselines
/// (#2957).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MutantDivergenceFacts {
  /// Entry is a mutated-spec negative-control entry.
  pub is_mutant_entry:        bool,
  /// Trace matches a sibling non-mutant baseline entry for the same `spec` either by raw
  /// `itf_json_hash` or by canonical semantic `states` payload.
  pub matches_baseline_trace: bool,
}

/// Verdict for the mutant-vs-baseline divergence guard (#2957).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MutantDivergenceVerdict {
  /// Non-mutant entry, or mutant entry whose trace diverges from all sibling baselines.
  Ok,
  /// Mutant entry trace matches a sibling baseline trace (baseline overwrite or no-op mutant).
  MatchesBaseline,
}

/// Pure facts about one find/replace edit of `--mutant-edits` (#2957).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MutantEditFacts {
  /// The text to find is empty.
  pub find_is_empty:       bool,
  /// The replacement equals the text to find.
  pub replace_equals_find: bool,
  /// The target is a safe repository-relative `.qnt` path.
  pub target_path_valid:   bool,
  /// The target belongs to the `.qnt` closure of the spec.
  pub target_in_closure:   bool,
  /// The target file is valid UTF-8.
  pub target_is_utf8:      bool,
  /// How often the text to find occurs in the target file.
  pub match_count:         u32,
}

/// Verdict for one find/replace edit of `--mutant-edits` (#2957).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MutantEditVerdict {
  /// The edit replaces its only match.
  Apply,
  /// The text to find is empty.
  EmptyFind,
  /// The replacement equals the text to find.
  NoOpReplacement,
  /// The target is an unsafe path or no `.qnt` file.
  InvalidTargetPath,
  /// The target is not in the `.qnt` closure of the spec.
  TargetOutsideClosure,
  /// The target file is not valid UTF-8.
  TargetNotUtf8,
  /// The text to find does not occur in the target file.
  NoMatch,
  /// The text to find occurs more than once in the target file.
  AmbiguousMatch,
}

/// Verdict for a whole `--mutant-edits` list whose edits were all applied (#2957).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MutantEditListVerdict {
  /// The edited closure is a mutant.
  Accept,
  /// The list holds no edit.
  NoEdits,
  /// The edits cancel each other out.
  ClosureUnchanged,
}

/// Returns `true` iff `found` equals [`SCHEMA_VERSION`].
pub fn validate_schema_version(found: u32) -> bool {
  found == SCHEMA_VERSION
}

/// Evaluates static structural invariants of one manifest entry.
pub fn schema_verdict(facts: SchemaFacts, require_hashes: bool) -> SchemaVerdict {
  if !facts.entry_id_valid {
    return SchemaVerdict::InvalidEntryId;
  }
  if !facts.spec_path_valid {
    return SchemaVerdict::InvalidSpecPath;
  }
  if !facts.trace_path_valid {
    return SchemaVerdict::InvalidTracePath;
  }
  match facts.kind {
    | TraceKind::Run => {
      if facts.has_test_field {
        return SchemaVerdict::RunSpecifiesTest;
      }
    },
    | TraceKind::Test => {
      if !facts.has_non_empty_test_name {
        return SchemaVerdict::TestMissingName;
      }
      if facts.has_run_only_fields {
        return SchemaVerdict::TestSpecifiesRunFields;
      }
      if facts.mbt_enabled {
        return SchemaVerdict::TestEnablesMbt;
      }
    },
  }
  if require_hashes {
    if !facts.qnt_hash_valid {
      return SchemaVerdict::InvalidQntHash;
    }
    if !facts.itf_hash_valid {
      return SchemaVerdict::InvalidItfHash;
    }
  }
  SchemaVerdict::Valid
}

/// Maps a `.qnt` closure observation to its verification verdict.
pub fn closure_verdict(obs: ClosureObservation) -> ClosureVerdict {
  match obs {
    | ClosureObservation::HashMatches => ClosureVerdict::Ok,
    | ClosureObservation::HashMismatch => ClosureVerdict::QntDrift,
    | ClosureObservation::MissingRoot => ClosureVerdict::MissingQnt,
    | ClosureObservation::MissingImport => ClosureVerdict::MissingImport,
    | ClosureObservation::CyclicImport => ClosureVerdict::CyclicImport,
    | ClosureObservation::ParseFailed => ClosureVerdict::UnparseableQnt,
    | ClosureObservation::Unreadable => ClosureVerdict::UnreadableQnt,
  }
}

/// Evaluates dual SHA-256, ITF JSON structural validity, trace-kind correspondence, and `.qnt`
/// symbol presence for one cached trace file.
pub fn trace_structure_verdict(facts: TraceStructureFacts) -> TraceStructureVerdict {
  if !facts.trace_present {
    return TraceStructureVerdict::MissingTrace;
  }
  if !facts.hash_matches {
    return TraceStructureVerdict::TraceTamper;
  }
  if !facts.json_valid {
    return TraceStructureVerdict::InvalidTraceJson;
  }
  if !facts.has_non_empty_states {
    return TraceStructureVerdict::EmptyTraceStates;
  }
  if !facts.meta_valid {
    return TraceStructureVerdict::InvalidTraceMeta;
  }
  let kind_matches = match (facts.kind, facts.manifest_mbt, facts.trace_has_mbt_meta) {
    | (TraceKind::Run, true, true) | (TraceKind::Run, false, false) | (TraceKind::Test, false, false) => true,
    | (TraceKind::Run, true, false)
    | (TraceKind::Run, false, true)
    | (TraceKind::Test, true, _)
    | (TraceKind::Test, false, true) => false,
  };
  if !kind_matches {
    return TraceStructureVerdict::TraceKindMismatch;
  }
  if !facts.symbol_present_in_qnt {
    return TraceStructureVerdict::MissingSpecSymbol;
  }
  TraceStructureVerdict::Valid
}

/// Evaluates one manifest entry: validates schema before inspecting closure or trace observations.
pub fn entry_verdict(schema: SchemaFacts, closure: ClosureObservation, trace: TraceStructureFacts) -> EntryVerdict {
  let sv = schema_verdict(schema, true);
  match sv {
    | SchemaVerdict::Valid => {},
    | other => return EntryVerdict::SchemaFailed(other),
  }
  let cv = closure_verdict(closure);
  let tv = trace_structure_verdict(trace);
  match (cv, tv) {
    | (ClosureVerdict::Ok, TraceStructureVerdict::Valid) => EntryVerdict::Pass,
    | _ => EntryVerdict::Failed { closure: cv, trace: tv },
  }
}

/// Evaluates fail-closed 1:1 coverage between `mbt-replays/*.json` (`job == "quint"`) targets and
/// `itf-cache/manifests/*.json`.
pub fn coverage_verdict(facts: CoverageFacts, require_full_coverage: bool) -> CoverageVerdict {
  if !require_full_coverage {
    return CoverageVerdict::NotRequired;
  }
  if !facts.replays_readable {
    return CoverageVerdict::ReplaysUnreadable;
  }
  if facts.required_targets == 0 {
    return CoverageVerdict::NoQuintTargets;
  }
  let has_uncovered = facts.uncovered_targets > 0;
  let has_orphaned = facts.orphaned_entries > 0;
  if has_uncovered && has_orphaned {
    CoverageVerdict::UncoveredAndOrphaned
  } else if has_uncovered {
    CoverageVerdict::UncoveredTargets
  } else if has_orphaned {
    CoverageVerdict::OrphanedEntries
  } else {
    CoverageVerdict::Covered
  }
}

/// Evaluates the overall `xtask itf-cache verify` gate verdict.
pub fn manifest_gate_verdict(
  schema_version: u32,
  entry_issue_count: u32,
  coverage: CoverageFacts,
  require_full_coverage: bool,
) -> ManifestVerdict {
  if !validate_schema_version(schema_version) {
    return ManifestVerdict::InvalidSchemaVersion;
  }
  if entry_issue_count > 0 {
    return ManifestVerdict::EntryFailed;
  }
  let cv = coverage_verdict(coverage, require_full_coverage);
  match cv {
    | CoverageVerdict::Covered | CoverageVerdict::NotRequired => ManifestVerdict::Pass,
    | CoverageVerdict::ReplaysUnreadable
    | CoverageVerdict::NoQuintTargets
    | CoverageVerdict::UncoveredTargets
    | CoverageVerdict::OrphanedEntries
    | CoverageVerdict::UncoveredAndOrphaned => ManifestVerdict::CoverageFailed(cv),
  }
}

/// Returns `true` iff `digest` is a 64-character lowercase hexadecimal SHA-256 string.
pub fn is_valid_sha256_hex(digest: &str) -> bool {
  digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Rejects empty paths, absolute paths, Windows separators, empty segments, and `.` / `..`
/// traversals.
pub fn is_safe_rel_path(path: &str) -> bool {
  !path.is_empty()
    && !path.starts_with('/')
    && !path.contains('\\')
    && path.split('/').all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

/// Returns `true` iff `entry_id` identifies a mutated-spec negative-control entry whose cached
/// trace was produced from a mutated `.qnt` copy rather than the unmutated baseline `spec`
/// (#2957).
///
/// Matches:
/// - path segment `mutant` (e.g. `<spec>/mutant/<name>` or `mutant/<name>`),
/// - path segment `invariant_mutant` (e.g. `<spec>/invariant_mutant/<name>`),
/// - `_rejects_each_mutant_` harness entries (e.g. `<spec>/<fn>_rejects_each_mutant_<name>`).
///
/// Does not match in-spec mutant actions or runs declared inside the unmutated `.qnt` file
/// (e.g. `<spec>/stepMutant*`, `<spec>/mutant*Step`, `<spec>/*MutantTest`).
pub fn is_mutant_entry_id(entry_id: &str) -> bool {
  is_mutant_entry_bytes(entry_id.as_bytes())
}

const SEPARATOR: u8 = b'/';
const MUTANT_SEGMENT: &[u8] = b"mutant";
const INVARIANT_MUTANT_SEGMENT: &[u8] = b"invariant_mutant";
const REJECTS_EACH_MUTANT: &[u8] = b"_rejects_each_mutant_";

/// [`is_mutant_entry_id`] on the UTF-8 bytes of the entry ID. This is the form that Aeneas extracts
/// and `tools/lean/tooling/ItfCache/MutantEntry.lean` proves.
///
/// `_rejects_each_mutant_` holds no `/`, so it lies within one segment wherever it occurs.
pub fn is_mutant_entry_bytes(entry_id: &[u8]) -> bool {
  let mut segment_start = true;
  let mut at = 0;
  while at < entry_id.len() {
    if marks_mutant_at(entry_id, at, segment_start) {
      return true;
    }
    segment_start = entry_id[at] == SEPARATOR;
    at += 1;
  }
  false
}

/// Whether a mark of a mutant entry begins at offset `at`. The two segment names count only where a
/// segment starts.
fn marks_mutant_at(entry_id: &[u8], at: usize, segment_start: bool) -> bool {
  if matches_at(entry_id, at, REJECTS_EACH_MUTANT) {
    return true;
  }
  if !segment_start {
    return false;
  }
  is_segment_at(entry_id, at, MUTANT_SEGMENT) || is_segment_at(entry_id, at, INVARIANT_MUTANT_SEGMENT)
}

/// Whether `word` occurs in `bytes` at offset `at`.
fn matches_at(bytes: &[u8], at: usize, word: &[u8]) -> bool {
  if at > bytes.len() || bytes.len() - at < word.len() {
    return false;
  }
  let mut i = 0;
  while i < word.len() {
    if bytes[at + i] != word[i] {
      return false;
    }
    i += 1;
  }
  true
}

/// Whether the segment that starts at offset `at` is exactly `word`.
fn is_segment_at(bytes: &[u8], at: usize, word: &[u8]) -> bool {
  if !matches_at(bytes, at, word) {
    return false;
  }
  let end = at + word.len();
  end == bytes.len() || bytes[end] == SEPARATOR
}

/// Evaluates whether `xtask itf-cache generate` may regenerate an entry, must skip it, or must
/// refuse to avoid overwriting a negative-control mutant trace with an unmutated baseline trace
/// (#2957).
pub fn mutant_generate_verdict(facts: MutantGenerateFacts) -> MutantGenerateVerdict {
  if facts.has_mutant_source && facts.skip_mutants {
    return MutantGenerateVerdict::ConflictingMutantFlags;
  }
  if !facts.is_mutant_entry {
    if facts.has_mutant_source {
      return MutantGenerateVerdict::UnexpectedMutantSource;
    }
    return MutantGenerateVerdict::GenerateBaseline;
  }
  if facts.has_mutant_source {
    if facts.mutant_differs_from_baseline {
      return MutantGenerateVerdict::GenerateMutant;
    }
    return MutantGenerateVerdict::MutantSourceUnchanged;
  }
  if facts.skip_mutants {
    if facts.selected_by_entry_id {
      return MutantGenerateVerdict::CannotSkipExplicitMutant;
    }
    return MutantGenerateVerdict::SkipMutant;
  }
  MutantGenerateVerdict::RefuseUnmutatedOverwrite
}

/// Evaluates whether a mutant negative-control trace still diverges from sibling baseline traces
/// (#2957).
pub fn mutant_divergence_verdict(facts: MutantDivergenceFacts) -> MutantDivergenceVerdict {
  if facts.is_mutant_entry && facts.matches_baseline_trace {
    MutantDivergenceVerdict::MatchesBaseline
  } else {
    MutantDivergenceVerdict::Ok
  }
}

/// Evaluates whether one edit of `--mutant-edits` may be applied. The first objection wins, so the
/// facts about the target file count only for a target that can be read (#2957).
pub fn mutant_edit_verdict(facts: MutantEditFacts) -> MutantEditVerdict {
  if facts.find_is_empty {
    return MutantEditVerdict::EmptyFind;
  }
  if facts.replace_equals_find {
    return MutantEditVerdict::NoOpReplacement;
  }
  if !facts.target_path_valid {
    return MutantEditVerdict::InvalidTargetPath;
  }
  if !facts.target_in_closure {
    return MutantEditVerdict::TargetOutsideClosure;
  }
  if !facts.target_is_utf8 {
    return MutantEditVerdict::TargetNotUtf8;
  }
  if facts.match_count == 0 {
    return MutantEditVerdict::NoMatch;
  }
  if facts.match_count > 1 {
    return MutantEditVerdict::AmbiguousMatch;
  }
  MutantEditVerdict::Apply
}

/// Evaluates whether a list of applied edits made a mutant of the `.qnt` closure (#2957).
pub fn mutant_edit_list_verdict(has_edits: bool, closure_changed: bool) -> MutantEditListVerdict {
  if !has_edits {
    return MutantEditListVerdict::NoEdits;
  }
  if !closure_changed {
    return MutantEditListVerdict::ClosureUnchanged;
  }
  MutantEditListVerdict::Accept
}

#[cfg(test)]
mod tests {
  use super::*;

  const APPLICABLE_EDIT: MutantEditFacts = MutantEditFacts {
    find_is_empty:       false,
    replace_equals_find: false,
    target_path_valid:   true,
    target_in_closure:   true,
    target_is_utf8:      true,
    match_count:         1,
  };

  #[test]
  fn mutant_edit_verdict_reports_the_first_objection() {
    assert_eq!(mutant_edit_verdict(APPLICABLE_EDIT), MutantEditVerdict::Apply);
    // From the last objection to the first: each new one hides those before it.
    let mut facts = MutantEditFacts { match_count: 2, ..APPLICABLE_EDIT };
    assert_eq!(mutant_edit_verdict(facts), MutantEditVerdict::AmbiguousMatch);
    facts.match_count = u32::MAX;
    assert_eq!(mutant_edit_verdict(facts), MutantEditVerdict::AmbiguousMatch);
    facts.match_count = 0;
    assert_eq!(mutant_edit_verdict(facts), MutantEditVerdict::NoMatch);
    facts.target_is_utf8 = false;
    assert_eq!(mutant_edit_verdict(facts), MutantEditVerdict::TargetNotUtf8);
    facts.target_in_closure = false;
    assert_eq!(mutant_edit_verdict(facts), MutantEditVerdict::TargetOutsideClosure);
    facts.target_path_valid = false;
    assert_eq!(mutant_edit_verdict(facts), MutantEditVerdict::InvalidTargetPath);
    facts.replace_equals_find = true;
    assert_eq!(mutant_edit_verdict(facts), MutantEditVerdict::NoOpReplacement);
    facts.find_is_empty = true;
    assert_eq!(mutant_edit_verdict(facts), MutantEditVerdict::EmptyFind);
  }

  #[test]
  fn mutant_edit_list_verdict_needs_an_edit_and_a_change() {
    assert_eq!(mutant_edit_list_verdict(true, true), MutantEditListVerdict::Accept);
    assert_eq!(mutant_edit_list_verdict(true, false), MutantEditListVerdict::ClosureUnchanged);
    assert_eq!(mutant_edit_list_verdict(false, false), MutantEditListVerdict::NoEdits);
    assert_eq!(mutant_edit_list_verdict(false, true), MutantEditListVerdict::NoEdits);
  }

  const VALID_RUN_SCHEMA: SchemaFacts = SchemaFacts {
    entry_id_valid:          true,
    spec_path_valid:         true,
    trace_path_valid:        true,
    kind:                    TraceKind::Run,
    has_test_field:          false,
    has_non_empty_test_name: false,
    has_run_only_fields:     true,
    mbt_enabled:             true,
    qnt_hash_valid:          true,
    itf_hash_valid:          true,
  };

  const VALID_TEST_SCHEMA: SchemaFacts = SchemaFacts {
    entry_id_valid:          true,
    spec_path_valid:         true,
    trace_path_valid:        true,
    kind:                    TraceKind::Test,
    has_test_field:          true,
    has_non_empty_test_name: true,
    has_run_only_fields:     false,
    mbt_enabled:             false,
    qnt_hash_valid:          true,
    itf_hash_valid:          true,
  };

  const VALID_RUN_TRACE: TraceStructureFacts = TraceStructureFacts {
    trace_present:         true,
    hash_matches:          true,
    json_valid:            true,
    has_non_empty_states:  true,
    meta_valid:            true,
    kind:                  TraceKind::Run,
    manifest_mbt:          true,
    trace_has_mbt_meta:    true,
    symbol_present_in_qnt: true,
  };

  const VALID_TEST_TRACE: TraceStructureFacts = TraceStructureFacts {
    trace_present:         true,
    hash_matches:          true,
    json_valid:            true,
    has_non_empty_states:  true,
    meta_valid:            true,
    kind:                  TraceKind::Test,
    manifest_mbt:          false,
    trace_has_mbt_meta:    false,
    symbol_present_in_qnt: true,
  };

  #[test]
  fn schema_version_checks_exact_v1() {
    assert!(validate_schema_version(1));
    assert!(!validate_schema_version(0));
    assert!(!validate_schema_version(2));
  }

  #[test]
  fn schema_verdict_enforces_all_invariants() {
    assert_eq!(schema_verdict(VALID_RUN_SCHEMA, true), SchemaVerdict::Valid);
    assert_eq!(schema_verdict(VALID_TEST_SCHEMA, true), SchemaVerdict::Valid);
    assert_eq!(
      schema_verdict(SchemaFacts { entry_id_valid: false, ..VALID_RUN_SCHEMA }, true),
      SchemaVerdict::InvalidEntryId
    );
    assert_eq!(
      schema_verdict(SchemaFacts { spec_path_valid: false, ..VALID_RUN_SCHEMA }, true),
      SchemaVerdict::InvalidSpecPath
    );
    assert_eq!(
      schema_verdict(SchemaFacts { trace_path_valid: false, ..VALID_RUN_SCHEMA }, true),
      SchemaVerdict::InvalidTracePath
    );
    assert_eq!(
      schema_verdict(SchemaFacts { has_test_field: true, ..VALID_RUN_SCHEMA }, true),
      SchemaVerdict::RunSpecifiesTest
    );
    assert_eq!(
      schema_verdict(SchemaFacts { has_non_empty_test_name: false, ..VALID_TEST_SCHEMA }, true),
      SchemaVerdict::TestMissingName
    );
    assert_eq!(
      schema_verdict(SchemaFacts { has_run_only_fields: true, ..VALID_TEST_SCHEMA }, true),
      SchemaVerdict::TestSpecifiesRunFields
    );
    assert_eq!(
      schema_verdict(SchemaFacts { mbt_enabled: true, ..VALID_TEST_SCHEMA }, true),
      SchemaVerdict::TestEnablesMbt
    );
    assert_eq!(
      schema_verdict(SchemaFacts { qnt_hash_valid: false, ..VALID_RUN_SCHEMA }, true),
      SchemaVerdict::InvalidQntHash
    );
    assert_eq!(
      schema_verdict(SchemaFacts { itf_hash_valid: false, ..VALID_RUN_SCHEMA }, true),
      SchemaVerdict::InvalidItfHash
    );
    assert_eq!(
      schema_verdict(SchemaFacts { qnt_hash_valid: false, itf_hash_valid: false, ..VALID_RUN_SCHEMA }, false),
      SchemaVerdict::Valid
    );
  }

  #[test]
  fn trace_structure_verdict_checks_hash_structure_kind_and_symbol() {
    assert_eq!(trace_structure_verdict(VALID_RUN_TRACE), TraceStructureVerdict::Valid);
    assert_eq!(trace_structure_verdict(VALID_TEST_TRACE), TraceStructureVerdict::Valid);
    assert_eq!(
      trace_structure_verdict(TraceStructureFacts { trace_present: false, ..VALID_RUN_TRACE }),
      TraceStructureVerdict::MissingTrace
    );
    assert_eq!(
      trace_structure_verdict(TraceStructureFacts { hash_matches: false, ..VALID_RUN_TRACE }),
      TraceStructureVerdict::TraceTamper
    );
    assert_eq!(
      trace_structure_verdict(TraceStructureFacts { json_valid: false, ..VALID_RUN_TRACE }),
      TraceStructureVerdict::InvalidTraceJson
    );
    assert_eq!(
      trace_structure_verdict(TraceStructureFacts { has_non_empty_states: false, ..VALID_RUN_TRACE }),
      TraceStructureVerdict::EmptyTraceStates
    );
    assert_eq!(
      trace_structure_verdict(TraceStructureFacts { meta_valid: false, ..VALID_RUN_TRACE }),
      TraceStructureVerdict::InvalidTraceMeta
    );
    assert_eq!(
      trace_structure_verdict(TraceStructureFacts { trace_has_mbt_meta: false, ..VALID_RUN_TRACE }),
      TraceStructureVerdict::TraceKindMismatch
    );
    assert_eq!(
      trace_structure_verdict(TraceStructureFacts { trace_has_mbt_meta: true, ..VALID_TEST_TRACE }),
      TraceStructureVerdict::TraceKindMismatch
    );
    assert_eq!(
      trace_structure_verdict(TraceStructureFacts { symbol_present_in_qnt: false, ..VALID_TEST_TRACE }),
      TraceStructureVerdict::MissingSpecSymbol
    );
  }

  #[test]
  fn entry_verdict_rejects_schema_before_io_and_reports_dual_failures() {
    assert_eq!(
      entry_verdict(
        SchemaFacts { spec_path_valid: false, ..VALID_RUN_SCHEMA },
        ClosureObservation::MissingRoot,
        TraceStructureFacts { trace_present: false, ..VALID_RUN_TRACE },
      ),
      EntryVerdict::SchemaFailed(SchemaVerdict::InvalidSpecPath)
    );
    assert_eq!(
      entry_verdict(VALID_RUN_SCHEMA, ClosureObservation::MissingRoot, TraceStructureFacts {
        trace_present: false,
        ..VALID_RUN_TRACE
      },),
      EntryVerdict::Failed { closure: ClosureVerdict::MissingQnt, trace: TraceStructureVerdict::MissingTrace }
    );
    assert_eq!(entry_verdict(VALID_RUN_SCHEMA, ClosureObservation::HashMatches, VALID_RUN_TRACE), EntryVerdict::Pass);
  }

  #[test]
  fn coverage_verdict_enforces_fail_closed_one_to_one_rule() {
    let full =
      CoverageFacts { replays_readable: true, required_targets: 3, uncovered_targets: 0, orphaned_entries: 0 };
    assert_eq!(coverage_verdict(full, true), CoverageVerdict::Covered);
    assert_eq!(
      coverage_verdict(CoverageFacts { replays_readable: false, ..full }, false),
      CoverageVerdict::NotRequired
    );
    assert_eq!(
      coverage_verdict(CoverageFacts { replays_readable: false, ..full }, true),
      CoverageVerdict::ReplaysUnreadable
    );
    assert_eq!(coverage_verdict(CoverageFacts { required_targets: 0, ..full }, true), CoverageVerdict::NoQuintTargets);
    assert_eq!(
      coverage_verdict(CoverageFacts { uncovered_targets: 2, ..full }, true),
      CoverageVerdict::UncoveredTargets
    );
    assert_eq!(coverage_verdict(CoverageFacts { orphaned_entries: 1, ..full }, true), CoverageVerdict::OrphanedEntries);
    assert_eq!(
      coverage_verdict(CoverageFacts { uncovered_targets: 1, orphaned_entries: 1, ..full }, true),
      CoverageVerdict::UncoveredAndOrphaned
    );
  }

  #[test]
  fn manifest_gate_verdict_combines_version_entries_and_coverage() {
    let full =
      CoverageFacts { replays_readable: true, required_targets: 2, uncovered_targets: 0, orphaned_entries: 0 };
    assert_eq!(manifest_gate_verdict(1, 0, full, true), ManifestVerdict::Pass);
    assert_eq!(manifest_gate_verdict(2, 0, full, true), ManifestVerdict::InvalidSchemaVersion);
    assert_eq!(manifest_gate_verdict(1, 1, full, true), ManifestVerdict::EntryFailed);
    assert_eq!(
      manifest_gate_verdict(1, 0, CoverageFacts { uncovered_targets: 1, ..full }, true),
      ManifestVerdict::CoverageFailed(CoverageVerdict::UncoveredTargets)
    );
    assert_eq!(
      manifest_gate_verdict(1, 0, CoverageFacts { uncovered_targets: 1, ..full }, false),
      ManifestVerdict::Pass
    );
  }

  #[test]
  fn sha256_and_safe_rel_path_validators() {
    assert!(is_valid_sha256_hex("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"));
    assert!(!is_valid_sha256_hex("0123456789ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef"));
    assert!(!is_valid_sha256_hex("0123456789abcdef"));
    assert!(is_safe_rel_path("crates/demo/specs/model.qnt"));
    assert!(!is_safe_rel_path(""));
    assert!(!is_safe_rel_path("/abs/path.qnt"));
    assert!(!is_safe_rel_path("../outside.qnt"));
    assert!(!is_safe_rel_path("a//b.qnt"));
    assert!(!is_safe_rel_path("a\\b.qnt"));
  }

  #[test]
  fn mutant_entry_id_detection_distinguishes_mutated_spec_entries_from_in_spec_actions() {
    assert!(is_mutant_entry_id("persistence_recovery_permitter_contract/mutant/BugExceedsMaxPermits"));
    assert!(is_mutant_entry_id("mutant/BugExceedsMaxPermits"));
    assert!(is_mutant_entry_id("event_filter_intercept_contract/invariant_mutant/event_filter_counts_sink_only"));
    assert!(is_mutant_entry_id("children_container_impl/children_container_rejects_each_mutant_commit-noted"));
    assert!(!is_mutant_entry_id("persistence_recovery_permitter_contract/fifoGrantAndReturnTest"));
    assert!(!is_mutant_entry_id("calling_thread_sender_panic_contract/stepMutantExternalPanicClosesSystem"));
    assert!(!is_mutant_entry_id("panicking_watcher_termination_contract/mutantCatcherLeavesActorInTable"));
    assert!(!is_mutant_entry_id("quint_pr_checks/ignoreInvalidPathMutantTest"));
  }

  /// The rule as the documentation of `is_mutant_entry_id` states it, on the segments of the
  /// `&str`.
  fn has_mutant_segment(entry_id: &str) -> bool {
    entry_id
      .split('/')
      .any(|segment| segment == "mutant" || segment == "invariant_mutant" || segment.contains("_rejects_each_mutant_"))
  }

  #[test]
  fn mutant_entry_scan_agrees_with_the_segments_of_the_str() {
    let words = ["mutant", "invariant_mutant", "_rejects_each_mutant_"];
    let around = ["", "/", "//", "x", "x/", "/x", "_", "é", "é/", "/é", "mutant", "mutant/", "/mutant"];
    let mut marked = 0;
    let mut unmarked = 0;
    for word in words {
      let pieces = [word, &word[1..], &word[..word.len() - 1], ""];
      for piece in pieces {
        for before in around {
          for after in around {
            let mut buffer = [0_u8; 64];
            let mut len = 0;
            for part in [before, piece, after] {
              buffer[len..len + part.len()].copy_from_slice(part.as_bytes());
              len += part.len();
            }
            let entry_id = core::str::from_utf8(&buffer[..len]).expect("parts are UTF-8");
            let expected = has_mutant_segment(entry_id);
            assert_eq!(is_mutant_entry_id(entry_id), expected, "{entry_id:?}");
            if expected {
              marked += 1;
            } else {
              unmarked += 1;
            }
          }
        }
      }
    }
    assert!(marked > 100 && unmarked > 100, "both answers occur: {marked} marked, {unmarked} unmarked");
  }

  #[test]
  fn mutant_generate_verdict_covers_full_boolean_domain() {
    for is_mutant_entry in [false, true] {
      for has_mutant_source in [false, true] {
        for mutant_differs_from_baseline in [false, true] {
          for skip_mutants in [false, true] {
            for selected_by_entry_id in [false, true] {
              let facts = MutantGenerateFacts {
                is_mutant_entry,
                has_mutant_source,
                mutant_differs_from_baseline,
                skip_mutants,
                selected_by_entry_id,
              };
              let verdict = mutant_generate_verdict(facts);
              if is_mutant_entry {
                assert_ne!(
                  verdict,
                  MutantGenerateVerdict::GenerateBaseline,
                  "mutant entry must never be regenerated as baseline: {facts:?}"
                );
              }
              assert_eq!(
                verdict == MutantGenerateVerdict::GenerateMutant,
                is_mutant_entry && has_mutant_source && mutant_differs_from_baseline && !skip_mutants
              );
              assert_eq!(
                verdict == MutantGenerateVerdict::SkipMutant,
                is_mutant_entry && !has_mutant_source && skip_mutants && !selected_by_entry_id
              );
              assert_eq!(verdict == MutantGenerateVerdict::GenerateBaseline, !is_mutant_entry && !has_mutant_source);
            }
          }
        }
      }
    }
  }

  #[test]
  fn mutant_divergence_verdict_flags_only_mutant_baseline_matches() {
    assert_eq!(
      mutant_divergence_verdict(MutantDivergenceFacts { is_mutant_entry: false, matches_baseline_trace: false }),
      MutantDivergenceVerdict::Ok
    );
    assert_eq!(
      mutant_divergence_verdict(MutantDivergenceFacts { is_mutant_entry: false, matches_baseline_trace: true }),
      MutantDivergenceVerdict::Ok
    );
    assert_eq!(
      mutant_divergence_verdict(MutantDivergenceFacts { is_mutant_entry: true, matches_baseline_trace: false }),
      MutantDivergenceVerdict::Ok
    );
    assert_eq!(
      mutant_divergence_verdict(MutantDivergenceFacts { is_mutant_entry: true, matches_baseline_trace: true }),
      MutantDivergenceVerdict::MatchesBaseline
    );
  }
}
