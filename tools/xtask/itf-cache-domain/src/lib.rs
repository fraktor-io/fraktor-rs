// SPDX-License-Identifier: Apache-2.0
//! Pure domain verdict rules for the hash-verified ITF trace cache (#2879, #2887).
//!
//! Covers:
//! - Static manifest schema validation (`validate_schema_version`, `schema_verdict`),
//! - Dual SHA-256 and `.qnt` closure verification (`closure_verdict`),
//! - ITF JSON structural validity, trace-kind correspondence, and `.qnt` symbol presence
//!   (`trace_structure_verdict`, `entry_verdict`),
//! - Fail-closed 1:1 coverage between `mbt-replays/*.json` (`job == "quint"`) targets and
//!   `itf-cache/manifest.json` (`coverage_verdict`, `manifest_gate_verdict`).
#![no_std]

/// Supported schema version of `itf-cache/manifest.json`.
pub const SCHEMA_VERSION: u32 = 1;

/// Default repository-relative path of the ITF trace cache manifest.
pub const DEFAULT_MANIFEST_REL: &str = "itf-cache/manifest.json";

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
  pub entry_id_valid: bool,
  /// `spec` is a safe repository-relative `.qnt` path.
  pub spec_path_valid: bool,
  /// `trace` is a safe repository-relative `.json` path.
  pub trace_path_valid: bool,
  /// Declared trace generation kind (`Run` or `Test`).
  pub kind: TraceKind,
  /// `test` field is present (`Some`).
  pub has_test_field: bool,
  /// `test` field is present and non-empty after trimming.
  pub has_non_empty_test_name: bool,
  /// At least one `run`-only field (`init`, `step`, or `max_steps`) is set.
  pub has_run_only_fields: bool,
  /// Whether `mbt` metadata mode is enabled on the manifest entry.
  pub mbt_enabled: bool,
  /// `qnt_closure_hash` is a 64-character lowercase hex SHA-256 string.
  pub qnt_hash_valid: bool,
  /// `itf_json_hash` is a 64-character lowercase hex SHA-256 string.
  pub itf_hash_valid: bool,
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
  pub trace_present: bool,
  /// Raw SHA-256 of the cached trace bytes equals `itf_json_hash`.
  pub hash_matches: bool,
  /// Trace bytes parse as a valid single ITF trace object or `fraktor-itf-bundle-v1` bundle.
  pub json_valid: bool,
  /// Every contained trace has a non-empty `states` array of JSON objects.
  pub has_non_empty_states: bool,
  /// Every contained trace declares `#meta.format == "ITF"` and consistent `#meta.source` (when present).
  pub meta_valid: bool,
  /// Declared manifest trace kind (`Run` or `Test`).
  pub kind: TraceKind,
  /// Declared manifest `mbt` flag.
  pub manifest_mbt: bool,
  /// Whether the trace states contain Quint `--mbt` metadata (`mbt::actionTaken`).
  pub trace_has_mbt_meta: bool,
  /// Whether the target `init`/`step` action (`Run`) or `test` run (`Test`) is declared in the `.qnt` closure.
  pub symbol_present_in_qnt: bool,
}

/// Verification verdict for the cached ITF JSON trace file and its structural/symbol validity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TraceStructureVerdict {
  /// Trace file exists, SHA-256 matches, ITF JSON structure is valid, kind matches, and symbol exists.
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
  /// Schema, `.qnt` closure, dual SHA-256, ITF structure, and `.qnt` symbol correspondence all hold.
  Pass,
  /// Static schema validation failed before any filesystem inspection.
  SchemaFailed(SchemaVerdict),
  /// Schema passed, but closure verification and/or trace verification failed.
  Failed {
    /// Verdict of `.qnt` closure verification.
    closure: ClosureVerdict,
    /// Verdict of cached ITF JSON trace verification.
    trace: TraceStructureVerdict,
  },
}

/// Pure facts for fail-closed 1:1 coverage between `mbt-replays/*.json` (`job == "quint"`) and
/// `itf-cache/manifest.json`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoverageFacts {
  /// Whether `mbt-replays/` was readable and every registration JSON parsed cleanly.
  pub replays_readable: bool,
  /// Number of distinct `spec` paths registered under `mbt-replays/*.json` with `job == "quint"`.
  pub required_targets: u32,
  /// Number of required `job == "quint"` specs that have zero entries in `itf-cache/manifest.json`.
  pub uncovered_targets: u32,
  /// Number of `itf-cache/manifest.json` entries whose `spec` is not in the required `job == "quint"` set.
  pub orphaned_entries: u32,
}

/// Verdict of the 1:1 coverage rule between `mbt-replays/*.json` and `itf-cache/manifest.json`.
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
  /// One or more `job == "quint"` specs are missing from `itf-cache/manifest.json`.
  UncoveredTargets,
  /// One or more `itf-cache/manifest.json` entries have no matching `job == "quint"` target.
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
/// `itf-cache/manifest.json`.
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

#[cfg(test)]
mod tests {
  use super::*;

  const VALID_RUN_SCHEMA: SchemaFacts = SchemaFacts {
    entry_id_valid: true,
    spec_path_valid: true,
    trace_path_valid: true,
    kind: TraceKind::Run,
    has_test_field: false,
    has_non_empty_test_name: false,
    has_run_only_fields: true,
    mbt_enabled: true,
    qnt_hash_valid: true,
    itf_hash_valid: true,
  };

  const VALID_TEST_SCHEMA: SchemaFacts = SchemaFacts {
    entry_id_valid: true,
    spec_path_valid: true,
    trace_path_valid: true,
    kind: TraceKind::Test,
    has_test_field: true,
    has_non_empty_test_name: true,
    has_run_only_fields: false,
    mbt_enabled: false,
    qnt_hash_valid: true,
    itf_hash_valid: true,
  };

  const VALID_RUN_TRACE: TraceStructureFacts = TraceStructureFacts {
    trace_present: true,
    hash_matches: true,
    json_valid: true,
    has_non_empty_states: true,
    meta_valid: true,
    kind: TraceKind::Run,
    manifest_mbt: true,
    trace_has_mbt_meta: true,
    symbol_present_in_qnt: true,
  };

  const VALID_TEST_TRACE: TraceStructureFacts = TraceStructureFacts {
    trace_present: true,
    hash_matches: true,
    json_valid: true,
    has_non_empty_states: true,
    meta_valid: true,
    kind: TraceKind::Test,
    manifest_mbt: false,
    trace_has_mbt_meta: false,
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
      entry_verdict(
        VALID_RUN_SCHEMA,
        ClosureObservation::MissingRoot,
        TraceStructureFacts { trace_present: false, ..VALID_RUN_TRACE },
      ),
      EntryVerdict::Failed { closure: ClosureVerdict::MissingQnt, trace: TraceStructureVerdict::MissingTrace }
    );
    assert_eq!(entry_verdict(VALID_RUN_SCHEMA, ClosureObservation::HashMatches, VALID_RUN_TRACE), EntryVerdict::Pass);
  }

  #[test]
  fn coverage_verdict_enforces_fail_closed_one_to_one_rule() {
    let full = CoverageFacts { replays_readable: true, required_targets: 3, uncovered_targets: 0, orphaned_entries: 0 };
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
    let full = CoverageFacts { replays_readable: true, required_targets: 2, uncovered_targets: 0, orphaned_entries: 0 };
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
}
