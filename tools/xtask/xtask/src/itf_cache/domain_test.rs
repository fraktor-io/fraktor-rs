// SPDX-License-Identifier: Apache-2.0
use std::collections::{BTreeMap, BTreeSet};

use itf_cache_domain::CoverageVerdict;

use super::{
  apply_mutant_edits, compute_qnt_closure_hash, compute_sha256_hex, compute_trace_states_fingerprint,
  is_valid_sha256_hex, verify_coverage, verify_entry, verify_manifest, Manifest, ManifestEntry, MutantEdit,
  ObservedEntry, QntClosureError, TraceKind, VerificationIssue, SCHEMA_VERSION,
};

const VALID_RUN_MBT_TRACE: &[u8] = br##"{"#meta":{"format":"ITF","source":"crates/demo/specs/model.qnt"},"states":[{"#meta":{"index":0},"mbt::actionTaken":"init","x":1}]}"##;

const VALID_TEST_TRACE: &[u8] =
  br##"{"#meta":{"format":"ITF","source":"crates/demo/specs/model.qnt"},"states":[{"#meta":{"index":0},"x":1}]}"##;

fn sample_closure(root_body: &str, imported_body: Option<&str>) -> BTreeMap<String, Vec<u8>> {
  let mut files = BTreeMap::new();
  files.insert("crates/demo/specs/model.qnt".to_owned(), root_body.as_bytes().to_vec());
  if let Some(body) = imported_body {
    files.insert("crates/demo/specs/contract.qnt".to_owned(), body.as_bytes().to_vec());
  }
  files
}

fn sample_entry(closure: &BTreeMap<String, Vec<u8>>, trace_bytes: &[u8]) -> ManifestEntry {
  ManifestEntry {
    spec:             "crates/demo/specs/model.qnt".to_owned(),
    trace:            "itf-cache/traces/demo/init.itf.json".to_owned(),
    kind:             TraceKind::Run,
    main:             None,
    init:             Some("init".to_owned()),
    step:             None,
    test:             None,
    seed:             Some("0x1".to_owned()),
    max_samples:      Some(10),
    max_steps:        Some(20),
    mbt:              true,
    mutant_edits:     Vec::new(),
    qnt_closure_hash: compute_qnt_closure_hash(closure),
    itf_json_hash:    compute_sha256_hex(trace_bytes),
  }
}

fn sample_test_entry(closure: &BTreeMap<String, Vec<u8>>, trace_bytes: &[u8]) -> ManifestEntry {
  ManifestEntry {
    spec:             "crates/demo/specs/model.qnt".to_owned(),
    trace:            "itf-cache/traces/demo/smoke.itf.json".to_owned(),
    kind:             TraceKind::Test,
    main:             None,
    init:             None,
    step:             None,
    test:             Some("smokeTest".to_owned()),
    seed:             Some("0x2".to_owned()),
    max_samples:      Some(1),
    max_steps:        None,
    mbt:              false,
    mutant_edits:     Vec::new(),
    qnt_closure_hash: compute_qnt_closure_hash(closure),
    itf_json_hash:    compute_sha256_hex(trace_bytes),
  }
}

#[test]
fn matching_hashes_and_structure_pass() {
  let closure = sample_closure("module m { action init = true action step = true }", Some("module c {}"));
  let entry = sample_entry(&closure, VALID_RUN_MBT_TRACE);
  let observed = ObservedEntry { qnt_closure: Ok(closure), trace_bytes: Some(VALID_RUN_MBT_TRACE.to_vec()) };

  assert_eq!(verify_entry("demo/init", &entry, &observed), Vec::new());
}

#[test]
fn root_qnt_edit_drift_fails() {
  let original = sample_closure("module m { pure val X = 1 action init = true action step = true }", None);
  let edited = sample_closure("module m { pure val X = 2 action init = true action step = true }", None);
  let entry = sample_entry(&original, VALID_RUN_MBT_TRACE);
  let expected_hash = entry.qnt_closure_hash.clone();
  let actual_hash = compute_qnt_closure_hash(&edited);
  let observed = ObservedEntry { qnt_closure: Ok(edited), trace_bytes: Some(VALID_RUN_MBT_TRACE.to_vec()) };

  assert_eq!(verify_entry("demo/init", &entry, &observed), vec![VerificationIssue::QntDrift {
    entry_id: "demo/init".to_owned(),
    spec:     "crates/demo/specs/model.qnt".to_owned(),
    expected: expected_hash,
    actual:   actual_hash,
  }]);
}

#[test]
fn transitive_imported_qnt_edit_drift_fails() {
  let original =
    sample_closure("module m { action init = true action step = true }", Some("module c { pure val N = 1 }"));
  let edited =
    sample_closure("module m { action init = true action step = true }", Some("module c { pure val N = 2 }"));
  let entry = sample_entry(&original, VALID_RUN_MBT_TRACE);
  let expected_hash = entry.qnt_closure_hash.clone();
  let actual_hash = compute_qnt_closure_hash(&edited);
  let observed = ObservedEntry { qnt_closure: Ok(edited), trace_bytes: Some(VALID_RUN_MBT_TRACE.to_vec()) };

  assert_eq!(verify_entry("demo/init", &entry, &observed), vec![VerificationIssue::QntDrift {
    entry_id: "demo/init".to_owned(),
    spec:     "crates/demo/specs/model.qnt".to_owned(),
    expected: expected_hash,
    actual:   actual_hash,
  }]);
}

#[test]
fn manual_itf_json_tamper_fails() {
  let closure = sample_closure("module m { action init = true action step = true }", None);
  let tampered_trace = br##"{"#meta":{"format":"ITF","source":"crates/demo/specs/model.qnt"},"states":[{"#meta":{"index":0},"mbt::actionTaken":"init","x":2}]}"##;
  let entry = sample_entry(&closure, VALID_RUN_MBT_TRACE);
  let expected_hash = entry.itf_json_hash.clone();
  let actual_hash = compute_sha256_hex(tampered_trace);
  let observed = ObservedEntry { qnt_closure: Ok(closure), trace_bytes: Some(tampered_trace.to_vec()) };

  assert_eq!(verify_entry("demo/init", &entry, &observed), vec![VerificationIssue::TraceTamper {
    entry_id: "demo/init".to_owned(),
    trace:    "itf-cache/traces/demo/init.itf.json".to_owned(),
    expected: expected_hash,
    actual:   actual_hash,
  }]);
}

#[test]
fn empty_states_invalid_meta_kind_mismatch_and_missing_symbol_fail() {
  let closure = sample_closure("module m { action init = true action step = true run smokeTest = init }", None);

  let empty_states = br##"{"#meta":{"format":"ITF","source":"crates/demo/specs/model.qnt"},"states":[]}"##;
  let entry_empty = sample_entry(&closure, empty_states);
  assert_eq!(
    verify_entry("demo/init", &entry_empty, &ObservedEntry {
      qnt_closure: Ok(closure.clone()),
      trace_bytes: Some(empty_states.to_vec()),
    }),
    vec![VerificationIssue::EmptyTraceStates {
      entry_id: "demo/init".to_owned(),
      trace:    "itf-cache/traces/demo/init.itf.json".to_owned(),
    }]
  );

  // Run entry declares mbt: true, but trace omits mbt::actionTaken.
  let entry_kind_mismatch = sample_entry(&closure, VALID_TEST_TRACE);
  let kind_issues = verify_entry("demo/init", &entry_kind_mismatch, &ObservedEntry {
    qnt_closure: Ok(closure.clone()),
    trace_bytes: Some(VALID_TEST_TRACE.to_vec()),
  });
  assert!(matches!(kind_issues.as_slice(), [VerificationIssue::TraceKindMismatch { .. }]), "{kind_issues:?}");

  // Test entry references a run symbol that is absent from the `.qnt` closure.
  let mut missing_sym_entry = sample_test_entry(&closure, VALID_TEST_TRACE);
  missing_sym_entry.test = Some("nonExistentTest".to_owned());
  assert_eq!(
    verify_entry("demo/smoke", &missing_sym_entry, &ObservedEntry {
      qnt_closure: Ok(closure),
      trace_bytes: Some(VALID_TEST_TRACE.to_vec()),
    }),
    vec![VerificationIssue::MissingSpecSymbol {
      entry_id: "demo/smoke".to_owned(),
      spec:     "crates/demo/specs/model.qnt".to_owned(),
      symbol:   "run nonExistentTest".to_owned(),
    }]
  );
}

#[test]
fn default_step_string_literal_punctuation_and_utf8_comments_handled_by_lexer() {
  // Default `step` must be declared when `entry.step` is None.
  let missing_step = sample_closure("module m { action init = true }", None);
  let entry = sample_entry(&missing_step, VALID_RUN_MBT_TRACE);
  assert_eq!(
    verify_entry("demo/init", &entry, &ObservedEntry {
      qnt_closure: Ok(missing_step),
      trace_bytes: Some(VALID_RUN_MBT_TRACE.to_vec()),
    }),
    vec![VerificationIssue::MissingSpecSymbol {
      entry_id: "demo/init".to_owned(),
      spec:     "crates/demo/specs/model.qnt".to_owned(),
      symbol:   "action step".to_owned(),
    }]
  );

  // String literal containing `"action init action step"` must NOT satisfy symbol checks.
  let string_only = sample_closure(r#"module m { pure val FAKE = "action init action step" }"#, None);
  let entry_str = sample_entry(&string_only, VALID_RUN_MBT_TRACE);
  assert_eq!(
    verify_entry("demo/init", &entry_str, &ObservedEntry {
      qnt_closure: Ok(string_only),
      trace_bytes: Some(VALID_RUN_MBT_TRACE.to_vec()),
    }),
    vec![VerificationIssue::MissingSpecSymbol {
      entry_id: "demo/init".to_owned(),
      spec:     "crates/demo/specs/model.qnt".to_owned(),
      symbol:   "action init".to_owned(),
    }]
  );

  // Punctuation between `action` and `init` must NOT satisfy symbol checks.
  let punctuated = sample_closure("module m { val x = action; init = true action step = true }", None);
  let entry_punct = sample_entry(&punctuated, VALID_RUN_MBT_TRACE);
  assert_eq!(
    verify_entry("demo/init", &entry_punct, &ObservedEntry {
      qnt_closure: Ok(punctuated),
      trace_bytes: Some(VALID_RUN_MBT_TRACE.to_vec()),
    }),
    vec![VerificationIssue::MissingSpecSymbol {
      entry_id: "demo/init".to_owned(),
      spec:     "crates/demo/specs/model.qnt".to_owned(),
      symbol:   "action init".to_owned(),
    }]
  );

  // Non-ASCII UTF-8 comments must not corrupt lexing or hide real declarations.
  let utf8_comments = sample_closure(
    "// 日本語コメント: action fake\n/* ブロックコメント: action missing */\nmodule m {\n  action init = true\n  \
     action step = true\n}\n",
    None,
  );
  let entry_utf8 = sample_entry(&utf8_comments, VALID_RUN_MBT_TRACE);
  assert_eq!(
    verify_entry("demo/init", &entry_utf8, &ObservedEntry {
      qnt_closure: Ok(utf8_comments),
      trace_bytes: Some(VALID_RUN_MBT_TRACE.to_vec()),
    }),
    Vec::new()
  );
}

#[test]
fn non_string_meta_source_and_mixed_state_mbt_metadata_are_rejected() {
  let closure = sample_closure("module m { action init = true action step = true }", None);

  for bad_source in [
    br##"{"#meta":{"format":"ITF","source":123},"states":[{"#meta":{"index":0},"mbt::actionTaken":"init","x":1}]}"##
      .as_slice(),
    br##"{"#meta":{"format":"ITF","source":null},"states":[{"#meta":{"index":0},"mbt::actionTaken":"init","x":1}]}"##
      .as_slice(),
  ] {
    let entry = sample_entry(&closure, bad_source);
    let issues = verify_entry("demo/init", &entry, &ObservedEntry {
      qnt_closure: Ok(closure.clone()),
      trace_bytes: Some(bad_source.to_vec()),
    });
    assert!(
      matches!(issues.as_slice(), [VerificationIssue::InvalidTraceMeta { detail, .. }] if detail.contains("must be a string")),
      "expected InvalidTraceMeta for non-string #meta.source: {issues:?}"
    );
  }

  let mixed_states_drop = br##"{"#meta":{"format":"ITF","source":"crates/demo/specs/model.qnt"},"states":[{"#meta":{"index":0},"mbt::actionTaken":"init","x":1},{"#meta":{"index":1},"x":2}]}"##;
  let entry_drop = sample_entry(&closure, mixed_states_drop);
  let issues_drop = verify_entry("demo/init", &entry_drop, &ObservedEntry {
    qnt_closure: Ok(closure.clone()),
    trace_bytes: Some(mixed_states_drop.to_vec()),
  });
  assert!(
    matches!(issues_drop.as_slice(), [VerificationIssue::InvalidTraceMeta { detail, .. }] if detail.contains("mixes states")),
    "expected InvalidTraceMeta when later state omits mbt::actionTaken: {issues_drop:?}"
  );

  let mixed_states_add = br##"{"#meta":{"format":"ITF","source":"crates/demo/specs/model.qnt"},"states":[{"#meta":{"index":0},"x":1},{"#meta":{"index":1},"mbt::actionTaken":"step","x":2}]}"##;
  let entry_add = sample_entry(&closure, mixed_states_add);
  let issues_add = verify_entry("demo/init", &entry_add, &ObservedEntry {
    qnt_closure: Ok(closure),
    trace_bytes: Some(mixed_states_add.to_vec()),
  });
  assert!(
    matches!(issues_add.as_slice(), [VerificationIssue::InvalidTraceMeta { detail, .. }] if detail.contains("mixes states")),
    "expected InvalidTraceMeta when later state adds mbt::actionTaken: {issues_add:?}"
  );
}

#[test]
fn missing_qnt_and_missing_trace_both_report_distinct_issues() {
  let closure = sample_closure("module m { action init = true action step = true }", None);
  let entry = sample_entry(&closure, VALID_RUN_MBT_TRACE);
  let observed =
    ObservedEntry { qnt_closure: Err(QntClosureError::MissingRoot { spec: entry.spec.clone() }), trace_bytes: None };

  assert_eq!(verify_entry("demo/init", &entry, &observed), vec![
    VerificationIssue::MissingQnt { entry_id: "demo/init".to_owned(), spec: entry.spec.clone() },
    VerificationIssue::MissingTrace { entry_id: "demo/init".to_owned(), trace: entry.trace.clone() },
  ]);
}

#[test]
fn missing_imported_qnt_fails() {
  let closure = sample_closure("module m { action init = true action step = true }", Some("module c {}"));
  let entry = sample_entry(&closure, VALID_RUN_MBT_TRACE);
  let observed = ObservedEntry {
    qnt_closure: Err(QntClosureError::MissingImport {
      from_spec: entry.spec.clone(),
      missing:   "crates/demo/specs/contract.qnt".to_owned(),
    }),
    trace_bytes: Some(VALID_RUN_MBT_TRACE.to_vec()),
  };

  assert_eq!(verify_entry("demo/init", &entry, &observed), vec![VerificationIssue::MissingImport {
    entry_id:  "demo/init".to_owned(),
    from_spec: entry.spec.clone(),
    missing:   "crates/demo/specs/contract.qnt".to_owned(),
  }]);
}

#[test]
fn coverage_enforces_one_to_one_when_required() {
  let closure = sample_closure("module m { action init = true action step = true }", None);
  let entry = sample_entry(&closure, VALID_RUN_MBT_TRACE);
  let manifest =
    Manifest { schema_version: SCHEMA_VERSION, entries: BTreeMap::from([("demo/init".to_owned(), entry)]) };

  let exact = BTreeSet::from(["crates/demo/specs/model.qnt".to_owned()]);
  let (_, verdict, issues) = verify_coverage(&manifest, Ok(&exact), true);
  assert_eq!(verdict, CoverageVerdict::Covered);
  assert!(issues.is_empty());

  let with_uncovered =
    BTreeSet::from(["crates/demo/specs/model.qnt".to_owned(), "crates/demo/specs/other.qnt".to_owned()]);
  let (_, verdict, issues) = verify_coverage(&manifest, Ok(&with_uncovered), true);
  assert_eq!(verdict, CoverageVerdict::UncoveredTargets);
  assert_eq!(issues, vec![VerificationIssue::UncoveredTarget { spec: "crates/demo/specs/other.qnt".to_owned() }]);

  let different = BTreeSet::from(["crates/demo/specs/other.qnt".to_owned()]);
  let (_, verdict, issues) = verify_coverage(&manifest, Ok(&different), true);
  assert_eq!(verdict, CoverageVerdict::UncoveredAndOrphaned);
  assert_eq!(issues, vec![
    VerificationIssue::UncoveredTarget { spec: "crates/demo/specs/other.qnt".to_owned() },
    VerificationIssue::OrphanedEntry {
      entry_id: "demo/init".to_owned(),
      spec:     "crates/demo/specs/model.qnt".to_owned(),
    },
  ]);

  let (_, verdict, issues) = verify_coverage(&manifest, Err("io error"), true);
  assert_eq!(verdict, CoverageVerdict::ReplaysUnreadable);
  assert_eq!(issues, vec![VerificationIssue::UnreadableReplays { detail: "io error".to_owned() }]);

  let (_, verdict, issues) = verify_coverage(&manifest, Err("io error"), false);
  assert_eq!(verdict, CoverageVerdict::NotRequired);
  assert!(issues.is_empty());
}

#[test]
fn closure_hash_framing_prevents_boundary_collisions() {
  let mut left = BTreeMap::new();
  left.insert("a".to_owned(), b"bc".to_vec());
  let mut right = BTreeMap::new();
  right.insert("ab".to_owned(), b"c".to_vec());
  assert_ne!(compute_qnt_closure_hash(&left), compute_qnt_closure_hash(&right));
}

#[test]
fn unsupported_schema_version_fails_closed() {
  let manifest = Manifest { schema_version: SCHEMA_VERSION + 1, entries: BTreeMap::new() };
  assert_eq!(verify_manifest(&manifest, &BTreeMap::new()), vec![VerificationIssue::InvalidSchemaVersion {
    found: SCHEMA_VERSION + 1,
  }]);
}

#[test]
fn sha256_validator_rejects_uppercase_and_short_digests() {
  let valid = compute_sha256_hex(b"hello");
  assert!(is_valid_sha256_hex(&valid));
  assert!(!is_valid_sha256_hex(&valid.to_ascii_uppercase()));
  assert!(!is_valid_sha256_hex(&valid[..63]));
}

#[test]
fn closure_hash_matches_golden_cross_crate_vector() {
  // Mirrors `qnt_closure_test::closure_hash_matches_golden_cross_crate_vector` in
  // `tools/fraktor-testkit-itf` so both implementations remain byte-for-byte identical.
  let mut files = BTreeMap::new();
  files.insert("crates/demo/specs/dep.qnt".to_owned(), b"module dep { pure val K = 1 }\n".to_vec());
  files.insert("crates/demo/specs/root.qnt".to_owned(), b"module root { import dep.* from \"./dep\" }\n".to_vec());
  assert_eq!(compute_qnt_closure_hash(&files), "1533cb13872d2edd75d27fa8c341d3aa3964da519b11168e852c3429a98aec04");
}

#[test]
fn composite_any_step_and_run_match_patterns_are_verified() {
  let closure = sample_closure(
    "module m { action init = true action settledStep = true action bugStep = true run bugAlphaTest = true run directUserTest = true }",
    None,
  );

  let mut any_ok = sample_entry(&closure, VALID_RUN_MBT_TRACE);
  any_ok.step = Some("any { settledStep, bugStep }".to_owned());
  assert!(verify_entry("demo/any_ok", &any_ok, &ObservedEntry {
    qnt_closure: Ok(closure.clone()),
    trace_bytes: Some(VALID_RUN_MBT_TRACE.to_vec()),
  })
  .is_empty());

  let mut any_missing = sample_entry(&closure, VALID_RUN_MBT_TRACE);
  any_missing.step = Some("any { settledStep, nonexistentStep }".to_owned());
  assert_eq!(
    verify_entry("demo/any_missing", &any_missing, &ObservedEntry {
      qnt_closure: Ok(closure.clone()),
      trace_bytes: Some(VALID_RUN_MBT_TRACE.to_vec()),
    }),
    vec![VerificationIssue::MissingSpecSymbol {
      entry_id: "demo/any_missing".to_owned(),
      spec:     "crates/demo/specs/model.qnt".to_owned(),
      symbol:   "action nonexistentStep".to_owned(),
    }]
  );

  let mut wildcard_ok = sample_test_entry(&closure, VALID_TEST_TRACE);
  wildcard_ok.test = Some("bug.*Test".to_owned());
  assert!(verify_entry("demo/wildcard_ok", &wildcard_ok, &ObservedEntry {
    qnt_closure: Ok(closure.clone()),
    trace_bytes: Some(VALID_TEST_TRACE.to_vec()),
  })
  .is_empty());

  let mut alt_ok = sample_test_entry(&closure, VALID_TEST_TRACE);
  alt_ok.test = Some("(directUser|other)Test".to_owned());
  assert!(verify_entry("demo/alt_ok", &alt_ok, &ObservedEntry {
    qnt_closure: Ok(closure.clone()),
    trace_bytes: Some(VALID_TEST_TRACE.to_vec()),
  })
  .is_empty());

  let mut alt_miss = sample_test_entry(&closure, VALID_TEST_TRACE);
  alt_miss.test = Some("(missingA|missingB)Test".to_owned());
  assert_eq!(
    verify_entry("demo/alt_miss", &alt_miss, &ObservedEntry {
      qnt_closure: Ok(closure),
      trace_bytes: Some(VALID_TEST_TRACE.to_vec()),
    }),
    vec![VerificationIssue::MissingSpecSymbol {
      entry_id: "demo/alt_miss".to_owned(),
      spec:     "crates/demo/specs/model.qnt".to_owned(),
      symbol:   "run (missingA|missingB)Test".to_owned(),
    }]
  );
}

#[test]
fn apply_mutant_edits_validates_target_uniqueness_and_non_triviality() {
  let closure = sample_closure(
    "module m { pure val X = 1 action init = true action step = true }",
    Some("module c { pure val LIMIT = 2 }"),
  );

  // Unique edit on root spec succeeds.
  let mutated_root = apply_mutant_edits("crates/demo/specs/model.qnt", &closure, &[MutantEdit {
    find:    "X = 1".to_owned(),
    replace: "X = 9".to_owned(),
    file:    None,
  }])
  .expect("apply unique root edit");
  assert!(std::str::from_utf8(&mutated_root["crates/demo/specs/model.qnt"]).expect("utf8").contains("X = 9"));
  assert_ne!(mutated_root, closure);

  // Unique edit on transitive imported file succeeds.
  let mutated_import = apply_mutant_edits("crates/demo/specs/model.qnt", &closure, &[MutantEdit {
    find:    "LIMIT = 2".to_owned(),
    replace: "LIMIT = 99".to_owned(),
    file:    Some("crates/demo/specs/contract.qnt".to_owned()),
  }])
  .expect("apply unique imported file edit");
  assert!(std::str::from_utf8(&mutated_import["crates/demo/specs/contract.qnt"]).expect("utf8").contains("LIMIT = 99"));

  // Reject empty edits, empty find, no-op, unsafe path, out-of-closure, 0 matches, >1 matches, and
  // cancelling edits.
  assert!(apply_mutant_edits("crates/demo/specs/model.qnt", &closure, &[]).is_err());
  assert!(apply_mutant_edits("crates/demo/specs/model.qnt", &closure, &[MutantEdit {
    find:    String::new(),
    replace: "x".to_owned(),
    file:    None,
  }])
  .is_err());
  assert!(apply_mutant_edits("crates/demo/specs/model.qnt", &closure, &[MutantEdit {
    find:    "X = 1".to_owned(),
    replace: "X = 1".to_owned(),
    file:    None,
  }])
  .is_err());
  assert!(apply_mutant_edits("crates/demo/specs/model.qnt", &closure, &[MutantEdit {
    find:    "X = 1".to_owned(),
    replace: "X = 2".to_owned(),
    file:    Some("../escape.qnt".to_owned()),
  }])
  .is_err());
  assert!(apply_mutant_edits("crates/demo/specs/model.qnt", &closure, &[MutantEdit {
    find:    "X = 1".to_owned(),
    replace: "X = 2".to_owned(),
    file:    Some("crates/demo/specs/unknown.qnt".to_owned()),
  }])
  .is_err());
  assert!(apply_mutant_edits("crates/demo/specs/model.qnt", &closure, &[MutantEdit {
    find:    "NOT_PRESENT".to_owned(),
    replace: "X = 2".to_owned(),
    file:    None,
  }])
  .is_err());
  assert!(apply_mutant_edits("crates/demo/specs/model.qnt", &closure, &[MutantEdit {
    find:    "action".to_owned(),
    replace: "def".to_owned(),
    file:    None,
  }])
  .is_err());
  let cancelling = apply_mutant_edits("crates/demo/specs/model.qnt", &closure, &[
    MutantEdit { find: "X = 1".to_owned(), replace: "X = 9".to_owned(), file: None },
    MutantEdit { find: "X = 9".to_owned(), replace: "X = 1".to_owned(), file: None },
  ]);
  assert!(cancelling.unwrap_err().contains("[MUTANT_SPEC_UNCHANGED]"));
}

#[test]
fn apply_mutant_edits_names_the_first_objection() {
  let root = "crates/demo/specs/model.qnt";
  let mut closure = sample_closure("module m { pure val X = 1 action init = true action step = true }", None);
  closure.insert("crates/demo/specs/binary.qnt".to_owned(), vec![0xff]);
  let edit = |find: &str, replace: &str, file: Option<&str>| MutantEdit {
    find:    find.to_owned(),
    replace: replace.to_owned(),
    file:    file.map(str::to_owned),
  };
  let refusal = |edits: &[MutantEdit]| apply_mutant_edits(root, &closure, edits).expect_err("refuse the edits");

  assert_eq!(refusal(&[]), "mutant edits list must contain at least one edit");
  // Each edit also has the objections of the edits after it, as far as they can occur together.
  let cases = [
    (edit("", "", Some("../escape.qnt")), "has an empty `find` string"),
    (edit("absent", "absent", Some("../escape.qnt")), "is a no-op (`find` equals `replace`)"),
    (edit("absent", "x", Some("../escape.qnt")), "targets unsafe or non-.qnt path `../escape.qnt`"),
    (edit("absent", "x", Some("crates/demo/README.md")), "targets unsafe or non-.qnt path `crates/demo/README.md`"),
    (
      edit("absent", "x", Some("other.qnt")),
      "targets `other.qnt`, which is not in `crates/demo/specs/model.qnt` closure",
    ),
    (
      edit("absent", "x", Some("crates/demo/specs/binary.qnt")),
      "target `crates/demo/specs/binary.qnt` is not valid UTF-8: invalid utf-8 sequence of 1 bytes from index 0",
    ),
    (edit("absent", "x", None), "did not match in `crates/demo/specs/model.qnt`"),
    (edit("action", "x", None), "matched 2 times in `crates/demo/specs/model.qnt` (must match exactly once)"),
  ];
  for (refused, objection) in cases {
    // The first edit applies, so the number in the message is that of the refused edit.
    let edits = [edit("X = 1", "X = 9", None), refused];
    assert_eq!(refusal(&edits), format!("mutant edit #1 {objection}"));
  }
  assert_eq!(
    refusal(&[edit("X = 1", "X = 9", None), edit("X = 9", "X = 1", None)]),
    "[MUTANT_SPEC_UNCHANGED] applying 2 mutant edit(s) left `crates/demo/specs/model.qnt` closure unchanged"
  );
}

#[test]
fn verify_manifest_catches_mutant_matching_baseline_by_hash_or_semantic_states() {
  let closure = sample_closure("module m { action init = true action step = true run smokeTest = init }", None);
  let baseline_trace = VALID_TEST_TRACE;
  let diverging_mutant_trace =
    br##"{"#meta":{"format":"ITF","source":"crates/demo/specs/model.qnt"},"states":[{"#meta":{"index":0},"x":99}]}"##;
  let timestamp_shifted_baseline_trace = br##"{"#meta":{"format":"ITF","source":"crates/demo/specs/model.qnt","timestamp":12345,"description":"regenerated"},"states":[{"#meta":{"index":0},"x":1}]}"##;

  assert_eq!(
    compute_trace_states_fingerprint(baseline_trace),
    compute_trace_states_fingerprint(timestamp_shifted_baseline_trace)
  );
  assert_ne!(
    compute_trace_states_fingerprint(baseline_trace),
    compute_trace_states_fingerprint(diverging_mutant_trace)
  );

  let base_entry = sample_test_entry(&closure, baseline_trace);

  // 1. Diverging mutant trace passes cleanly.
  let mut diverging_entry = sample_test_entry(&closure, diverging_mutant_trace);
  diverging_entry.trace = "itf-cache/traces/demo/mutant/bug.itf.json".to_owned();
  let manifest_ok = Manifest {
    schema_version: SCHEMA_VERSION,
    entries:        BTreeMap::from([
      ("demo/smoke".to_owned(), base_entry.clone()),
      ("demo/mutant/bug".to_owned(), diverging_entry),
    ]),
  };
  let obs_ok = BTreeMap::from([
    ("demo/smoke".to_owned(), ObservedEntry {
      qnt_closure: Ok(closure.clone()),
      trace_bytes: Some(baseline_trace.to_vec()),
    }),
    ("demo/mutant/bug".to_owned(), ObservedEntry {
      qnt_closure: Ok(closure.clone()),
      trace_bytes: Some(diverging_mutant_trace.to_vec()),
    }),
  ]);
  assert_eq!(verify_manifest(&manifest_ok, &obs_ok), Vec::new());

  // 2. Mutant trace overwritten with exact baseline bytes fails with MutantMatchesBaseline.
  let mut exact_overwrite = sample_test_entry(&closure, baseline_trace);
  exact_overwrite.trace = "itf-cache/traces/demo/mutant/bug.itf.json".to_owned();
  let manifest_exact = Manifest {
    schema_version: SCHEMA_VERSION,
    entries:        BTreeMap::from([
      ("demo/smoke".to_owned(), base_entry.clone()),
      ("demo/mutant/bug".to_owned(), exact_overwrite),
    ]),
  };
  let obs_exact = BTreeMap::from([
    ("demo/smoke".to_owned(), ObservedEntry {
      qnt_closure: Ok(closure.clone()),
      trace_bytes: Some(baseline_trace.to_vec()),
    }),
    ("demo/mutant/bug".to_owned(), ObservedEntry {
      qnt_closure: Ok(closure.clone()),
      trace_bytes: Some(baseline_trace.to_vec()),
    }),
  ]);
  assert_eq!(verify_manifest(&manifest_exact, &obs_exact), vec![VerificationIssue::MutantMatchesBaseline {
    entry_id:          "demo/mutant/bug".to_owned(),
    baseline_entry_id: "demo/smoke".to_owned(),
    trace:             "itf-cache/traces/demo/mutant/bug.itf.json".to_owned(),
  }]);

  // 3. Mutant trace overwritten with timestamp-shifted baseline trace (different raw hash, same
  // semantic states) ALSO fails with MutantMatchesBaseline.
  let mut shifted_overwrite = sample_test_entry(&closure, timestamp_shifted_baseline_trace);
  shifted_overwrite.trace = "itf-cache/traces/demo/mutant/bug.itf.json".to_owned();
  let manifest_shifted = Manifest {
    schema_version: SCHEMA_VERSION,
    entries:        BTreeMap::from([
      ("demo/smoke".to_owned(), base_entry),
      ("demo/mutant/bug".to_owned(), shifted_overwrite),
    ]),
  };
  let obs_shifted = BTreeMap::from([
    ("demo/smoke".to_owned(), ObservedEntry {
      qnt_closure: Ok(closure.clone()),
      trace_bytes: Some(baseline_trace.to_vec()),
    }),
    ("demo/mutant/bug".to_owned(), ObservedEntry {
      qnt_closure: Ok(closure),
      trace_bytes: Some(timestamp_shifted_baseline_trace.to_vec()),
    }),
  ]);
  assert_eq!(verify_manifest(&manifest_shifted, &obs_shifted), vec![VerificationIssue::MutantMatchesBaseline {
    entry_id:          "demo/mutant/bug".to_owned(),
    baseline_entry_id: "demo/smoke".to_owned(),
    trace:             "itf-cache/traces/demo/mutant/bug.itf.json".to_owned(),
  }]);
}

#[test]
fn verify_manifest_reports_a_sibling_baseline_that_cannot_be_compared() {
  let closure = sample_closure("module m { action init = true action step = true run smokeTest = init }", None);
  let mutant_trace =
    br##"{"#meta":{"format":"ITF","source":"crates/demo/specs/model.qnt"},"states":[{"#meta":{"index":0},"x":99}]}"##;
  let manifest = Manifest {
    schema_version: SCHEMA_VERSION,
    entries:        BTreeMap::from([
      ("demo/smoke".to_owned(), sample_test_entry(&closure, VALID_TEST_TRACE)),
      ("demo/mutant/bug".to_owned(), sample_test_entry(&closure, mutant_trace)),
    ]),
  };
  let broken: [Option<&[u8]>; 5] =
    [None, Some(b"not json"), Some(b"{}"), Some(br#"{"states":[]}"#), Some(br#"{"states":1}"#)];

  for baseline_bytes in broken {
    let observe =
      |bytes: Option<&[u8]>| ObservedEntry { qnt_closure: Ok(closure.clone()), trace_bytes: bytes.map(<[u8]>::to_vec) };
    let observations = BTreeMap::from([
      ("demo/smoke".to_owned(), observe(baseline_bytes)),
      ("demo/mutant/bug".to_owned(), observe(Some(mutant_trace))),
    ]);
    let issues = verify_manifest(&manifest, &observations);
    assert!(
      issues.iter().any(|issue| matches!(
        issue,
        VerificationIssue::UnverifiableBaseline { entry_id, baseline_entry_id, .. }
          if entry_id == "demo/mutant/bug" && baseline_entry_id == "demo/smoke"
      )),
      "{baseline_bytes:?}: {issues:?}"
    );
  }
}
