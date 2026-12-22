// SPDX-License-Identifier: Apache-2.0
//! Full parity integration test suite for `xtask public-api-coverage` (#1909, #1741),
//! ported 1:1 from `scripts/check_public_api_verif_coverage_test.py`.
#[path = "public_api_coverage/fixture.rs"]
mod fixture;

use std::fs;

use fixture::{CoverageFixture, BASELINE, BASE_API, EVIDENCE, FIXTURE, LEAN, LEDGER, LIB, PBT, REPLAY, SPEC};
use serde_json::{json, Value};

#[test]
fn registered_inventory_passes() {
  let fx = CoverageFixture::new();
  let stdout = fx.assert_passes();
  assert!(stdout.contains("1 API"), "{stdout}");
}

#[test]
fn inventory_flag_prints_json_locations() {
  let fx = CoverageFixture::new();
  let out = fx.run_gate(&["--inventory"]);
  assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
  let parsed: Value = serde_json::from_slice(&out.stdout).expect("valid inventory JSON");
  assert!(parsed.get(BASE_API).is_some(), "missing {BASE_API} in {parsed}");
}

#[test]
fn quint_run_can_be_cited_as_evidence() {
  let mut fx = CoverageFixture::new();
  fx.write(SPEC, "module counter {\n  action step = true\n  run observesZero = step\n}\n");
  fx.profile["quint"] = json!([format!("{SPEC}#observesZero")]);
  fx.write_profile(fx.profile.clone());
  fx.assert_passes();
  fx.write(SPEC, "module counter {\n  action step = true\n  // run observesZero = step\n}\n");
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "Quint declaration `observesZero` not found"]);
}

#[test]
fn unregistered_public_declarations_fail_with_location_and_fix() {
  let fx = CoverageFixture::new();
  let cases = [
    ("pub fn run() {}", "pub fn demo::run()"),
    ("pub struct Item;", "pub struct demo::Item"),
    ("pub enum Mode { On }", "pub enum demo::Mode"),
    ("pub trait Start { fn start(&self); }", "pub trait demo::Start"),
    ("pub mod child {}", "pub mod demo::child"),
    ("pub type Count = u8;", "pub type demo::Count = u8"),
  ];
  for (declaration, api) in cases {
    fx.write(LIB, &format!("pub fn count() -> u8 {{ 0 }}\n{declaration}\n"));
    fx.assert_rejected(&["[UNREGISTERED_API]", &format!("{LIB}:2"), api, LEDGER]);
  }
}

#[test]
fn unregistered_inherent_method_of_reexport_fails() {
  let fx = CoverageFixture::new();
  fx.write(LIB, "pub fn count() -> u8 { 0 }\nmod widget;\npub use widget::Widget;\n");
  let widget = "crates/demo/src/widget.rs";
  fx.write(widget, "pub struct Widget;\nimpl Widget { pub fn new() -> Self { Self } }\n");
  fx.write(LEDGER, &format!("api\tprofile\n{BASE_API}\tcounter\npub struct demo::Widget\tcounter\n"));
  fx.assert_rejected(&["[UNREGISTERED_API]", &format!("{widget}:2"), "pub fn demo::Widget::new() -> Self"]);
}

#[test]
fn each_missing_evidence_file_fails() {
  let fx = CoverageFixture::new();
  for path in [SPEC, REPLAY, PBT, LEAN] {
    let contents = fx.read(path);
    fs::remove_file(fx.root().join(path)).unwrap();
    fx.assert_rejected(&["[BROKEN_EVIDENCE]", path]);
    fx.write(path, &contents);
  }
}

#[test]
fn lean_file_outside_every_target_file_fails() {
  let fx = CoverageFixture::new();
  fx.write(
    "tools/lean/targets/Counter.json",
    &json!({"rust_paths": [], "lean_paths": ["tools/lean/Other.lean"]}).to_string(),
  );
  fx.assert_rejected(&[
    "[BROKEN_EVIDENCE]",
    &format!("`{LEAN}` is in no lean_paths of tools/lean/targets/<Name>.json"),
  ]);
}

#[test]
fn lean_evidence_accepts_qualified_admit() {
  let fx = CoverageFixture::new();
  fx.write(
    LEAN,
    "def CircuitBreaker.admit : Nat := 0\n\
     theorem count_eq_zero : CircuitBreaker.admit = 0 := by simp [CircuitBreaker.admit]\n",
  );
  fx.assert_passes();
}

#[test]
fn lean_evidence_accepts_keywords_in_literals_and_names() {
  let fx = CoverageFixture::new();
  fx.write(
    LEAN,
    "def «admit» : Nat := 0\n\
     def admit' : Nat := 0\n\
     def Nat.admit (n : Nat) : Nat := n\n\
     def sorry₂ : Nat := 0\n\
     def «axiom» : Nat := 0\n\
     def «quote\"» : Nat := 0\n\
     \n\
     theorem count_eq_zero : «admit» + admit' + Nat.admit (0 : Nat) + sorry₂ + «axiom» + «quote\"» = 0 := by\n\
       let _text := \"-- axiom; /- sorry; \\\"admit\\\"\"\n\
       let _raw := r#\"sorry \"admit\" axiom\"#\n\
       let _message := s! \"sorry admit axiom {«admit»}\"\n\
       /- sorry /- admit -/ axiom -/\n\
       rfl -- admit\n",
  );
  fx.assert_passes();
}

#[test]
fn lean_evidence_rejects_incomplete_proofs() {
  let fx = CoverageFixture::new();
  let cases = [
    ("", "by admit", "admit"),
    ("", "by .admit", "admit"),
    ("", "sorry", "sorry"),
    ("", "by\n  let _message := s! \"{(by sorry : Nat)}\"\n  rfl", "sorry"),
    (
      "import Lean\nmacro \"describe!\" s:interpolatedStr(term) : term => `(s! $s)\n",
      "by\n  let _message := describe! \"{(by sorry : Nat)}\"\n  rfl",
      "ambiguous string interpolation",
    ),
    ("", "_root_.«sorryAx» _ true", "sorryAx"),
    ("private axiom «zero proof» : (0 : Nat) = 0\n", "«zero proof»", "axiom"),
  ];
  for (prelude, proof, keyword) in cases {
    fx.write(LEAN, &format!("{prelude}theorem count_eq_zero : (0 : Nat) = 0 := {proof}\n"));
    fx.assert_rejected(&["[BROKEN_EVIDENCE]", &format!("{LEAN}#count_eq_zero"), &format!("contains {keyword}")]);
  }
}

#[test]
fn lean_evidence_rejects_a_theorem_name_in_a_string() {
  let fx = CoverageFixture::new();
  fx.write(LEAN, "def text := r#\"\ntheorem count_eq_zero : 0 = 0 := rfl\n\"#\n");
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", &format!("{LEAN}#count_eq_zero"), "not found"]);
}

#[test]
fn unreadable_target_file_fails() {
  let fx = CoverageFixture::new();
  fx.write(
    "tools/lean/targets/Counter.json",
    &json!({"lake_target": "Counter", "rust_paths": [], "lean_paths": [LEAN]}).to_string(),
  );
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "tools/lean/targets/Counter.json: unknown keys ['lake_target']"]);
}

#[test]
fn missing_named_evidence_fails_even_if_files_exist() {
  let fx = CoverageFixture::new();
  let cases = [
    ("quint", format!("{SPEC}#missing_action")),
    ("pbt", format!("{PBT}#missing_property")),
    ("lean", format!("{LEAN}#missing_theorem")),
  ];
  for (axis, reference) in cases {
    let mut profile = fx.profile.clone();
    profile[axis] = json!([reference]);
    fx.write_profile(profile);
    fx.assert_rejected(&["[BROKEN_EVIDENCE]", &reference]);
  }
}

#[test]
fn blank_exclusion_reason_fails() {
  let fx = CoverageFixture::new();
  fx.write_profile(json!({"exclude": "pure-dto-accessor", "reason": "  "}));
  fx.assert_rejected(&["[INVALID_PROFILE]", EVIDENCE, "non-empty reason"]);
}

#[test]
fn duplicate_json_key_in_profiles_is_rejected() {
  let fx = CoverageFixture::new();
  fx.write(EVIDENCE, r#"{"counter": {"exclude": "pure-dto-accessor", "reason": "a", "reason": "b"}}"#);
  fx.assert_rejected(&["duplicate JSON key `reason`"]);
}

#[test]
fn namespace_exclusion_cannot_cover_a_function() {
  let fx = CoverageFixture::new();
  fx.write_profile(json!({"exclude": "reexport-facade", "reason": "Only declares the public namespace."}));
  fx.assert_rejected(&["[INVALID_EXCLUSION]", BASE_API, "reexport-facade"]);
}

#[test]
fn stale_deleted_api_fails() {
  let fx = CoverageFixture::new();
  fx.write(LIB, "fn count() -> u8 { 0 }\n");
  fx.assert_rejected(&["[STALE_API]", BASE_API, LEDGER, "Remove"]);
}

#[test]
fn new_api_cannot_be_registered_as_an_existing_gap() {
  let fx = CoverageFixture::new();
  fx.write_profile(json!({"exclude": "baseline-gap", "reason": "Existing gaps remain visible.", "priority": 1}));
  fx.assert_rejected(&["[INVALID_EXCLUSION]", BASE_API, "reserved for the initial inventory"]);
}

#[test]
fn the_initial_gap_snapshot_cannot_be_extended() {
  let fx = CoverageFixture::new();
  fx.write(BASELINE, "new entry\n");
  fx.assert_rejected(&[BASELINE, "initial gap snapshot changed"]);
}

#[test]
fn a_single_assertion_is_not_a_property_test() {
  let fx = CoverageFixture::new();
  fx.write(PBT, "#[test]\nfn count_stays_bounded() { assert!(demo::count() <= 1); }\n");
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "must iterate and check property cases"]);
}

#[test]
fn a_check_outside_the_case_loop_is_not_a_property_test() {
  let fx = CoverageFixture::new();
  fx.write(
    PBT,
    "#[test]\nfn count_stays_bounded() { for _ in 0..50 { demo::count(); } assert!(demo::count() <= 1); }\n",
  );
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "must iterate and check property cases"]);
}

#[test]
fn missing_negative_control_fails() {
  let mut fx = CoverageFixture::new();
  fx.replays.get_mut("counter").unwrap()["negative_controls"] = json!([]);
  fx.write_replays();
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "MISSING_NEGATIVE_CONTROL", "mbt-replays/counter.json"]);
}

#[test]
fn smoke_test_does_not_inherit_an_unrelated_replays_fixture() {
  let fx = CoverageFixture::new();
  let body =
    fx.read(REPLAY).replace("fn replay_counter() { traces(); }", "fn replay_counter() { assert_eq!(count(), 0); }");
  fx.write(REPLAY, &body);
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "replay_counter", "does not read", FIXTURE]);
}

#[test]
fn named_mbt_config_reads_a_const_spec() {
  let mut fx = CoverageFixture::new();
  fx.use_named_config_replay("specs/counter.qnt");
  fx.assert_passes();
}

#[test]
fn named_mbt_config_does_not_read_the_run_name_as_a_spec() {
  let mut fx = CoverageFixture::new();
  fx.use_named_config_replay("specs/other.qnt");
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "replay_counter", "does not read Quint trace", SPEC]);
}

#[test]
fn a_relative_spec_path_from_the_crate_reads_the_trace() {
  let mut fx = CoverageFixture::new();
  fx.use_quint_connect_replay("\"specs/counter.qnt\"");
  fx.assert_passes();
}

#[test]
fn a_spec_string_outside_the_replay_call_does_not_count() {
  let mut fx = CoverageFixture::new();
  fx.use_quint_connect_replay("\"crates/demo/specs/other.qnt\"");
  let extra = format!("{}const UNUSED: &str = \"{SPEC}\";\n", fx.read(REPLAY));
  fx.write(REPLAY, &extra);
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "replay_counter", "does not read Quint trace", SPEC]);
}

#[test]
fn a_char_literal_parenthesis_does_not_end_the_replay_call() {
  let mut fx = CoverageFixture::new();
  fx.use_quint_connect_replay("&format!(\"case{}\", ')'), \"specs/counter.qnt\"");
  fx.assert_passes();
}

#[test]
fn a_spec_path_from_another_directory_than_the_package_root_does_not_count() {
  let mut fx = CoverageFixture::new();
  fx.use_quint_connect_replay("\"../specs/counter.qnt\"");
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "replay_counter", "does not read Quint trace", SPEC]);
}

#[test]
fn generic_assert_rejects_mutants_with_quoted_spec_reads_the_trace() {
  let mut fx = CoverageFixture::new();
  fx.use_quint_connect_replay("\"specs/counter.qnt\"");
  fx.write(
    REPLAY,
    "use demo::count;\n\
     fn run_mbt(spec: &str, other: &str) {\n\
       quint_connect::runner::run_test(spec, other);\n\
       for row in [0_u8] { assert_eq!(row, count()); }\n\
     }\n\
     #[test]\nfn replay_counter() { run_mbt(\"specs/counter.qnt\", \"\"); }\n\
     #[test]\nfn rejects_broken_counter() { assert_rejects_mutants::<CounterDriver>(\"specs/counter.qnt\"); }\n",
  );
  fx.assert_passes();
}

#[test]
fn generic_assert_rejects_mutants_with_const_spec_reads_the_trace() {
  let mut fx = CoverageFixture::new();
  fx.use_quint_connect_replay("\"specs/counter.qnt\"");
  fx.write(
    REPLAY,
    "use demo::count;\n\
     const SPEC: &str = \"specs/counter.qnt\";\n\
     fn run_mbt(spec: &str, other: &str) {\n\
       quint_connect::runner::run_test(spec, other);\n\
       for row in [0_u8] { assert_eq!(row, count()); }\n\
     }\n\
     #[test]\nfn replay_counter() { run_mbt(SPEC, \"\"); }\n\
     #[test]\nfn rejects_broken_counter() {\n\
       crate::tests::assert_rejects_mutants::<CounterDriver<u8>>(SPEC, \"0x1\", 10, 5, &[]);\n\
     }\n",
  );
  fx.assert_passes();
}

#[test]
fn const_spec_name_inside_a_string_literal_does_not_count() {
  let mut fx = CoverageFixture::new();
  fx.use_quint_connect_replay("\"specs/counter.qnt\"");
  fx.write(
    REPLAY,
    "use demo::count;\n\
     const SPEC: &str = \"specs/counter.qnt\";\n\
     fn run_mbt(spec: &str, other: &str) {\n\
       quint_connect::runner::run_test(spec, other);\n\
       for row in [0_u8] { assert_eq!(row, count()); }\n\
     }\n\
     #[test]\nfn replay_counter() { run_mbt(SPEC, \"\"); }\n\
     #[test]\nfn rejects_broken_counter() {\n\
       assert_rejects_mutants::<CounterDriver>(\"SPEC\", \"specs/other.qnt\");\n\
     }\n",
  );
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "rejects_broken_counter", "does not read Quint trace", SPEC]);
}

#[test]
fn duplicate_const_spec_in_same_file_is_not_resolved() {
  let mut fx = CoverageFixture::new();
  fx.use_quint_connect_replay("\"specs/counter.qnt\"");
  fx.write(
    REPLAY,
    "use demo::count;\n\
     mod a { const SPEC: &str = \"specs/counter.qnt\"; }\n\
     mod b { const SPEC: &str = \"specs/other.qnt\"; }\n\
     fn run_mbt(spec: &str, other: &str) {\n\
       quint_connect::runner::run_test(spec, other);\n\
       for row in [0_u8] { assert_eq!(row, count()); }\n\
     }\n\
     #[test]\nfn replay_counter() { run_mbt(\"specs/counter.qnt\", \"\"); }\n\
     #[test]\nfn rejects_broken_counter() { assert_rejects_mutants::<CounterDriver>(SPEC); }\n",
  );
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "rejects_broken_counter", "does not read Quint trace", SPEC]);
}

#[test]
fn generic_assert_rejects_mutants_with_wrong_const_spec_fails() {
  let mut fx = CoverageFixture::new();
  fx.use_quint_connect_replay("\"specs/counter.qnt\"");
  fx.write(
    REPLAY,
    "use demo::count;\n\
     const SPEC: &str = \"specs/counter.qnt\";\n\
     const OTHER: &str = \"specs/other.qnt\";\n\
     fn run_mbt(spec: &str, other: &str) {\n\
       quint_connect::runner::run_test(spec, other);\n\
       for row in [0_u8] { assert_eq!(row, count()); }\n\
     }\n\
     #[test]\nfn replay_counter() { run_mbt(SPEC, \"\"); }\n\
     #[test]\nfn rejects_broken_counter() { assert_rejects_mutants::<CounterDriver>(OTHER); }\n",
  );
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "rejects_broken_counter", "does not read Quint trace", SPEC]);
}

#[test]
fn nested_generic_assert_rejects_mutants_reads_the_trace() {
  let mut fx = CoverageFixture::new();
  fx.use_quint_connect_replay("\"specs/counter.qnt\"");
  let cases = [
    "assert_rejects_mutants::<CounterDriver<Option<u8>>>(SPEC, \"0x1\", 10, 5, &[])",
    "assert_rejects_mutants :: < 'static, CounterDriver<Option<Result<Vec<u8>, fn(u8) -> u8>>> > (SPEC)",
  ];
  for call in cases {
    fx.write(
      REPLAY,
      &format!(
        "use demo::count;\n\
         const SPEC: &str = \"specs/counter.qnt\";\n\
         fn run_mbt(spec: &str, other: &str) {{\n\
           quint_connect::runner::run_test(spec, other);\n\
           for row in [0_u8] {{ assert_eq!(row, count()); }}\n\
         }}\n\
         #[test]\nfn replay_counter() {{ run_mbt(SPEC, \"\"); }}\n\
         #[test]\nfn rejects_broken_counter() {{ {call}; }}\n"
      ),
    );
    fx.assert_passes();
  }
}

#[test]
fn unbalanced_turbofish_assert_rejects_mutants_does_not_count() {
  let mut fx = CoverageFixture::new();
  fx.use_quint_connect_replay("\"specs/counter.qnt\"");
  fx.write(
    REPLAY,
    "use demo::count;\n\
     const SPEC: &str = \"specs/counter.qnt\";\n\
     fn run_mbt(spec: &str, other: &str) {\n\
       quint_connect::runner::run_test(spec, other);\n\
       for row in [0_u8] { assert_eq!(row, count()); }\n\
     }\n\
     #[test]\nfn replay_counter() { run_mbt(SPEC, \"\"); }\n\
     #[test]\nfn rejects_broken_counter() {\n\
       assert_rejects_mutants::<CounterDriver<Option<u8>>(SPEC, \"0x1\", 10, 5, &[]);\n\
     }\n",
  );
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "rejects_broken_counter", "does not read Quint trace", SPEC]);
}

#[test]
fn const_spec_prefix_in_call_name_does_not_count() {
  let mut fx = CoverageFixture::new();
  fx.use_quint_connect_replay("\"specs/counter.qnt\"");
  fx.write(
    REPLAY,
    "use demo::count;\n\
     const SPEC: &str = \"specs/counter.qnt\";\n\
     fn run_mbt(spec: &str, other: &str) {\n\
       quint_connect::runner::run_test(spec, other);\n\
       for row in [0_u8] { assert_eq!(row, count()); }\n\
     }\n\
     #[test]\nfn replay_counter() { run_mbt(SPEC, \"\"); }\n\
     #[test]\nfn rejects_broken_counter() {\n\
       assert_rejects_mutants::<CounterDriver>(SPECx(), \"0x1\", 10, 5, &[]);\n\
     }\n",
  );
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "rejects_broken_counter", "does not read Quint trace", SPEC]);
}

#[test]
fn a_function_inside_a_raw_string_is_not_a_second_definition() {
  let fx = CoverageFixture::new();
  let extra = format!("{}const EXAMPLE: &str = r#\"\nfn replay_counter() {{}}\n\"#;\n", fx.read(REPLAY));
  fx.write(REPLAY, &extra);
  fx.assert_passes();
}

#[test]
fn an_include_inside_a_string_does_not_read_the_fixture() {
  let fx = CoverageFixture::new();
  let body = fx.read(REPLAY).replace(
    "fn replay_counter() { traces(); }",
    "fn replay_counter() { let _example = r#\"include_str!(\"counter.json\")\"#; assert_eq!(count(), 0); }",
  );
  fx.write(REPLAY, &body);
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "replay_counter", "does not read", FIXTURE]);
}

#[test]
fn building_an_err_value_is_not_a_property_check() {
  let fx = CoverageFixture::new();
  fx.write(PBT, "#[test]\nfn count_stays_bounded() { for _ in 0..50 { let _: Result<(), ()> = Err(()); } }\n");
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "must iterate and check property cases"]);
}

#[test]
fn an_include_with_a_trailing_comma_reads_the_fixture() {
  let fx = CoverageFixture::new();
  let body = fx.read(REPLAY).replace("include_str!(\"counter.json\")", "include_str!(\"counter.json\",)");
  fx.write(REPLAY, &body);
  fx.assert_passes();
}

#[test]
fn a_helper_checking_each_case_is_a_property_test() {
  let fx = CoverageFixture::new();
  fx.write(
    PBT,
    "fn check(case: u8) { assert!(case < 50 && demo::count() <= 1); }\n\
     #[test]\nfn count_stays_bounded() { for case in 0..50 { check(case); } }\n",
  );
  fx.assert_passes();
}

#[test]
fn a_helper_called_outside_the_case_loop_is_not_a_property_test() {
  let fx = CoverageFixture::new();
  fx.write(
    PBT,
    "fn check(case: u8) { assert!(case < 50 && demo::count() <= 1); }\n\
     #[test]\nfn count_stays_bounded() { for case in 0..50 { demo::count(); } check(0); }\n",
  );
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "must iterate and check property cases"]);
}

#[test]
fn an_error_from_a_helper_counts_only_when_the_case_uses_it() {
  let fx = CoverageFixture::new();
  let helper = "fn step(case: u8) -> Result<(), ()> { if case > 60 || demo::count() > 1 { return Err(()); } Ok(()) }\n";
  fx.write(
    PBT,
    &format!("{helper}#[test]\nfn count_stays_bounded() {{ for case in 0..50 {{ let _ = step(case); }} }}\n"),
  );
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "must iterate and check property cases"]);
  fx.write(
    PBT,
    &format!("{helper}#[test]\nfn count_stays_bounded() {{ for case in 0..50 {{ step(case).unwrap(); }} }}\n"),
  );
  fx.assert_passes();
}

#[test]
fn a_test_name_defined_twice_is_ambiguous() {
  let fx = CoverageFixture::new();
  let extra = format!("{}mod other {{\n  fn replay_counter() {{}}\n}}\n", fx.read(REPLAY));
  fx.write(REPLAY, &extra);
  fx.assert_rejected(&["[BROKEN_EVIDENCE]", "`replay_counter` is defined more than once"]);
}

#[test]
fn batched_mbt_attributes_failures_to_exact_profiles() {
  let mut fx = CoverageFixture::new();
  fx.write(LIB, "pub fn count() -> u8 { 0 }\npub fn other() -> u8 { 1 }\n");
  fx.write(LEDGER, &format!("api\tprofile\n{BASE_API}\tcounter\npub fn demo::other() -> u8\tbroken\n"));
  let broken_replay = "crates/demo/tests/broken_mbt_test.rs";
  fx.write(
    broken_replay,
    "use demo::other;\n\
     fn traces() { for row in include_str!(\"counter.json\").lines() { assert_eq!(row.len(), other().into()); } }\n\
     #[test]\nfn replay_broken() { assert_eq!(other(), 1); }\n\
     #[test]\nfn rejects_broken_other() { traces(); }\n",
  );
  fx.replays.insert(
    "broken".to_owned(),
    json!({
      "spec": SPEC,
      "source": broken_replay,
      "mode": "fixture",
      "fixture": FIXTURE,
      "generator": "scripts/generate.py",
      "package": "demo",
      "target_crate": "demo",
      "layer": "runtime",
      "target": "broken_mbt_test",
      "test": "replay_broken",
      "job": "check",
      "step": "cargo test",
      "role": "positive",
      "negative_controls": ["broken-mutant"]
    }),
  );
  fx.replays.insert(
    "broken-mutant".to_owned(),
    json!({
      "spec": SPEC,
      "source": broken_replay,
      "mode": "fixture",
      "fixture": FIXTURE,
      "generator": "scripts/generate.py",
      "package": "demo",
      "target_crate": "demo",
      "layer": "runtime",
      "target": "broken_mbt_test",
      "test": "rejects_broken_other",
      "job": "check",
      "step": "cargo test",
      "role": "negative"
    }),
  );
  fx.write_replays();
  fx.write(
    EVIDENCE,
    &json!({
      "counter": fx.profile,
      "broken": {
        "scope": "Broken replay fails only for the broken profile while counter stays valid.",
        "mbt": ["broken"]
      }
    })
    .to_string(),
  );
  let out = fx.run_gate(&[]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "stderr:\n{stderr}");
  assert!(
    stderr.contains("[BROKEN_EVIDENCE] docs/verification/public-api-evidence.json: broken: mbt `broken`"),
    "{stderr}"
  );
  assert!(!stderr.contains("counter: mbt `counter`"), "passing profile must not be blamed:\n{stderr}");
}

#[test]
fn duplicate_negative_controls_report_trace_read_failure_once() {
  let mut fx = CoverageFixture::new();
  fx.replays.get_mut("counter").unwrap()["negative_controls"] = json!(["counter-mutant", "counter-mutant"]);
  fx.write_replays();
  let body = fx
    .read(REPLAY)
    .replace("fn rejects_broken_counter() { traces(); }", "fn rejects_broken_counter() { assert_eq!(count(), 0); }");
  fx.write(REPLAY, &body);
  let out = fx.run_gate(&[]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "stderr:\n{stderr}");
  assert_eq!(
    stderr.matches("mbt-replays/counter-mutant.json:").count(),
    1,
    "duplicate control must report NotRead once:\n{stderr}"
  );
}

#[test]
fn schema_diagnostics_preserve_registration_order_and_python_formatting() {
  let mut fx = CoverageFixture::new();
  let mut a_ctrl = fx.replays["counter-mutant"].clone();
  a_ctrl["mode"] = json!("bogus");
  fx.replays.insert("a-control".to_owned(), a_ctrl);
  let pos = fx.replays.get_mut("counter").unwrap();
  pos["negative_controls"] = json!(["a-control"]);
  pos["mode"] = json!("invalid-pos");
  fx.write_replays();
  let out = fx.run_gate(&[]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "stderr:\n{stderr}");
  let pos_msg =
    "mbt-replays/counter.json: INVALID_SCHEMA: `mode` must be one of ['fixture', 'quint-connect'], got 'invalid-pos'";
  let ctrl_msg =
    "mbt-replays/a-control.json: INVALID_SCHEMA: `mode` must be one of ['fixture', 'quint-connect'], got 'bogus'";
  let pos_idx = stderr.find(pos_msg).unwrap_or_else(|| panic!("missing `{pos_msg}` in:\n{stderr}"));
  let ctrl_idx = stderr.find(ctrl_msg).unwrap_or_else(|| panic!("missing `{ctrl_msg}` in:\n{stderr}"));
  assert!(pos_idx < ctrl_idx, "positive diagnostic must precede alphabetically earlier control:\n{stderr}");
}

#[test]
fn nfc_normalized_test_declaration_passes_precheck() {
  let mut fx = CoverageFixture::new();
  let decomposed = "fn cafe\u{0301}() { traces(); }";
  let body = fx.read(REPLAY).replace("fn replay_counter() { traces(); }", decomposed);
  fx.write(REPLAY, &body);
  fx.replays.get_mut("counter").unwrap()["test"] = json!("caf\u{00e9}");
  fx.write_replays();
  let out = fx.run_gate(&[]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert!(
    !stderr.contains("DEAD_REGISTRATION"),
    "NFC-equivalent test name must not fail declaration precheck:\n{stderr}"
  );
}

#[test]
fn quint_declaration_split_across_lines_is_recognized() {
  let mut fx = CoverageFixture::new();
  fx.write(SPEC, "module counter {\n  val\n  safe = true\n  pure\n  def\n  helper = safe\n}\n");
  fx.profile["quint"] = json!([format!("{SPEC}#safe"), format!("{SPEC}#helper")]);
  fx.write_profile(fx.profile.clone());
  fx.assert_passes();
}

#[test]
fn unicode_pbt_helper_name_is_recognized() {
  let fx = CoverageFixture::new();
  fx.write(
    PBT,
    "fn v\u{00e9}rifie(case: u8) { assert!(case < 50 && demo::count() <= 1); }\n\
     #[test]\nfn count_stays_bounded() { for case in 0..50 { v\u{00e9}rifie(case); } }\n",
  );
  fx.assert_passes();
}

#[test]
fn grouped_layout_inventory_and_same_crate_mbt_import_match_flat_layout() {
  let fx = CoverageFixture::new();
  fs::remove_dir_all(fx.root().join("crates/demo")).unwrap();
  fx.write(
    "Cargo.toml",
    "[workspace]\nmembers = [\"crates/actor/kernel\", \"crates/actor/kernel-domain\"]\nresolver = \"2\"\n",
  );
  fx.write("crates/actor/kernel/Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
  fx.write("crates/actor/kernel/src/lib.rs", "pub fn count() -> u8 { 0 }\n");
  fx.write(
    "crates/actor/kernel-domain/Cargo.toml",
    "[package]\nname = \"demo-domain\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  );
  fx.write("crates/actor/kernel-domain/src/lib.rs", "");

  let grouped_spec = "crates/actor/kernel/specs/counter.qnt";
  let grouped_replay = "crates/actor/kernel/src/counter_mbt_test.rs";
  let grouped_fixture = "crates/actor/kernel/tests/counter.json";
  let grouped_pbt = "crates/actor/kernel/tests/counter_property_test.rs";
  fx.write(grouped_spec, "module counter {\n  action step = true\n}\n");
  fx.write("quint-verify/counter.json", &json!({"spec": grouped_spec}).to_string());
  fx.write(grouped_fixture, "{}\n");
  // Uses `crate::count` inside a 2-level crate directory whose basename (`kernel`) != package name (`demo`).
  fx.write(
    grouped_replay,
    "use crate::count;\n\
     fn traces() { for row in include_str!(\"../tests/counter.json\").lines() { assert_eq!(row.len(), count().into()); } }\n\
     #[test]\nfn replay_counter() { traces(); }\n\
     #[test]\nfn rejects_broken_counter() { traces(); }\n",
  );
  fx.write(grouped_pbt, "#[test]\nfn count_stays_bounded() { for _ in 0..50 { assert!(demo::count() <= 1); } }\n");

  let mut fx = fx;
  for replay in fx.replays.values_mut() {
    let map = replay.as_object_mut().unwrap();
    map.insert("spec".to_owned(), json!(grouped_spec));
    map.insert("source".to_owned(), json!(grouped_replay));
    map.insert("fixture".to_owned(), json!(grouped_fixture));
  }
  fx.write_replays();
  fx.profile["quint"] = json!([format!("{grouped_spec}#step")]);
  fx.profile["pbt"] = json!([format!("{grouped_pbt}#count_stays_bounded")]);
  fx.write_profile(fx.profile.clone());

  let stdout = fx.assert_passes();
  assert!(stdout.contains("1 API"), "{stdout}");

  // Sibling crate `kernel-domain` using `crate::count` must NOT satisfy `target_crate = "demo"`.
  let sibling_replay = "crates/actor/kernel-domain/src/wrong_mbt_test.rs";
  fx.write(
    sibling_replay,
    "use crate::count;\n\
     fn traces() { for row in include_str!(\"../../kernel/tests/counter.json\").lines() { assert_eq!(row.len(), count().into()); } }\n\
     #[test]\nfn replay_counter() { traces(); }\n\
     #[test]\nfn rejects_broken_counter() { traces(); }\n",
  );
  for replay in fx.replays.values_mut() {
    replay.as_object_mut().unwrap().insert("source".to_owned(), json!(sibling_replay));
  }
  fx.write_replays();
  fx.assert_rejected(&["NO_PRODUCTION_CRATE_IMPORT"]);
}

#[test]
fn fails_closed_on_hidden_crate_and_zero_crates() {
  let fx = CoverageFixture::new();
  fx.write("crates/actor/rogue/Cargo.toml", "[package]\nname = \"rogue\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
  fx.write("crates/actor/rogue/src/lib.rs", "");
  fx.assert_rejected(&["crates/actor/rogue/Cargo.toml"]);

  let empty = CoverageFixture::new();
  fs::remove_dir_all(empty.root().join("crates")).unwrap();
  empty.write("examples/Cargo.toml", "[package]\nname = \"ex\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
  empty.write("examples/src/lib.rs", "");
  empty.write("Cargo.toml", "[workspace]\nmembers = [\"examples\"]\nresolver = \"2\"\n");
  empty.assert_rejected(&["no workspace crates found under crates/"]);
}
