#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Negative controls for the public API coverage CLI."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from public_api_verif_evidence import RUST_FN, closing_index, lex_rust, rust_functions  # noqa: E402

SCRIPT = Path(__file__).with_name("check_public_api_verif_coverage.py")
LIB = "crates/demo/src/lib.rs"
LEDGER = "docs/verification/public-api-coverage.tsv"
EVIDENCE = "docs/verification/public-api-evidence.json"
BASELINE = "docs/verification/public-api-baseline.sha256"
SPEC = "crates/demo/specs/counter.qnt"
REPLAY = "crates/demo/tests/counter_mbt_test.rs"
FIXTURE = "crates/demo/tests/counter.json"
PBT = "crates/demo/tests/counter_property_test.rs"
LEAN = "tools/lean/Counter.lean"
BASE_API = "pub fn demo::count() -> u8"


class CoverageGateTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.write("crates/demo/Cargo.toml", '[package]\nname = "demo"\nversion = "0.1.0"\n')
        self.write(LIB, "pub fn count() -> u8 { 0 }\n")
        self.write(LEDGER, f"api\tprofile\n{BASE_API}\tcounter\n")
        self.write(BASELINE, "")
        self.write(SPEC, "module counter {\n  action step = true\n}\n")
        self.write("quint-verify/counter.json", json.dumps({"spec": SPEC}))
        self.write(FIXTURE, "{}\n")
        self.write("scripts/generate.py", "# generator\n")
        self.write(
            REPLAY,
            "use demo::count;\n"
            'fn traces() { for row in include_str!("counter.json").lines() { assert_eq!(row.len(), count().into()); } }\n'
            "#[test]\nfn replay_counter() { traces(); }\n"
            "#[test]\nfn rejects_broken_counter() { traces(); }\n",
        )
        self.replays = {
            "counter": {
                "spec": SPEC,
                "source": REPLAY,
                "mode": "fixture",
                "fixture": FIXTURE,
                "generator": "scripts/generate.py",
                "package": "demo",
                "target_crate": "demo",
                "layer": "runtime",
                "target": "counter_mbt_test",
                "test": "replay_counter",
                "job": "check",
                "step": "cargo test",
                "role": "positive",
                "negative_controls": ["counter-mutant"],
            },
            "counter-mutant": {
                "spec": SPEC,
                "source": REPLAY,
                "mode": "fixture",
                "fixture": FIXTURE,
                "generator": "scripts/generate.py",
                "package": "demo",
                "target_crate": "demo",
                "layer": "runtime",
                "target": "counter_mbt_test",
                "test": "rejects_broken_counter",
                "job": "check",
                "step": "cargo test",
                "role": "negative",
            },
        }
        self.write_replays()
        self.write(PBT, "#[test]\nfn count_stays_bounded() { for _ in 0..50 { assert!(demo::count() <= 1); } }\n")
        self.write(LEAN, "theorem count_eq_zero : 0 = 0 := rfl\n")
        self.write("tools/lean/targets/Counter.json", json.dumps({"rust_paths": [], "lean_paths": [LEAN]}))
        self.profile = {
            "scope": "The public counter observes zero in the initial state.",
            "quint": [f"{SPEC}#step"],
            "mbt": ["counter"],
            "pbt": [f"{PBT}#count_stays_bounded"],
            "lean": [f"{LEAN}#count_eq_zero"],
        }
        self.write_profile(self.profile)

    def write(self, relative, content):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")

    def write_profile(self, value):
        self.write(EVIDENCE, json.dumps({"counter": value}))

    def write_replays(self):
        for name, replay in self.replays.items():
            self.write(f"mbt-replays/{name}.json", json.dumps(replay))

    def run_gate(self, *args):
        return subprocess.run(
            [sys.executable, str(SCRIPT), "--root", str(self.root), *args], capture_output=True, text=True, timeout=120
        )

    def assert_rejected(self, *messages):
        result = self.run_gate()
        self.assertEqual(1, result.returncode, result.stdout + result.stderr)
        for message in messages:
            self.assertIn(message, result.stderr)

    def test_registered_inventory_passes(self):
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("1 API", result.stdout)

    def test_quint_run_can_be_cited_as_evidence(self):
        self.write(SPEC, "module counter {\n  action step = true\n  run observesZero = step\n}\n")
        self.profile["quint"] = [f"{SPEC}#observesZero"]
        self.write_profile(self.profile)
        intact = self.run_gate()
        self.assertEqual(0, intact.returncode, intact.stderr)
        self.write(SPEC, "module counter {\n  action step = true\n  // run observesZero = step\n}\n")
        self.assert_rejected("[BROKEN_EVIDENCE]", "Quint declaration `observesZero` not found")

    def test_unregistered_public_declarations_fail_with_location_and_fix(self):
        cases = (
            ("pub fn run() {}", "pub fn demo::run()"),
            ("pub struct Item;", "pub struct demo::Item"),
            ("pub enum Mode { On }", "pub enum demo::Mode"),
            ("pub trait Start { fn start(&self); }", "pub trait demo::Start"),
            ("pub mod child {}", "pub mod demo::child"),
            ("pub type Count = u8;", "pub type demo::Count = u8"),
        )
        for declaration, api in cases:
            with self.subTest(declaration=declaration):
                self.write(LIB, f"pub fn count() -> u8 {{ 0 }}\n{declaration}\n")
                self.assert_rejected("[UNREGISTERED_API]", f"{LIB}:2", api, LEDGER)

    def test_unregistered_inherent_method_of_reexport_fails(self):
        self.write(LIB, "pub fn count() -> u8 { 0 }\nmod widget;\npub use widget::Widget;\n")
        widget = "crates/demo/src/widget.rs"
        self.write(widget, "pub struct Widget;\nimpl Widget { pub fn new() -> Self { Self } }\n")
        self.write(LEDGER, f"api\tprofile\n{BASE_API}\tcounter\npub struct demo::Widget\tcounter\n")
        self.assert_rejected("[UNREGISTERED_API]", f"{widget}:2", "pub fn demo::Widget::new() -> Self")

    def test_each_missing_evidence_file_fails(self):
        for path in (SPEC, REPLAY, PBT, LEAN):
            with self.subTest(path=path):
                artifact = self.root / path
                contents = artifact.read_text(encoding="utf-8")
                artifact.unlink()
                self.assert_rejected("[BROKEN_EVIDENCE]", path)
                artifact.write_text(contents, encoding="utf-8")

    def test_lean_file_outside_every_target_file_fails(self):
        self.write(
            "tools/lean/targets/Counter.json", json.dumps({"rust_paths": [], "lean_paths": ["tools/lean/Other.lean"]})
        )
        self.assert_rejected("[BROKEN_EVIDENCE]", f"`{LEAN}` is in no lean_paths of tools/lean/targets/<Name>.json")

    def test_lean_evidence_accepts_qualified_admit(self):
        self.write(
            LEAN,
            "def CircuitBreaker.admit : Nat := 0\n"
            "theorem count_eq_zero : CircuitBreaker.admit = 0 := by simp [CircuitBreaker.admit]\n",
        )
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stderr)

    def test_lean_evidence_accepts_keywords_in_literals_and_names(self):
        self.write(
            LEAN,
            """def «admit» : Nat := 0
def admit' : Nat := 0
def Nat.admit (n : Nat) : Nat := n
def sorry₂ : Nat := 0
def «axiom» : Nat := 0
def «quote"» : Nat := 0

theorem count_eq_zero : «admit» + admit' + Nat.admit (0 : Nat) + sorry₂ + «axiom» + «quote"» = 0 := by
  let _text := "-- axiom; /- sorry; \\"admit\\""
  let _raw := r#"sorry "admit" axiom"#
  let _message := s! "sorry admit axiom {«admit»}"
  /- sorry /- admit -/ axiom -/
  rfl -- admit
""",
        )
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stderr)

    def test_lean_evidence_rejects_incomplete_proofs(self):
        cases = (
            ("", "by admit", "admit"),
            ("", "by .admit", "admit"),
            ("", "sorry", "sorry"),
            ("", 'by\n  let _message := s! "{(by sorry : Nat)}"\n  rfl', "sorry"),
            (
                'import Lean\nmacro "describe!" s:interpolatedStr(term) : term => `(s! $s)\n',
                'by\n  let _message := describe! "{(by sorry : Nat)}"\n  rfl',
                "ambiguous string interpolation",
            ),
            ("", "_root_.«sorryAx» _ true", "sorryAx"),
            ("private axiom «zero proof» : (0 : Nat) = 0\n", "«zero proof»", "axiom"),
        )
        for prelude, proof, keyword in cases:
            with self.subTest(proof=proof):
                self.write(LEAN, f"{prelude}theorem count_eq_zero : (0 : Nat) = 0 := {proof}\n")
                self.assert_rejected("[BROKEN_EVIDENCE]", f"{LEAN}#count_eq_zero", f"contains {keyword}")

    def test_lean_evidence_rejects_a_theorem_name_in_a_string(self):
        self.write(LEAN, 'def text := r#"\ntheorem count_eq_zero : 0 = 0 := rfl\n"#\n')
        self.assert_rejected("[BROKEN_EVIDENCE]", f"{LEAN}#count_eq_zero", "not found")

    def test_unreadable_target_file_fails(self):
        self.write(
            "tools/lean/targets/Counter.json",
            json.dumps({"lake_target": "Counter", "rust_paths": [], "lean_paths": [LEAN]}),
        )
        self.assert_rejected("[BROKEN_EVIDENCE]", "tools/lean/targets/Counter.json: unknown keys ['lake_target']")

    def test_missing_named_evidence_fails_even_if_files_exist(self):
        for axis, reference in {
            "quint": f"{SPEC}#missing_action",
            "pbt": f"{PBT}#missing_property",
            "lean": f"{LEAN}#missing_theorem",
        }.items():
            with self.subTest(axis=axis):
                self.write_profile({**self.profile, axis: [reference]})
                self.assert_rejected("[BROKEN_EVIDENCE]", reference)

    def test_blank_exclusion_reason_fails(self):
        self.write_profile({"exclude": "pure-dto-accessor", "reason": "  "})
        self.assert_rejected("[INVALID_PROFILE]", EVIDENCE, "non-empty reason")

    def test_namespace_exclusion_cannot_cover_a_function(self):
        self.write_profile({"exclude": "reexport-facade", "reason": "Only declares the public namespace."})
        self.assert_rejected("[INVALID_EXCLUSION]", BASE_API, "reexport-facade")

    def test_stale_deleted_api_fails(self):
        self.write(LIB, "fn count() -> u8 { 0 }\n")
        self.assert_rejected("[STALE_API]", BASE_API, LEDGER, "Remove")

    def test_new_api_cannot_be_registered_as_an_existing_gap(self):
        self.write_profile({"exclude": "baseline-gap", "reason": "Existing gaps remain visible.", "priority": 1})
        self.assert_rejected("[INVALID_EXCLUSION]", BASE_API, "reserved for the initial inventory")

    def test_the_initial_gap_snapshot_cannot_be_extended(self):
        self.write(BASELINE, "new entry\n")
        self.assert_rejected(BASELINE, "initial gap snapshot changed")

    def test_a_single_assertion_is_not_a_property_test(self):
        self.write(PBT, "#[test]\nfn count_stays_bounded() { assert!(demo::count() <= 1); }\n")
        self.assert_rejected("[BROKEN_EVIDENCE]", "must iterate and check property cases")

    def test_a_check_outside_the_case_loop_is_not_a_property_test(self):
        self.write(
            PBT,
            "#[test]\nfn count_stays_bounded() { for _ in 0..50 { demo::count(); } assert!(demo::count() <= 1); }\n",
        )
        self.assert_rejected("[BROKEN_EVIDENCE]", "must iterate and check property cases")

    def test_missing_negative_control_fails(self):
        self.replays["counter"]["negative_controls"] = []
        self.write_replays()
        self.assert_rejected("[BROKEN_EVIDENCE]", "MISSING_NEGATIVE_CONTROL", "mbt-replays/counter.json")

    def test_smoke_test_does_not_inherit_an_unrelated_replays_fixture(self):
        source = self.root / REPLAY
        body = source.read_text(encoding="utf-8").replace(
            "fn replay_counter() { traces(); }", "fn replay_counter() { assert_eq!(count(), 0); }"
        )
        source.write_text(body, encoding="utf-8")
        self.assert_rejected("[BROKEN_EVIDENCE]", "replay_counter", "does not read", FIXTURE)

    def use_quint_connect_replay(self, spec_argument):
        self.write(
            REPLAY,
            "use demo::count;\n"
            "fn run_mbt(spec: &str, other: &str) {\n"
            "  quint_connect::runner::run_test(spec, other);\n"
            "  for row in [0_u8] { assert_eq!(row, count()); }\n"
            "}\n"
            f'#[test]\nfn replay_counter() {{ run_mbt({spec_argument}, "crates/demo/specs/other.qnt"); }}\n'
            f'#[test]\nfn rejects_broken_counter() {{ run_mbt({spec_argument}, ""); }}\n',
        )
        for replay in self.replays.values():
            replay.update(mode="quint-connect", fixture=None)
            del replay["fixture"]
        self.write_replays()

    def test_a_relative_spec_path_from_the_crate_reads_the_trace(self):
        self.use_quint_connect_replay('"specs/counter.qnt"')
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_a_spec_string_outside_the_replay_call_does_not_count(self):
        self.use_quint_connect_replay('"crates/demo/specs/other.qnt"')
        source = self.root / REPLAY
        source.write_text(source.read_text(encoding="utf-8") + f'const UNUSED: &str = "{SPEC}";\n', encoding="utf-8")
        self.assert_rejected("[BROKEN_EVIDENCE]", "replay_counter", "does not read Quint trace", SPEC)

    def test_a_char_literal_parenthesis_does_not_end_the_replay_call(self):
        self.use_quint_connect_replay('&format!("case{}", \')\'), "specs/counter.qnt"')
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_a_spec_path_from_another_directory_than_the_package_root_does_not_count(self):
        self.use_quint_connect_replay('"../specs/counter.qnt"')
        self.assert_rejected("[BROKEN_EVIDENCE]", "replay_counter", "does not read Quint trace", SPEC)

    def test_a_named_quint_run_config_reads_the_trace(self):
        self.use_quint_connect_replay('"specs/counter.qnt"')
        self.write(
            REPLAY,
            "use demo::count;\n"
            'const SPEC: &str = "specs/counter.qnt";\n'
            "fn check(config: u8) { for row in [config] { assert_eq!(row, count()); } }\n"
            '#[test]\nfn replay_counter() { check(named_mbt_config(SPEC, "counterTest", "0x1")); }\n'
            '#[test]\nfn rejects_broken_counter() { check(named_mbt_config(SPEC, "brokenTest", "0x1")); }\n',
        )
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_a_named_quint_run_config_of_another_spec_does_not_count(self):
        self.use_quint_connect_replay('"specs/counter.qnt"')
        self.write(
            REPLAY,
            "use demo::count;\n"
            "fn check(config: u8) { for row in [config] { assert_eq!(row, count()); } }\n"
            '#[test]\nfn replay_counter() { check(named_mbt_config("specs/other.qnt", "counterTest", "0x1")); }\n'
            '#[test]\nfn rejects_broken_counter() { check(named_mbt_config("specs/other.qnt", "brokenTest", "0x1")); }\n',
        )
        self.assert_rejected("[BROKEN_EVIDENCE]", "replay_counter", "does not read Quint trace", SPEC)

    def test_generic_assert_rejects_mutants_with_quoted_spec_reads_the_trace(self):
        self.use_quint_connect_replay('"specs/counter.qnt"')
        self.write(
            REPLAY,
            "use demo::count;\n"
            "fn run_mbt(spec: &str, other: &str) {\n"
            "  quint_connect::runner::run_test(spec, other);\n"
            "  for row in [0_u8] { assert_eq!(row, count()); }\n"
            "}\n"
            '#[test]\nfn replay_counter() { run_mbt("specs/counter.qnt", ""); }\n'
            '#[test]\nfn rejects_broken_counter() { assert_rejects_mutants::<CounterDriver>("specs/counter.qnt"); }\n',
        )
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_generic_assert_rejects_mutants_with_const_spec_reads_the_trace(self):
        self.use_quint_connect_replay('"specs/counter.qnt"')
        self.write(
            REPLAY,
            "use demo::count;\n"
            'const SPEC: &str = "specs/counter.qnt";\n'
            "fn run_mbt(spec: &str, other: &str) {\n"
            "  quint_connect::runner::run_test(spec, other);\n"
            "  for row in [0_u8] { assert_eq!(row, count()); }\n"
            "}\n"
            '#[test]\nfn replay_counter() { run_mbt(SPEC, ""); }\n'
            "#[test]\nfn rejects_broken_counter() {\n"
            '  crate::tests::assert_rejects_mutants::<CounterDriver<u8>>(SPEC, "0x1", 10, 5, &[]);\n'
            "}\n",
        )
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_const_spec_name_inside_a_string_literal_does_not_count(self):
        self.use_quint_connect_replay('"specs/counter.qnt"')
        self.write(
            REPLAY,
            "use demo::count;\n"
            'const SPEC: &str = "specs/counter.qnt";\n'
            "fn run_mbt(spec: &str, other: &str) {\n"
            "  quint_connect::runner::run_test(spec, other);\n"
            "  for row in [0_u8] { assert_eq!(row, count()); }\n"
            "}\n"
            '#[test]\nfn replay_counter() { run_mbt(SPEC, ""); }\n'
            "#[test]\nfn rejects_broken_counter() {\n"
            '  assert_rejects_mutants::<CounterDriver>("SPEC", "specs/other.qnt");\n'
            "}\n",
        )
        self.assert_rejected("[BROKEN_EVIDENCE]", "rejects_broken_counter", "does not read Quint trace", SPEC)

    def test_duplicate_const_spec_in_same_file_is_not_resolved(self):
        self.use_quint_connect_replay('"specs/counter.qnt"')
        self.write(
            REPLAY,
            "use demo::count;\n"
            'mod a { const SPEC: &str = "specs/counter.qnt"; }\n'
            'mod b { const SPEC: &str = "specs/other.qnt"; }\n'
            "fn run_mbt(spec: &str, other: &str) {\n"
            "  quint_connect::runner::run_test(spec, other);\n"
            "  for row in [0_u8] { assert_eq!(row, count()); }\n"
            "}\n"
            '#[test]\nfn replay_counter() { run_mbt("specs/counter.qnt", ""); }\n'
            "#[test]\nfn rejects_broken_counter() { assert_rejects_mutants::<CounterDriver>(SPEC); }\n",
        )
        self.assert_rejected("[BROKEN_EVIDENCE]", "rejects_broken_counter", "does not read Quint trace", SPEC)

    def test_generic_assert_rejects_mutants_with_wrong_const_spec_fails(self):
        self.use_quint_connect_replay('"specs/counter.qnt"')
        self.write(
            REPLAY,
            "use demo::count;\n"
            'const SPEC: &str = "specs/counter.qnt";\n'
            'const OTHER: &str = "specs/other.qnt";\n'
            "fn run_mbt(spec: &str, other: &str) {\n"
            "  quint_connect::runner::run_test(spec, other);\n"
            "  for row in [0_u8] { assert_eq!(row, count()); }\n"
            "}\n"
            '#[test]\nfn replay_counter() { run_mbt(SPEC, ""); }\n'
            "#[test]\nfn rejects_broken_counter() { assert_rejects_mutants::<CounterDriver>(OTHER); }\n",
        )
        self.assert_rejected("[BROKEN_EVIDENCE]", "rejects_broken_counter", "does not read Quint trace", SPEC)

    def test_nested_generic_assert_rejects_mutants_reads_the_trace(self):
        self.use_quint_connect_replay('"specs/counter.qnt"')
        cases = (
            'assert_rejects_mutants::<CounterDriver<Option<u8>>>(SPEC, "0x1", 10, 5, &[])',
            "assert_rejects_mutants :: < 'static, CounterDriver<Option<Result<Vec<u8>, fn(u8) -> u8>>> > (SPEC)",
        )
        for call in cases:
            with self.subTest(call=call):
                self.write(
                    REPLAY,
                    "use demo::count;\n"
                    'const SPEC: &str = "specs/counter.qnt";\n'
                    "fn run_mbt(spec: &str, other: &str) {\n"
                    "  quint_connect::runner::run_test(spec, other);\n"
                    "  for row in [0_u8] { assert_eq!(row, count()); }\n"
                    "}\n"
                    '#[test]\nfn replay_counter() { run_mbt(SPEC, ""); }\n'
                    f"#[test]\nfn rejects_broken_counter() {{ {call}; }}\n",
                )
                result = self.run_gate()
                self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_unbalanced_turbofish_assert_rejects_mutants_does_not_count(self):
        self.use_quint_connect_replay('"specs/counter.qnt"')
        self.write(
            REPLAY,
            "use demo::count;\n"
            'const SPEC: &str = "specs/counter.qnt";\n'
            "fn run_mbt(spec: &str, other: &str) {\n"
            "  quint_connect::runner::run_test(spec, other);\n"
            "  for row in [0_u8] { assert_eq!(row, count()); }\n"
            "}\n"
            '#[test]\nfn replay_counter() { run_mbt(SPEC, ""); }\n'
            "#[test]\nfn rejects_broken_counter() {\n"
            '  assert_rejects_mutants::<CounterDriver<Option<u8>>(SPEC, "0x1", 10, 5, &[]);\n'
            "}\n",
        )
        self.assert_rejected("[BROKEN_EVIDENCE]", "rejects_broken_counter", "does not read Quint trace", SPEC)

    def test_const_spec_prefix_in_call_name_does_not_count(self):
        self.use_quint_connect_replay('"specs/counter.qnt"')
        self.write(
            REPLAY,
            "use demo::count;\n"
            'const SPEC: &str = "specs/counter.qnt";\n'
            "fn run_mbt(spec: &str, other: &str) {\n"
            "  quint_connect::runner::run_test(spec, other);\n"
            "  for row in [0_u8] { assert_eq!(row, count()); }\n"
            "}\n"
            '#[test]\nfn replay_counter() { run_mbt(SPEC, ""); }\n'
            "#[test]\nfn rejects_broken_counter() {\n"
            '  assert_rejects_mutants::<CounterDriver>(SPECx(), "0x1", 10, 5, &[]);\n'
            "}\n",
        )
        self.assert_rejected("[BROKEN_EVIDENCE]", "rejects_broken_counter", "does not read Quint trace", SPEC)

    def test_a_function_inside_a_raw_string_is_not_a_second_definition(self):
        source = self.root / REPLAY
        source.write_text(
            source.read_text(encoding="utf-8") + 'const EXAMPLE: &str = r#"\nfn replay_counter() {}\n"#;\n',
            encoding="utf-8",
        )
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_an_include_inside_a_string_does_not_read_the_fixture(self):
        source = self.root / REPLAY
        body = source.read_text(encoding="utf-8").replace(
            "fn replay_counter() { traces(); }",
            'fn replay_counter() { let _example = r#"include_str!("counter.json")"#; assert_eq!(count(), 0); }',
        )
        source.write_text(body, encoding="utf-8")
        self.assert_rejected("[BROKEN_EVIDENCE]", "replay_counter", "does not read", FIXTURE)

    def test_building_an_err_value_is_not_a_property_check(self):
        self.write(PBT, "#[test]\nfn count_stays_bounded() { for _ in 0..50 { let _: Result<(), ()> = Err(()); } }\n")
        self.assert_rejected("[BROKEN_EVIDENCE]", "must iterate and check property cases")

    def test_an_include_with_a_trailing_comma_reads_the_fixture(self):
        source = self.root / REPLAY
        source.write_text(
            source.read_text(encoding="utf-8").replace('include_str!("counter.json")', 'include_str!("counter.json",)'),
            encoding="utf-8",
        )
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_a_helper_checking_each_case_is_a_property_test(self):
        self.write(
            PBT,
            "fn check(case: u8) { assert!(case < 50 && demo::count() <= 1); }\n"
            "#[test]\nfn count_stays_bounded() { for case in 0..50 { check(case); } }\n",
        )
        result = self.run_gate()
        self.assertEqual(0, result.returncode, result.stdout + result.stderr)

    def test_a_helper_called_outside_the_case_loop_is_not_a_property_test(self):
        self.write(
            PBT,
            "fn check(case: u8) { assert!(case < 50 && demo::count() <= 1); }\n"
            "#[test]\nfn count_stays_bounded() { for case in 0..50 { demo::count(); } check(0); }\n",
        )
        self.assert_rejected("[BROKEN_EVIDENCE]", "must iterate and check property cases")

    def test_an_error_from_a_helper_counts_only_when_the_case_uses_it(self):
        helper = (
            "fn step(case: u8) -> Result<(), ()> { if case > 60 || demo::count() > 1 { return Err(()); } Ok(()) }\n"
        )
        for loop, accepted in (("let _ = step(case);", False), ("step(case).unwrap();", True)):
            with self.subTest(loop=loop):
                self.write(PBT, helper + f"#[test]\nfn count_stays_bounded() {{ for case in 0..50 {{ {loop} }} }}\n")
                result = self.run_gate()
                self.assertEqual(0 if accepted else 1, result.returncode, result.stdout + result.stderr)

    def test_a_test_name_defined_twice_is_ambiguous(self):
        source = self.root / REPLAY
        source.write_text(
            source.read_text(encoding="utf-8") + "mod other {\n  fn replay_counter() {}\n}\n", encoding="utf-8"
        )
        self.assert_rejected("[BROKEN_EVIDENCE]", "`replay_counter` is defined more than once")


class RustLexTest(unittest.TestCase):
    """The evidence checker reads a function body whatever literals sit in it."""

    def function_body(self, source):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "property_test.rs"
            path.write_text(source, encoding="utf-8")
            return rust_functions(path)["property"][1]

    def test_char_literals_next_to_braces_keep_the_whole_body(self):
        for literal in (r"'\n'", r"'\''", r"'\\'", r"'\x41'", r"'\u{1F600}'", "'{'", "'}'"):
            for shape in (
                "let _ = match {lit}{{'a' => 0, _ => 1}};",
                "let _ = ({lit}, {lit});",
                "if {lit} == 'a' {{ return; }}",
            ):
                code = shape.format(lit=literal)
                with self.subTest(code=code):
                    source = f"#[test]\nfn property() {{\n  {code}\n  for _ in 0..2 {{ assert!(true); }}\n}}\n"
                    self.assertIn("for _ in 0..2", self.function_body(source))

    def test_every_function_in_the_repository_closes_on_balanced_delimiters(self):
        root = Path(__file__).resolve().parent.parent
        for path in sorted([*root.glob("crates/**/*.rs"), *root.glob("tools/**/*.rs")]):
            if "target" in path.relative_to(root).parts:
                continue
            masked = lex_rust(path.read_text(encoding="utf-8", errors="replace"))[1]
            with self.subTest(path=str(path.relative_to(root))):
                self.assertEqual((masked.count("{"), masked.count("(")), (masked.count("}"), masked.count(")")))
                for match in RUST_FN.finditer(masked):
                    self.assertLess(closing_index(masked, match.end(), "{", "}"), len(masked), match["name"])


if __name__ == "__main__":
    unittest.main()
