#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/check_domain_lean_coverage.py (#2164)."""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_domain_lean_coverage  # noqa: E402
import lean_axioms_parse  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
SRC = "crates/actor/kernel-domain/src"
STREAM_SRC = "crates/stream/kernel-domain/src"
TYPED_SRC = "crates/actor/typed-domain/src"
REMOTE_SRC = "crates/remote/kernel-domain/src"
DOMAIN_CRATES = (
    ("fraktor-actor-kernel-domain", "crates/actor/kernel-domain"),
    ("fraktor-stream-kernel-domain", "crates/stream/kernel-domain"),
    ("fraktor-actor-typed-domain", "crates/actor/typed-domain"),
    ("fraktor-remote-kernel-domain", "crates/remote/kernel-domain"),
)
BASELINE = "scripts/domain-lean-coverage-baseline.json"
DECISION = f"{SRC}/executor/pool_drain_decision.rs"
PROOFS = "tools/lean/product/PoolDrain/Proofs.lean"
TARGETS_DIR = "tools/lean/targets"
GOOD_PROOFS = "/- not a sorry -/\ntheorem drains_idle : True := trivial -- admit nothing\n"


class DomainLeanCoverageTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        base_env = mock.patch.dict(os.environ)
        base_env.start()
        self.addCleanup(base_env.stop)
        for name in ("GITHUB_EVENT_NAME", "MBT_BASE_SHA"):
            os.environ.pop(name, None)
        self.write(
            "Cargo.toml",
            "[workspace]\nmembers = [\n"
            + "".join(f'  "{rel}",\n' for _, rel in DOMAIN_CRATES)
            + ']\nresolver = "2"\n',
        )
        for name, rel in DOMAIN_CRATES:
            self.write(f"{rel}/Cargo.toml", f'[package]\nname = "{name}"\nversion = "0.1.0"\nedition = "2021"\n')
            self.write(f"{rel}/src/lib.rs", "#![no_std]\n")
        self.write(f"{SRC}/lib.rs", "#![no_std]\n//! Domain.\npub mod executor;\n")
        self.write(
            f"{SRC}/executor.rs",
            "mod pool_drain_decision;\n#[cfg(test)]\nmod pool_drain_decision_test;\n"
            "pub use pool_drain_decision::{PoolDrainDecision};\n",
        )
        self.write(DECISION, "pub enum PoolDrainDecision { Drain }\n")
        self.write(f"{SRC}/executor/pool_drain_decision_test.rs", "fn untested() {}\n")
        self.write(PROOFS, GOOD_PROOFS)
        self.targets = {"PoolDrain": {"rust_paths": [DECISION], "lean_paths": ["tools/lean/product/PoolDrain/*"]}}
        self.save_targets()

    def write(self, rel: str, text: str) -> None:
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def save_targets(self) -> None:
        shutil.rmtree(self.root / TARGETS_DIR, ignore_errors=True)
        for name, body in self.targets.items():
            self.write(f"{TARGETS_DIR}/{name}.json", json.dumps({"src_dir": "product", **body}))

    def run_main(self, root: Path, extra_args: list[str] | None = None) -> tuple[int, str]:
        stderr = io.StringIO()
        argv = ["--root", str(root), *(extra_args or [])]
        with contextlib.redirect_stderr(stderr), contextlib.redirect_stdout(io.StringIO()):
            code = check_domain_lean_coverage.main(argv)
        return code, stderr.getvalue()

    def test_real_repository_has_no_violations(self) -> None:
        self.assertEqual(check_domain_lean_coverage.check_all(ROOT), [])

    def test_registered_file_with_complete_proofs_passes(self) -> None:
        self.assertEqual(self.run_main(self.root), (0, ""))

    def test_proofs_are_looked_up_in_the_src_dir_of_the_target(self) -> None:
        self.targets["PoolDrain"]["src_dir"] = "tooling"
        self.save_targets()
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("has no Lean proof file tools/lean/tooling/PoolDrain/Proofs.lean", err)

    def test_missing_domain_source_directory_fails(self) -> None:
        for _, rel in DOMAIN_CRATES:
            shutil.rmtree(self.root / rel)
        self.write("Cargo.toml", '[workspace]\nmembers = ["crates/actor/kernel"]\nresolver = "2"\n')
        self.write(
            "crates/actor/kernel/Cargo.toml",
            '[package]\nname = "fraktor-actor-kernel"\nversion = "0.1.0"\nedition = "2021"\n',
        )
        self.write("crates/actor/kernel/src/lib.rs", "")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("crates/*-domain/src: no domain source directories found", err)

    def test_unregistered_domain_file_fails_and_names_it(self) -> None:
        self.targets["PoolDrain"]["rust_paths"] = []
        self.save_targets()
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{DECISION}: no target in {TARGETS_DIR} lists this domain file", err)
        self.assertIn(f'expected: "{DECISION}" in rust_paths of {TARGETS_DIR}/<Name>.json', err)
        self.assertIn("fix:", err)

    def test_registration_in_any_target_file_counts(self) -> None:
        self.targets = {
            "Another": {"rust_paths": [], "lean_paths": ["tools/lean/product/Another/*"]},
            "PoolDrain": {"rust_paths": [DECISION], "lean_paths": ["tools/lean/product/PoolDrain/*"]},
        }
        self.save_targets()
        self.assertEqual(self.run_main(self.root), (0, ""))

    def test_proofs_are_looked_up_under_the_target_file_name(self) -> None:
        self.targets = {"Renamed": self.targets["PoolDrain"]}
        self.save_targets()
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{DECISION}: target 'Renamed' in {TARGETS_DIR}/Renamed.json", err)
        self.assertIn("has no Lean proof file tools/lean/product/Renamed/Proofs.lean", err)

    def test_unreadable_target_files_fail(self) -> None:
        for body in ({"lake_target": "PoolDrain", "rust_paths": [DECISION], "lean_paths": []}, {"lean_paths": []}):
            with self.subTest(body=body):
                self.targets = {"PoolDrain": body}
                self.save_targets()
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn(f"{TARGETS_DIR}: cannot read targets", err)
        shutil.rmtree(self.root / TARGETS_DIR)
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{TARGETS_DIR}: cannot read targets", err)

    def test_glob_entry_does_not_count_as_registration(self) -> None:
        self.targets["PoolDrain"]["rust_paths"] = ["crates/actor/kernel-domain/*"]
        self.save_targets()
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{DECISION}: no target", err)

    def test_missing_proofs_file_fails_and_names_expected_path(self) -> None:
        (self.root / PROOFS).unlink()
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{DECISION}: target 'PoolDrain' in {TARGETS_DIR}/PoolDrain.json", err)
        self.assertIn(f"has no Lean proof file {PROOFS}", err)

    def test_sorry_in_proofs_fails(self) -> None:
        self.write(PROOFS, "theorem drains_idle : True := by\n  sorry\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("contains `sorry`", err)

    def test_admit_and_axiom_in_proofs_fail(self) -> None:
        self.write(PROOFS, "axiom cheat : False\ntheorem drains_idle : True := by admit\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("contains `admit`", err)
        self.assertIn("contains `axiom`", err)

    def test_sorry_ax_in_proofs_fails(self) -> None:
        for body in ("exact sorryAx False", "exact Lean.sorryAx False true"):
            with self.subTest(body=body):
                self.write(PROOFS, f"theorem ok : True := trivial\ntheorem bad : False := by\n  {body}\n")
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `sorryAx`", err)

    def test_comment_marker_inside_lean_string_or_char_does_not_hide_sorry(self) -> None:
        for marker in ('def marker : String := "/-"', "def quote : Char := '\"'", 'def esc : String := "\\"/-"'):
            with self.subTest(marker=marker):
                self.write(PROOFS, f"theorem ok : True := trivial\n{marker}\ntheorem bad : False := by sorry\n")
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `sorry`", err)

    def test_sorry_inside_lean_interpolation_fails(self) -> None:
        for marker in (
            's!"{(by sorry : Nat)}"',
            's!"a {f "}" (by sorry : Nat)} b"',
            'm!"{ {x := 1}.x } {sorryAx Nat}"',
        ):
            with self.subTest(marker=marker):
                self.write(PROOFS, f"theorem ok : True := trivial\ndef msg := {marker}\n")
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `sorry", err)

    def assert_ambiguous_interpolation(self, source: str) -> None:
        self.write(PROOFS, source)
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("ambiguous string interpolation", err)

    def test_custom_interpolation_fails_closed(self) -> None:
        declarations = (
            'macro "describe!" s:interpolatedStr(term) : term => `(s! $s)\n',
            'macro /- prefix -/ "describe!" /- /- nested -/ separator -/ '
            "s:/- parser -/interpolatedStr(term) : term => `(s! $s)\n",
        )
        for declaration in declarations:
            for separator in ("", " ", " /- separator -/ ", " -- separator\n    "):
                with self.subTest(declaration=declaration, separator=separator):
                    self.assert_ambiguous_interpolation(
                        f"import Lean\n{declaration}theorem drains_idle : True := by\n"
                        f'  let _ := describe!{separator}"{{(by sorry : Nat)}}"\n'
                        "  trivial\n"
                    )

    def test_scoped_interpolation_fails_closed_across_imports_and_open(self) -> None:
        self.write(
            "tools/lean/product/Proof/Notation.lean",
            "import Lean\nnamespace Proof.Notation\n"
            'scoped macro "describe!" s:interpolatedStr(term) : term => `(s! $s)\n'
            "end Proof.Notation\n",
        )
        self.write("tools/lean/product/Proof.lean", "import Proof.Notation\n")
        call = 'describe! "{(by sorry : Nat)}"'
        for command, term in (
            ("open scoped Proof.Notation\n", call),
            ("open Proof\nopen scoped Notation\n", call),
            ("open Proof Notation\n", call),
            ("", f"open scoped Proof.Notation in {call}"),
            ("", f'open scoped Proof.Notation in ∀ n : Nat, {call} = ""'),
        ):
            with self.subTest(command=command, term=term):
                self.assert_ambiguous_interpolation(
                    f"import Proof\n{command}theorem drains_idle : True := by\n  let _ := {term}\n  trivial\n"
                )

    def test_local_interpolation_after_mutual_fails_closed(self) -> None:
        self.assert_ambiguous_interpolation(
            'import Lean\nsection\nlocal macro "describe!" s:interpolatedStr(term) : term => `(s! $s)\n'
            "mutual\n  def first := 0\n  def second := 1\nend\n"
            'theorem drains_idle : True := by\n  let _ := describe! "{(by sorry : Nat)}"\n  trivial\nend\n'
        )

    def test_ambiguous_braces_in_literals_fail_closed(self) -> None:
        prelude = (
            'import Lean\nsection\nlocal macro "describe!" s:interpolatedStr(term) : term => `(s! $s)\n'
            "end\ndef describe! (s : String) : String := s\n"
            "theorem drains_idle : True := by\n"
        )
        self.assert_ambiguous_interpolation(prelude + '  let _ := describe! "{(by sorry : Nat)}"\n  trivial\n')
        self.assert_ambiguous_interpolation('theorem drains_idle : True := trivial\ndef marker := "{"\n')
        self.write(
            PROOFS, prelude + '  let _ := describe! r"{(by sorry : Nat)}"\n  let _ := "literal {value}"\n  trivial\n'
        )
        self.assertEqual(self.run_main(self.root), (0, ""))

    def test_unknown_interpolation_with_nested_quotes_fails_closed(self) -> None:
        self.assert_ambiguous_interpolation(
            'import Lean\nmacro "describe" s:interpolatedStr(term) : term => `(s! $s)\n'
            "theorem drains_idle : True := by\n"
            '  let _ := describe "{if "x" = "y" then (by sorry : Nat) else 0}"\n'
            "  trivial\n"
        )

    def test_admit_projection_with_expression_receiver_fails_closed(self) -> None:
        for claim in ("(show Nat → Nat from (·.admit)) 0 = 0", "(0 : Nat).admit = 0"):
            with self.subTest(claim=claim):
                self.write(PROOFS, f"def Nat.admit (n : Nat) : Nat := n\ntheorem drains_idle : {claim} := rfl\n")
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `admit`", err)

    def test_adjacent_tactic_bullets_with_admit_fail(self) -> None:
        for proof in ("by .admit", "by ·.admit", "by (·.admit)", "(by ·.admit)", "by exact (by ·.admit)"):
            with self.subTest(proof=proof):
                self.write(PROOFS, f"theorem drains_idle : True := {proof}\n")
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `admit`", err)

    def test_quote_inside_lean_guillemet_identifier_does_not_hide_sorry(self) -> None:
        self.write(PROOFS, 'theorem ok : True := trivial\ndef «marker"» := 1\ntheorem bad : False := by sorry\n')
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("contains `sorry`", err)

    def test_theorem_inside_lean_guillemet_identifier_is_not_a_theorem(self) -> None:
        self.write(PROOFS, 'def «"\ntheorem fake» : Nat := 0\n')
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("states no theorem", err)

    def test_guillemet_sorry_ax_fails_and_real_theorem_after_fake_counts(self) -> None:
        self.write(PROOFS, "theorem t : False := «sorryAx» False\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("contains `sorryAx`", err)
        self.write(PROOFS, 'def «"\ntheorem fake» : Nat := 0\ntheorem real : True := trivial\n')
        self.assertEqual(self.run_main(self.root), (0, ""))

    def test_public_theorem_counts_as_theorem(self) -> None:
        for decl in ("public theorem t : True := trivial\n", "@[simp] public protected theorem t : True := trivial\n"):
            with self.subTest(decl=decl):
                self.write(PROOFS, decl)
                self.assertEqual(self.run_main(self.root), (0, ""))

    def test_tests_rs_and_tests_suffix_files_are_not_checked(self) -> None:
        for rel in ("executor/tests.rs", "executor/pool_tests.rs"):
            with self.subTest(rel=rel):
                self.write(f"{SRC}/{rel}", "fn helper() -> u8 { 0 }\n")
                self.assertEqual(self.run_main(self.root), (0, ""))

    def test_forbidden_words_in_lean_strings_and_primed_names_pass(self) -> None:
        self.write(PROOFS, 'theorem h\' : True := trivial\ndef msg : String := "no sorry here"\n')
        self.assertEqual(self.run_main(self.root), (0, ""))

    def test_comment_and_string_contents_do_not_hide_domain_items(self) -> None:
        for text in (
            "// /*\npub struct X;\n// */\n",
            '#[path = "a//b.rs"] mod a; pub struct X;\n',
            '#[doc = "Returns [0, capacity)."]\npub struct X;\n',
            '#[doc = r#"quote " and ["#]\npub struct X;\n',
            "/* outer /* nested */ still comment */\npub struct X;\n",
            "#[doc = '['] mod a;\npub struct X;\n",
            "#[doc = stringify!(b'[')]\npub struct X;\n",
        ):
            with self.subTest(text=text):
                self.assertFalse(check_domain_lean_coverage.is_module_wiring(text))

    def test_wiring_with_comment_markers_in_comments_and_strings_stays_wiring(self) -> None:
        text = (
            '/* outer /* nested */ */\n// it\'s a "note" with /* and [\n'
            '#[path = "x//y.rs"]\nmod x;\n#[doc = "[["]\npub use x::X;\n'
            "mod r#type;\npub use r#type::*;\n"
        )
        self.assertTrue(check_domain_lean_coverage.is_module_wiring(text))

    def test_proofs_without_theorem_fail(self) -> None:
        self.write(PROOFS, "def drains_idle : Bool := true\n-- theorem in a comment\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("states no theorem", err)

    def test_file_with_struct_and_fn_named_like_wiring_is_checked(self) -> None:
        self.write(
            f"{SRC}/executor/foo.rs", "mod inner;\npub use inner::Inner;\npub struct Foo;\nfn helper() -> u8 { 0 }\n"
        )
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{SRC}/executor/foo.rs: no target", err)

    def test_inline_module_and_const_are_domain_content(self) -> None:
        for text in ("mod inner { pub struct X; }\n", "pub const LIMIT: u32 = 3;\n", "use a::b;\nimpl X {}\n"):
            with self.subTest(text=text):
                self.assertFalse(check_domain_lean_coverage.is_module_wiring(text))

    def test_mod_and_use_only_files_are_wiring(self) -> None:
        text = "// SPDX\n/* note */\n#![no_std]\n#[cfg(test)]\nmod a_test;\npub(crate) use a::{B, C};\nextern crate alloc;\n"
        self.assertTrue(check_domain_lean_coverage.is_module_wiring(text))

    def test_uncovered_files_in_other_domain_crates_fail_and_pass_once_registered(self) -> None:
        cases = (
            (
                f"{STREAM_SRC}/graph_ops/new_owner_check.rs",
                "StreamNewCheck",
                "tools/lean/product/StreamNewCheck/Proofs.lean",
            ),
            (
                f"{TYPED_SRC}/behavior/new_transition.rs",
                "TypedNewTransition",
                "tools/lean/product/TypedNewTransition/Proofs.lean",
            ),
            (
                f"{REMOTE_SRC}/framing/new_frame_rule.rs",
                "RemoteNewFrame",
                "tools/lean/product/RemoteNewFrame/Proofs.lean",
            ),
        )
        for rel_path, target_name, proofs_path in cases:
            with self.subTest(rel_path=rel_path):
                self.write(rel_path, "pub struct Decision;\n")
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn(f"{rel_path}: no target in {TARGETS_DIR} lists this domain file", err)
                self.assertIn(f'expected: "{rel_path}" in rust_paths of {TARGETS_DIR}/<Name>.json', err)

                self.write(proofs_path, GOOD_PROOFS)
                self.targets[target_name] = {
                    "rust_paths": [rel_path],
                    "lean_paths": [f"tools/lean/product/{target_name}/*"],
                }
                self.save_targets()
                self.assertEqual(self.run_main(self.root), (0, ""))

    def test_baseline_allows_preexisting_uncovered_files_but_blocks_new_ones(self) -> None:
        preexisting = f"{STREAM_SRC}/graph_ops/legacy_bounds.rs"
        newly_added = f"{STREAM_SRC}/graph_ops/new_bounds.rs"
        self.write(preexisting, "pub struct LegacyBounds;\n")
        self.write(BASELINE, json.dumps({"uncovered_files": [preexisting]}))
        self.assertEqual(self.run_main(self.root), (0, ""))

        self.write(newly_added, "pub struct NewBounds;\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{newly_added}: no target", err)
        self.assertNotIn(preexisting, err)

    def test_baseline_growth_above_git_base_fails(self) -> None:
        preexisting = f"{STREAM_SRC}/graph_ops/legacy_bounds.rs"
        added = f"{STREAM_SRC}/graph_ops/sneaky_new.rs"
        self.write(preexisting, "pub struct LegacyBounds;\n")
        self.write(BASELINE, json.dumps({"uncovered_files": [preexisting]}))
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.name", "Test"], cwd=self.root, check=True)
        subprocess.run(["git", "add", "."], cwd=self.root, check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=self.root, check=True)

        self.write(added, "pub struct SneakyNew;\n")
        self.write(BASELINE, json.dumps({"uncovered_files": [preexisting, added]}))
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), contextlib.redirect_stdout(io.StringIO()):
            code = check_domain_lean_coverage.main(["--root", str(self.root), "--base", "HEAD"])
        self.assertEqual(code, 1)
        err = stderr.getvalue()
        self.assertIn(f"{BASELINE}: added baseline entry {added}", err)
        self.assertIn(f"{added}: no target", err)

    def test_malformed_baseline_fails(self) -> None:
        self.write(BASELINE, '{"uncovered_files": "not-a-list"}')
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(BASELINE, err)

    def test_split_proof_files_without_proofs_lean_pass_and_check_sorry(self) -> None:
        numeric_ack = f"{STREAM_SRC}/actor_interop/numeric_ack.rs"
        self.write(numeric_ack, "pub struct NumericAck;\n")
        self.write("tools/lean/product/SplitTarget/Generated.lean", "def generated : Nat := 0\n")
        self.write("tools/lean/product/SplitTarget/Axioms.lean", "axiom ignored_in_axioms : True\n")
        self.write("tools/lean/product/SplitTarget/Matches.lean", GOOD_PROOFS)
        self.targets["SplitTarget"] = {
            "rust_paths": [numeric_ack],
            "lean_paths": ["tools/lean/product/SplitTarget/*"],
            "axioms_file": "SplitTarget/Axioms.lean",
            "extract": {
                "generated_files": [
                    {"generated": "SplitTarget.lean", "committed": "tools/lean/product/SplitTarget/Generated.lean"}
                ]
            },
        }
        self.save_targets()
        self.assertEqual(self.run_main(self.root), (0, ""))

        self.write("tools/lean/product/SplitTarget/Matches.lean", "theorem bad : False := by sorry\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("contains `sorry`", err)

    def test_proofs_lean_importing_split_proof_modules_passes_and_checks_sorry(self) -> None:
        self.write(PROOFS, "import CoreTime\nimport PoolDrain.Matches\n")
        self.write("tools/lean/product/PoolDrain/Matches.lean", "import PoolDrain.Sub.Extra\n")
        self.write("tools/lean/product/PoolDrain/Sub/Extra.lean", GOOD_PROOFS)
        self.assertEqual(self.run_main(self.root), (0, ""))

        self.write(
            "tools/lean/product/PoolDrain/Matches.lean", "import PoolDrain.Sub.Extra\ntheorem bad : False := by sorry\n"
        )
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("tools/lean/product/PoolDrain/Matches.lean contains `sorry`", err)

        self.write("tools/lean/product/PoolDrain/Matches.lean", "import PoolDrain.Sub.Extra\n")
        self.write("tools/lean/product/PoolDrain/Sub/Extra.lean", "theorem bad : False := by sorry\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("tools/lean/product/PoolDrain/Sub/Extra.lean contains `sorry`", err)

        self.write("tools/lean/product/PoolDrain/Sub/Extra.lean", "def helper : Nat := 0\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("states no theorem", err)

    def test_escaped_module_names_resolve_like_plain_names(self) -> None:
        self.write("tools/lean/product/PoolDrain/Sub/Extra.lean", "theorem bad : False := by sorry\n")
        for module in ("PoolDrain.Sub.Extra", "PoolDrain.Sub.«Extra»", "«PoolDrain».«Sub».Extra"):
            self.write(PROOFS, f"import {module}\n{GOOD_PROOFS}")
            code, err = self.run_main(self.root)
            self.assertEqual(code, 1, module)
            self.assertIn("tools/lean/product/PoolDrain/Sub/Extra.lean contains `sorry`", err)

    def test_escaped_dotted_component_keeps_the_full_file_name(self) -> None:
        self.write("tools/lean/product/PoolDrain/Sub/Extra.Proof.lean", "theorem bad : False := by sorry\n")
        self.write(PROOFS, f"import PoolDrain.Sub.«Extra.Proof»\n{GOOD_PROOFS}")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("tools/lean/product/PoolDrain/Sub/Extra.Proof.lean contains `sorry`", err)

    def test_unicode_identifier_import_resolves_to_its_file(self) -> None:
        self.write("tools/lean/product/PoolDrain/Sub/Proof₁.lean", "theorem bad : False := by sorry\n")
        self.write(PROOFS, f"import PoolDrain.Sub.Proof₁\n{GOOD_PROOFS}")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("tools/lean/product/PoolDrain/Sub/Proof₁.lean contains `sorry`", err)

    def test_imports_are_followed_through_non_proof_files(self) -> None:
        self.write(PROOFS, f"import PoolDrain.Spec\n{GOOD_PROOFS}")
        self.write(
            "tools/lean/product/PoolDrain/Spec.lean", "import PoolDrain.Sub.Extra\ndef admit (n : Nat) : Nat := n\n"
        )
        self.write("tools/lean/product/PoolDrain/Sub/Extra.lean", "theorem bad : False := by sorry\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("tools/lean/product/PoolDrain/Sub/Extra.lean contains `sorry`", err)
        self.assertNotIn("tools/lean/product/PoolDrain/Spec.lean", err)

    def test_import_clauses_sharing_a_line_are_all_followed(self) -> None:
        self.write("tools/lean/product/PoolDrain/Sub/Extra.lean", "theorem bad : False := by sorry\n")
        for header in ("import CoreTime import PoolDrain.Sub.Extra", "import CoreTime\nimport PoolDrain.Sub.Extra"):
            self.write(PROOFS, f"{header}\n{GOOD_PROOFS}")
            code, err = self.run_main(self.root)
            self.assertEqual(code, 1, header)
            self.assertIn("tools/lean/product/PoolDrain/Sub/Extra.lean contains `sorry`", err)

    def test_nested_proof_module_imported_by_library_root_is_checked(self) -> None:
        self.write("tools/lean/product/PoolDrain.lean", "import PoolDrain.Proofs\nimport PoolDrain.Nested.Deep\n")
        self.write("tools/lean/product/PoolDrain/Nested/Deep.lean", GOOD_PROOFS)
        self.assertEqual(self.run_main(self.root), (0, ""))

        self.write("tools/lean/product/PoolDrain/Nested/Deep.lean", "theorem bad : False := by sorry\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("tools/lean/product/PoolDrain/Nested/Deep.lean contains `sorry`", err)
        self.assertNotIn("tools/lean/product/PoolDrain.lean", err)

    def test_proofs_lean_cyclic_missing_and_external_imports(self) -> None:
        self.write("tools/lean/product/OtherTarget/Proofs.lean", GOOD_PROOFS)
        self.write(PROOFS, "import PoolDrain.Missing\nimport OtherTarget.Proofs\nimport PoolDrain.CycleA\n")
        self.write("tools/lean/product/PoolDrain/CycleA.lean", "import PoolDrain.CycleB\n")
        self.write("tools/lean/product/PoolDrain/CycleB.lean", "import PoolDrain.CycleA\nimport PoolDrain.Proofs\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("states no theorem", err)

        self.write(
            "tools/lean/product/PoolDrain/CycleB.lean",
            f"import PoolDrain.CycleA\nimport PoolDrain.Proofs\n{GOOD_PROOFS}",
        )
        self.assertEqual(self.run_main(self.root), (0, ""))

        self.write(
            "tools/lean/product/PoolDrain/CycleB.lean", "import PoolDrain.CycleA\ntheorem bad : False := by sorry\n"
        )
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("tools/lean/product/PoolDrain/CycleB.lean contains `sorry`", err)

    def test_proofs_lean_with_sibling_split_proof_and_spec_file(self) -> None:
        self.write(PROOFS, f"import PoolDrain.Spec\n{GOOD_PROOFS}")
        self.write("tools/lean/product/PoolDrain/Spec.lean", "def admit (n : Nat) : Nat := n\n")
        self.write("tools/lean/product/PoolDrain/ExtraProofs.lean", "theorem extra : True := trivial\n")
        self.assertEqual(self.run_main(self.root), (0, ""))

        self.write("tools/lean/product/PoolDrain/ExtraProofs.lean", "theorem extra_bad : False := by sorry\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("tools/lean/product/PoolDrain/ExtraProofs.lean contains `sorry`", err)

    def commit_moved_baseline_entry(self) -> tuple[str, str]:
        old = f"{STREAM_SRC}/graph_ops/legacy_bounds.rs"
        new = f"{STREAM_SRC}/graph_ops/bounds/legacy_bounds.rs"
        self.write(old, "pub struct LegacyBounds;\n")
        self.write(BASELINE, json.dumps({"uncovered_files": [old]}))
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.name", "Test"], cwd=self.root, check=True)
        subprocess.run(["git", "add", "."], cwd=self.root, check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=self.root, check=True)
        (self.root / new).parent.mkdir(parents=True)
        return old, new

    def test_pure_git_mv_renames_its_baseline_entry(self) -> None:
        old, new = self.commit_moved_baseline_entry()
        subprocess.run(["git", "mv", old, new], cwd=self.root, check=True)
        self.write(BASELINE, json.dumps({"uncovered_files": [new]}))
        self.assertEqual(self.run_main(self.root, ["--base", "HEAD"]), (0, ""))

    def test_move_with_a_content_change_is_a_new_baseline_entry(self) -> None:
        old, new = self.commit_moved_baseline_entry()
        subprocess.run(["git", "mv", old, new], cwd=self.root, check=True)
        self.write(new, "pub struct LegacyBounds(u8);\n")
        self.write(BASELINE, json.dumps({"uncovered_files": [new]}))
        code, err = self.run_main(self.root, ["--base", "HEAD"])
        self.assertEqual(code, 1)
        self.assertIn(f"{BASELINE}: added baseline entry {new}", err)
        self.assertIn(f"{new}: no target", err)

    def test_copy_that_keeps_the_old_file_is_a_new_baseline_entry(self) -> None:
        old, new = self.commit_moved_baseline_entry()
        shutil.copy(self.root / old, self.root / new)
        self.write(BASELINE, json.dumps({"uncovered_files": [new]}))
        code, err = self.run_main(self.root, ["--base", "HEAD"])
        self.assertEqual(code, 1)
        self.assertIn(f"{BASELINE}: added baseline entry {new}", err)

    def test_overwriting_a_file_that_existed_at_the_base_is_a_new_baseline_entry(self) -> None:
        old, _ = self.commit_moved_baseline_entry()
        existing = f"{STREAM_SRC}/graph_ops/other_bounds.rs"
        self.write(existing, "pub struct OtherBounds;\n")
        subprocess.run(["git", "add", existing], cwd=self.root, check=True)
        subprocess.run(["git", "commit", "-q", "-m", "existing"], cwd=self.root, check=True)
        shutil.copy(self.root / old, self.root / existing)
        (self.root / old).unlink()
        self.write(BASELINE, json.dumps({"uncovered_files": [existing]}))
        code, err = self.run_main(self.root, ["--base", "HEAD"])
        self.assertEqual(code, 1)
        self.assertIn(f"{BASELINE}: added baseline entry {existing}", err)

    def test_one_moved_file_backs_only_one_new_baseline_entry(self) -> None:
        old, new = self.commit_moved_baseline_entry()
        twin = f"{STREAM_SRC}/graph_ops/bounds/twin_bounds.rs"
        subprocess.run(["git", "mv", old, new], cwd=self.root, check=True)
        shutil.copy(self.root / new, self.root / twin)
        self.write(BASELINE, json.dumps({"uncovered_files": [new, twin]}))
        code, err = self.run_main(self.root, ["--base", "HEAD"])
        self.assertEqual(code, 1)
        self.assertIn(f"{BASELINE}: added baseline entry {twin}", err)
        self.assertNotIn(f"added baseline entry {new}", err)

    def test_unreadable_base_fails_closed_even_with_baseline_exemption(self) -> None:
        preexisting = f"{STREAM_SRC}/graph_ops/legacy_bounds.rs"
        self.write(preexisting, "pub struct LegacyBounds;\n")
        self.write(BASELINE, json.dumps({"uncovered_files": [preexisting]}))

        code, err = self.run_main(self.root, ["--base", "HEAD"])
        self.assertEqual(code, 1)
        self.assertIn("cannot read git base", err)
        self.assertIn(f"{preexisting}: no target", err)

        code, err = self.run_main(self.root, ["--base", ""])
        self.assertEqual(code, 1)
        self.assertIn("cannot read git base", err)
        self.assertIn(f"{preexisting}: no target", err)

        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.name", "Test"], cwd=self.root, check=True)
        subprocess.run(["git", "add", "."], cwd=self.root, check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=self.root, check=True)

        code, err = self.run_main(self.root, ["--base", "nonexistent-ref"])
        self.assertEqual(code, 1)
        self.assertIn("cannot read git base 'nonexistent-ref'", err)
        self.assertIn(f"{preexisting}: no target", err)

        self.assertEqual(self.run_main(self.root, ["--base", "HEAD"]), (0, ""))

    def test_unreadable_baseline_blob_at_base_fails_closed(self) -> None:
        self.write(BASELINE, json.dumps({"uncovered_files": []}))
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.name", "Test"], cwd=self.root, check=True)
        subprocess.run(["git", "add", "."], cwd=self.root, check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=self.root, check=True)
        self.assertEqual(self.run_main(self.root, ["--base", "HEAD"]), (0, ""))

        blob = subprocess.run(
            ["git", "rev-parse", f"HEAD:{BASELINE}"], cwd=self.root, check=True, capture_output=True, text=True
        ).stdout.strip()
        (self.root / ".git" / "objects" / blob[:2] / blob[2:]).unlink()
        code, err = self.run_main(self.root, ["--base", "HEAD"])
        self.assertEqual(code, 1)
        self.assertIn(f"{BASELINE}: cannot read HEAD:{BASELINE}", err)

    def test_valid_base_without_baseline_file_rejects_new_exemptions(self) -> None:
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=self.root, check=True)
        subprocess.run(["git", "config", "user.name", "Test"], cwd=self.root, check=True)
        subprocess.run(["git", "add", "."], cwd=self.root, check=True)
        subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=self.root, check=True)

        self.assertEqual(self.run_main(self.root, ["--base", "HEAD"]), (0, ""))

        added = f"{STREAM_SRC}/graph_ops/new_exempt.rs"
        self.write(added, "pub struct NewExempt;\n")
        self.write(BASELINE, json.dumps({"uncovered_files": [added]}))
        code, err = self.run_main(self.root, ["--base", "HEAD"])
        self.assertEqual(code, 1)
        self.assertIn(f"{BASELINE}: added baseline entry {added}", err)
        self.assertIn(f"{added}: no target", err)

    def test_new_file_in_real_tree_without_registration_fails(self) -> None:
        tree = self.root / "real"
        real_domain_crates = check_domain_lean_coverage.discover_domain_crates(ROOT)
        for crate in real_domain_crates:
            crate_src = ROOT / crate.rel_dir / "src"
            shutil.copytree(crate_src, tree / crate.rel_dir / "src")
            manifest = tree / crate.rel_dir / "Cargo.toml"
            manifest.write_text(
                f'[package]\nname = "{crate.name}"\nversion = "0.1.0"\nedition = "2021"\n', encoding="utf-8"
            )
        (tree / "Cargo.toml").write_text(
            "[workspace]\nmembers = [\n"
            + "".join(f'  "{crate.rel_dir}",\n' for crate in real_domain_crates)
            + ']\nresolver = "2"\n',
            encoding="utf-8",
        )
        lean_files = [path for _, path in lean_axioms_parse.discover_lean_files(ROOT)]
        for source in (*(ROOT / TARGETS_DIR).glob("*.json"), *lean_files):
            dest = tree / source.relative_to(ROOT)
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(source, dest)
        baseline_src = ROOT / BASELINE
        if baseline_src.is_file():
            dest = tree / BASELINE
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(baseline_src, dest)
        self.assertEqual(self.run_main(tree), (0, ""))
        for new_rel in (f"{SRC}/supervision/new_policy.rs", f"{STREAM_SRC}/graph_ops/new_policy.rs"):
            with self.subTest(new_rel=new_rel):
                target_file = tree / new_rel
                target_file.write_text("pub struct NewPolicy;\n", encoding="utf-8")
                try:
                    code, err = self.run_main(tree)
                    self.assertEqual(code, 1)
                    self.assertIn(f"{new_rel}: no target", err)
                finally:
                    target_file.unlink()

    def test_two_level_layout_checks_domain_files_and_detects_hidden_crate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            two = Path(tmp)
            crate_dir = two / "crates/actor/kernel-domain"
            (crate_dir / "src/executor").mkdir(parents=True)
            (two / "Cargo.toml").write_text(
                '[workspace]\nmembers = ["crates/actor/kernel-domain"]\nresolver = "2"\n', encoding="utf-8"
            )
            (crate_dir / "Cargo.toml").write_text(
                '[package]\nname = "fraktor-actor-kernel-domain"\nversion = "0.1.0"\nedition = "2021"\n',
                encoding="utf-8",
            )
            (crate_dir / "src/lib.rs").write_text("#![no_std]\npub mod executor;\n", encoding="utf-8")
            decision = "crates/actor/kernel-domain/src/executor/pool_drain_decision.rs"
            (two / decision).write_text("pub enum PoolDrainDecision { Drain }\n", encoding="utf-8")
            (two / PROOFS).parent.mkdir(parents=True)
            (two / PROOFS).write_text(GOOD_PROOFS, encoding="utf-8")
            (two / TARGETS_DIR).mkdir(parents=True)
            (two / f"{TARGETS_DIR}/PoolDrain.json").write_text(
                json.dumps(
                    {"rust_paths": [decision], "lean_paths": ["tools/lean/product/PoolDrain/*"], "src_dir": "product"}
                ),
                encoding="utf-8",
            )
            self.assertEqual(self.run_main(two), (0, ""))

            # Unregistered domain file in 2-level layout fails.
            unregistered = "crates/actor/kernel-domain/src/executor/extra.rs"
            (two / unregistered).write_text("pub struct Extra;\n", encoding="utf-8")
            code, err = self.run_main(two)
            self.assertEqual(code, 1)
            self.assertIn(f"{unregistered}: no target", err)
            (two / unregistered).unlink()

            # Hiding a crate from workspace members fails and names it.
            hidden = two / "crates/stream/kernel-domain"
            (hidden / "src").mkdir(parents=True)
            (hidden / "Cargo.toml").write_text(
                '[package]\nname = "fraktor-stream-kernel-domain"\nversion = "0.1.0"\nedition = "2021"\n',
                encoding="utf-8",
            )
            (hidden / "src/lib.rs").write_text("pub struct Hidden;\n", encoding="utf-8")
            code, err = self.run_main(two)
            self.assertEqual(code, 1)
            self.assertIn("crates/stream/kernel-domain/Cargo.toml", err)

    def test_domain_crate_without_src_dir_fails_and_names_it(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            two = Path(tmp)
            actor_dir = two / "crates/actor/kernel-domain"
            (actor_dir / "src/executor").mkdir(parents=True)
            stream_dir = two / "crates/stream/kernel-domain"
            stream_dir.mkdir(parents=True)
            (two / "Cargo.toml").write_text(
                '[workspace]\nmembers = ["crates/actor/kernel-domain", "crates/stream/kernel-domain"]\nresolver = "2"\n',
                encoding="utf-8",
            )
            (actor_dir / "Cargo.toml").write_text(
                '[package]\nname = "fraktor-actor-kernel-domain"\nversion = "0.1.0"\nedition = "2021"\n',
                encoding="utf-8",
            )
            (actor_dir / "src/lib.rs").write_text("#![no_std]\npub mod executor;\n", encoding="utf-8")
            decision = "crates/actor/kernel-domain/src/executor/pool_drain_decision.rs"
            (two / decision).write_text("pub enum PoolDrainDecision { Drain }\n", encoding="utf-8")
            (stream_dir / "Cargo.toml").write_text(
                '[package]\nname = "fraktor-stream-kernel-domain"\nversion = "0.1.0"\nedition = "2021"\n\n'
                '[[bin]]\nname = "stream_domain"\npath = "main.rs"\n',
                encoding="utf-8",
            )
            (stream_dir / "main.rs").write_text("fn main() {}\n", encoding="utf-8")
            (two / PROOFS).parent.mkdir(parents=True)
            (two / PROOFS).write_text(GOOD_PROOFS, encoding="utf-8")
            (two / TARGETS_DIR).mkdir(parents=True)
            (two / f"{TARGETS_DIR}/PoolDrain.json").write_text(
                json.dumps(
                    {"rust_paths": [decision], "lean_paths": ["tools/lean/product/PoolDrain/*"], "src_dir": "product"}
                ),
                encoding="utf-8",
            )
            code, err = self.run_main(two)
            self.assertEqual(code, 1)
            self.assertIn(
                "crates/stream/kernel-domain/src: domain crate `fraktor-stream-kernel-domain` has no src/ directory",
                err,
            )


if __name__ == "__main__":
    unittest.main()
