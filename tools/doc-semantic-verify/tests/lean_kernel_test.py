#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit and CLI tests for the SV2 Mathlib-free Lean 4 verification kernel."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from io import StringIO
from pathlib import Path
from typing import Any
from unittest import mock

TOOL_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = TOOL_ROOT / "scripts"
LEAN_DIR = TOOL_ROOT / "lean"
SCHEMA_DIR = TOOL_ROOT / "schema"
LINKML_PATH = SCHEMA_DIR / "doc_semantics.yaml"
JSON_SCHEMA_PATH = SCHEMA_DIR / "doc_semantics.schema.json"
SYNTAX_PATH = LEAN_DIR / "DocSemanticVerify" / "Syntax.lean"
LOADER_PATH = LEAN_DIR / "DocSemanticVerify" / "JsonLoader.lean"
BINARY_PATH = LEAN_DIR / ".lake" / "build" / "bin" / "doc-semantic-verify"

if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import check_lean_proofs


def _make_claim(
    claim_id: str,
    lang: str,
    subject: str,
    predicate: str,
    obj: str,
    polarity: str,
    modality: str,
    file_path: str,
    line: int,
    quote: str,
    provenance: str = "mechanical",
    is_proved: bool = False,
) -> dict[str, Any]:
    return {
        "id": claim_id,
        "lang": lang,
        "subject": subject,
        "predicate": predicate,
        "object": obj,
        "polarity": polarity,
        "modality": modality,
        "provenance": provenance,
        "is_proved": is_proved,
        "evidence": {"file": file_path, "line": line, "quote": quote},
    }


def _base_bilingual_ir(claims: list[dict[str, Any]], edges: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    return {
        "schema_version": "1.0.0",
        "sources": [
            {"path": "website/docs/common/architecture.md", "lang": "en", "sha256": "0" * 63 + "1"},
            {"path": "website/docs/common/architecture.ja.md", "lang": "ja", "sha256": "0" * 63 + "2"},
        ],
        "claims": claims,
        "hierarchy_edges": edges or [],
        "parity_warnings": [],
        "dropped_diagnostics": [],
    }


class ProofHygieneAndContractTests(unittest.TestCase):
    def test_real_files_pass_sorry_omega_and_vocab_contract(self) -> None:
        self.assertEqual(check_lean_proofs.check_sorry_and_omega(LEAN_DIR), [])
        self.assertEqual(
            check_lean_proofs.check_vocab_contract_3way(LINKML_PATH, JSON_SCHEMA_PATH, SYNTAX_PATH, LOADER_PATH), []
        )

    def test_detects_sorry_and_omega_outside_comments(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            lean_dir = Path(tmp)
            (lean_dir / "BadSorry.lean").write_text(
                "-- sorry in comment is fine\ntheorem t : True := by\n  sorry\n", encoding="utf-8"
            )
            (lean_dir / "BadOmega.lean").write_text(
                "/- omega in block comment is fine -/\ntheorem u : 1 = 1 := by\n  omega\n", encoding="utf-8"
            )
            (lean_dir / "CharLiteralQuote.lean").write_text(
                "theorem checked : True := True.intro\n"
                "def quote : Char := '\"'\n"
                "theorem unchecked : True := by\n"
                "  sorry\n",
                encoding="utf-8",
            )
            (lean_dir / "RawStringQuote.lean").write_text(
                'def raw1 : String := r#"a " b"#\n'
                'def raw2 : String := r##"x "# y " z"##\n'
                "theorem unchecked_raw : True := by\n"
                "  sorry\n",
                encoding="utf-8",
            )
            errors = check_lean_proofs.check_sorry_and_omega(lean_dir)
            self.assertEqual(len(errors), 4)
            self.assertTrue(any("BadSorry.lean:3" in e and "`sorry`" in e for e in errors))
            self.assertTrue(any("BadOmega.lean:3" in e and "`omega`" in e for e in errors))
            self.assertTrue(any("CharLiteralQuote.lean:4" in e and "`sorry`" in e for e in errors))
            self.assertTrue(any("RawStringQuote.lean:4" in e and "`sorry`" in e for e in errors))

    def test_detects_disallowed_axiom_in_print_axioms_output(self) -> None:
        good_output = (
            "'DocSemanticVerify.t1' does not depend on any axioms\n"
            "'DocSemanticVerify.t2' depends on axioms: [propext, Classical.choice, Quot.sound]\n"
        )
        self.assertEqual(
            check_lean_proofs.parse_print_axioms_output(good_output, ["DocSemanticVerify.t1", "DocSemanticVerify.t2"]),
            [],
        )

        bad_output = "'DocSemanticVerify.t1' depends on axioms: [propext, sorryAx]\n"
        errors = check_lean_proofs.parse_print_axioms_output(bad_output, ["DocSemanticVerify.t1"])
        self.assertEqual(len(errors), 1)
        self.assertIn("sorryAx", errors[0])

    def test_primed_theorem_discovery_and_print_axioms_parsing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            lean_dir = Path(tmp)
            (lean_dir / "Primed.lean").write_text(
                "namespace DocSemanticVerify\n"
                "theorem checked : True := by trivial\n"
                "theorem checked' : True := by trivial\n"
                "theorem checked'' : True := by trivial\n"
                "theorem α : True := by trivial\n"
                "lemma β' : True := by trivial\n"
                "end DocSemanticVerify\n",
                encoding="utf-8",
            )
            discovered = check_lean_proofs.discover_theorems(lean_dir)
            self.assertEqual(
                discovered,
                [
                    "DocSemanticVerify.checked",
                    "DocSemanticVerify.checked'",
                    "DocSemanticVerify.checked''",
                    "DocSemanticVerify.α",
                    "DocSemanticVerify.β'",
                ],
            )
            good_output = (
                "'DocSemanticVerify.checked' does not depend on any axioms\n"
                "'DocSemanticVerify.checked'' does not depend on any axioms\n"
                "'DocSemanticVerify.checked''' depends on axioms: [propext, Quot.sound]\n"
                "'DocSemanticVerify.α' does not depend on any axioms\n"
                "'DocSemanticVerify.β'' depends on axioms: [propext]\n"
            )
            self.assertEqual(check_lean_proofs.parse_print_axioms_output(good_output, discovered), [])

            bad_output = (
                "'DocSemanticVerify.checked' does not depend on any axioms\n"
                "'DocSemanticVerify.checked'' depends on axioms: [propext, sorryAx]\n"
                "'DocSemanticVerify.checked''' does not depend on any axioms\n"
                "'DocSemanticVerify.α' does not depend on any axioms\n"
                "'DocSemanticVerify.β'' does not depend on any axioms\n"
            )
            errors = check_lean_proofs.parse_print_axioms_output(bad_output, discovered)
            self.assertEqual(len(errors), 1)
            self.assertIn("DocSemanticVerify.checked'", errors[0])
            self.assertIn("sorryAx", errors[0])

    def test_vocab_contract_fails_closed_on_mutated_lean_vocab(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            mutated_syntax = tmp_dir / "Syntax.lean"
            mutated_syntax.write_text(
                SYNTAX_PATH.read_text(encoding="utf-8").replace("  | disjoint\n", "", 1), encoding="utf-8"
            )
            errors = check_lean_proofs.check_vocab_contract_3way(
                LINKML_PATH, JSON_SCHEMA_PATH, mutated_syntax, LOADER_PATH
            )
            self.assertTrue(any("AllowedPredicate" in e and "Lean Syntax.lean" in e for e in errors))

            mutated_loader = tmp_dir / "JsonLoader.lean"
            mutated_loader.write_text(
                LOADER_PATH.read_text(encoding="utf-8").replace('| "depends_on" => .ok .depends_on', "", 1),
                encoding="utf-8",
            )
            loader_errors = check_lean_proofs.check_vocab_contract_3way(
                LINKML_PATH, JSON_SCHEMA_PATH, SYNTAX_PATH, mutated_loader
            )
            self.assertTrue(any("AllowedPredicate" in e and "Lean JsonLoader.lean" in e for e in loader_errors))

            commented_loader = tmp_dir / "JsonLoaderCommented.lean"
            commented_loader.write_text(
                LOADER_PATH.read_text(encoding="utf-8").replace(
                    '| "depends_on" => .ok .depends_on', '/-\n    | "depends_on" => .ok .depends_on\n    -/', 1
                ),
                encoding="utf-8",
            )
            commented_errors = check_lean_proofs.check_vocab_contract_3way(
                LINKML_PATH, JSON_SCHEMA_PATH, SYNTAX_PATH, commented_loader
            )
            self.assertTrue(any("AllowedPredicate" in e and "Lean JsonLoader.lean" in e for e in commented_errors))

            line_commented_loader = tmp_dir / "JsonLoaderLineCommented.lean"
            line_commented_loader.write_text(
                LOADER_PATH.read_text(encoding="utf-8").replace(
                    '| "depends_on" => .ok .depends_on', '-- | "depends_on" => .ok .depends_on', 1
                ),
                encoding="utf-8",
            )
            line_commented_errors = check_lean_proofs.check_vocab_contract_3way(
                LINKML_PATH, JSON_SCHEMA_PATH, SYNTAX_PATH, line_commented_loader
            )
            self.assertTrue(any("AllowedPredicate" in e and "Lean JsonLoader.lean" in e for e in line_commented_errors))

            raw_string_loader = tmp_dir / "JsonLoaderRawString.lean"
            raw_string_loader.write_text(
                LOADER_PATH.read_text(encoding="utf-8").replace(
                    '| "depends_on" => .ok .depends_on',
                    'let _fake := r#"\n    | "depends_on" => .ok .depends_on\n    "#',
                    1,
                ),
                encoding="utf-8",
            )
            raw_string_errors = check_lean_proofs.check_vocab_contract_3way(
                LINKML_PATH, JSON_SCHEMA_PATH, SYNTAX_PATH, raw_string_loader
            )
            self.assertTrue(any("AllowedPredicate" in e and "Lean JsonLoader.lean" in e for e in raw_string_errors))

    def test_discover_theorems_includes_attributes_modifiers_and_lemmas(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            lean_dir = Path(tmp)
            (lean_dir / "Decls.lean").write_text(
                """namespace DocSemanticVerify
theorem plain_thm : True := by trivial
theorem checked : True := by trivial
theorem checked' : True := by trivial
lemma checked_lemma' : True := by trivial
@[simp] theorem simp_thm : True := by trivial
@[simp, ext] protected theorem simp_protected_thm : True := by trivial
protected theorem protected_thm : True := by trivial
noncomputable theorem noncomp_thm : True := by trivial
lemma public_lemma : True := by trivial
protected noncomputable lemma prot_noncomp_lemma : True := by trivial
@[private_attr] theorem attr_with_private_name : True := by trivial
@[simp]
theorem multiline_attr_thm : True := by trivial
private theorem hidden_thm : True := by trivial
private lemma hidden_lemma : True := by trivial
@[simp] private theorem hidden_simp_thm : True := by trivial
-- theorem commented_thm : True := by trivial
/- lemma block_commented_lemma : True := by trivial -/
end DocSemanticVerify
""",
                encoding="utf-8",
            )
            discovered = check_lean_proofs.discover_theorems(lean_dir)
            self.assertEqual(
                discovered,
                sorted(
                    [
                        "DocSemanticVerify.plain_thm",
                        "DocSemanticVerify.simp_thm",
                        "DocSemanticVerify.simp_protected_thm",
                        "DocSemanticVerify.protected_thm",
                        "DocSemanticVerify.noncomp_thm",
                        "DocSemanticVerify.public_lemma",
                        "DocSemanticVerify.prot_noncomp_lemma",
                        "DocSemanticVerify.attr_with_private_name",
                        "DocSemanticVerify.checked",
                        "DocSemanticVerify.checked'",
                        "DocSemanticVerify.checked_lemma'",
                        "DocSemanticVerify.multiline_attr_thm",
                    ]
                ),
            )

    def test_check_axioms_runs_probe_and_enforces_allowed_axioms(self) -> None:
        theorems = check_lean_proofs.discover_theorems(LEAN_DIR)
        self.assertGreater(len(theorems), 0)
        captured_probe: list[str] = []
        invoked_cmds: list[list[str]] = []

        def fake_run_ok(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            invoked_cmds.append(cmd)
            if "build" in cmd:
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
            probe_path = Path(cmd[-1])
            captured_probe.append(probe_path.read_text(encoding="utf-8"))
            stdout = "\n".join(f"'{name}' depends on axioms: [propext, Quot.sound]" for name in theorems) + "\n"
            return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")

        with mock.patch.object(check_lean_proofs.subprocess, "run", side_effect=fake_run_ok):
            self.assertEqual(check_lean_proofs.check_axioms(LEAN_DIR), [])
        self.assertEqual(len(invoked_cmds), 2)
        self.assertIn("build", invoked_cmds[0])
        self.assertIn("env", invoked_cmds[1])
        self.assertEqual(len(captured_probe), 1)
        self.assertIn("import DocSemanticVerify", captured_probe[0])
        for name in theorems:
            self.assertIn(f"#print axioms {name}", captured_probe[0])

        build_fail_cmds: list[list[str]] = []

        def fake_run_build_fail(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            build_fail_cmds.append(cmd)
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="build broken")

        with mock.patch.object(check_lean_proofs.subprocess, "run", side_effect=fake_run_build_fail):
            build_errors = check_lean_proofs.check_axioms(LEAN_DIR)
        self.assertEqual(len(build_fail_cmds), 1)
        self.assertTrue(any("lake build" in err for err in build_errors))

        def fake_run_bad_axiom(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if "build" in cmd:
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
            stdout = f"'{theorems[0]}' depends on axioms: [propext, sorryAx]\n"
            return subprocess.CompletedProcess(cmd, 0, stdout=stdout, stderr="")

        with mock.patch.object(check_lean_proofs.subprocess, "run", side_effect=fake_run_bad_axiom):
            errors = check_lean_proofs.check_axioms(LEAN_DIR)
        self.assertTrue(any("sorryAx" in err for err in errors))

        with mock.patch.object(check_lean_proofs.subprocess, "run", side_effect=FileNotFoundError("lake not found")):
            missing_errors = check_lean_proofs.check_axioms(LEAN_DIR)
        self.assertEqual(len(missing_errors), 1)
        self.assertTrue("lake build" in missing_errors[0] or "lake env lean" in missing_errors[0])

    def test_check_lean_proofs_main_runs_axioms_and_fails_closed(self) -> None:
        theorems = check_lean_proofs.discover_theorems(LEAN_DIR)
        ok_stdout = "\n".join(f"'{name}' does not depend on any axioms" for name in theorems) + "\n"

        def fake_run_ok(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(cmd, 0, stdout=ok_stdout, stderr="")

        stdout_buf = StringIO()
        stderr_buf = StringIO()
        with (
            mock.patch.object(check_lean_proofs.subprocess, "run", side_effect=fake_run_ok),
            mock.patch.object(sys, "stdout", stdout_buf),
            mock.patch.object(sys, "stderr", stderr_buf),
        ):
            rc = check_lean_proofs.main([])
        self.assertEqual(rc, 0, msg=stderr_buf.getvalue())
        self.assertIn("axioms=std3", stdout_buf.getvalue())

        def fake_run_fail(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="lake failed")

        err_buf = StringIO()
        with (
            mock.patch.object(check_lean_proofs.subprocess, "run", side_effect=fake_run_fail),
            mock.patch.object(sys, "stderr", err_buf),
        ):
            rc_fail = check_lean_proofs.main([])
        self.assertEqual(rc_fail, 1)
        self.assertIn("ERROR:", err_buf.getvalue())

    def test_ensure_lean_kernel_binary_fails_closed_when_required_and_lake_missing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing_bin = Path(tmp) / "doc-semantic-verify"
            with self.assertRaises(RuntimeError):
                ensure_lean_kernel_binary(
                    binary_path=missing_bin, lean_dir=LEAN_DIR, env={"PATH": "", "FRAKTOR_REQUIRE_LEAN_KERNEL": "1"}
                )
            with self.assertRaises(unittest.SkipTest):
                ensure_lean_kernel_binary(binary_path=missing_bin, lean_dir=LEAN_DIR, env={"PATH": ""})
            with self.assertRaises(unittest.SkipTest):
                ensure_lean_kernel_binary(
                    binary_path=missing_bin, lean_dir=LEAN_DIR, env={"PATH": "", "GITHUB_ACTIONS": "true"}
                )

    def test_ensure_lean_kernel_binary_skips_local_lake_build_without_ci_or_opt_in(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing_bin = Path(tmp) / "doc-semantic-verify"
            with (
                mock.patch.object(shutil, "which", return_value="/usr/bin/lake"),
                mock.patch.object(subprocess, "run") as mock_run,
                self.assertRaises(unittest.SkipTest),
            ):
                ensure_lean_kernel_binary(binary_path=missing_bin, lean_dir=LEAN_DIR, env={"PATH": "/usr/bin"})
            mock_run.assert_not_called()

            existing_bin = Path(tmp) / "existing-doc-semantic-verify"
            existing_bin.write_text("#!/bin/sh\n", encoding="utf-8")
            with (
                mock.patch.object(shutil, "which", return_value="/usr/bin/lake"),
                mock.patch.object(subprocess, "run") as mock_run,
            ):
                ensure_lean_kernel_binary(binary_path=existing_bin, lean_dir=LEAN_DIR, env={"PATH": "/usr/bin"})
            mock_run.assert_not_called()

    def test_ensure_lean_kernel_binary_runs_lake_build_in_ci_or_when_opted_in(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            missing_bin = Path(tmp) / "doc-semantic-verify"
            existing_bin = Path(tmp) / "existing-doc-semantic-verify"
            existing_bin.write_text("#!/bin/sh\n", encoding="utf-8")
            failed_build = subprocess.CompletedProcess(["lake", "build"], 1, stdout="", stderr="build error")
            ok_build = subprocess.CompletedProcess(["lake", "build"], 0, stdout="", stderr="")

            for env in (
                {"PATH": "/usr/bin", "GITHUB_ACTIONS": "true"},
                {"PATH": "/usr/bin", "FRAKTOR_REQUIRE_LEAN_KERNEL": "1"},
            ):
                with (
                    self.subTest(env=env, case="build-fails"),
                    mock.patch.object(shutil, "which", return_value="/usr/bin/lake"),
                    mock.patch.object(subprocess, "run", return_value=failed_build) as mock_run,
                    self.assertRaises(RuntimeError),
                ):
                    ensure_lean_kernel_binary(binary_path=missing_bin, lean_dir=LEAN_DIR, env=env)
                mock_run.assert_called_once()

                with (
                    self.subTest(env=env, case="rebuilds-existing-binary"),
                    mock.patch.object(shutil, "which", return_value="/usr/bin/lake"),
                    mock.patch.object(subprocess, "run", return_value=ok_build) as mock_run,
                ):
                    ensure_lean_kernel_binary(binary_path=existing_bin, lean_dir=LEAN_DIR, env=env)
                mock_run.assert_called_once()


def _allow_lake_build(env: dict[str, str] | os._Environ[str]) -> bool:
    return env.get("GITHUB_ACTIONS") == "true" or env.get("FRAKTOR_REQUIRE_LEAN_KERNEL") == "1"


def ensure_lean_kernel_binary(
    binary_path: Path = BINARY_PATH, lean_dir: Path = LEAN_DIR, env: dict[str, str] | None = None
) -> None:
    """Build the Lean kernel binary in CI or when opted in, or skip locally."""
    active_env = os.environ if env is None else env
    require_kernel = active_env.get("FRAKTOR_REQUIRE_LEAN_KERNEL") == "1"
    lake_available = shutil.which("lake", path=active_env.get("PATH")) is not None
    if _allow_lake_build(active_env) and lake_available:
        proc = subprocess.run(["lake", "build"], cwd=str(lean_dir), capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"lake build failed: {proc.stderr or proc.stdout}")
        if not binary_path.is_file():
            raise RuntimeError(f"lake build succeeded but expected binary was not found at {binary_path}")
        return
    if binary_path.is_file():
        return
    if require_kernel:
        raise RuntimeError(
            "FRAKTOR_REQUIRE_LEAN_KERNEL=1 requires the Lean kernel binary or `lake` on PATH, but neither is available"
        )
    if lake_available:
        raise unittest.SkipTest(
            "Skipping local `lake build` outside GitHub Actions "
            "(set FRAKTOR_REQUIRE_LEAN_KERNEL=1 to run the Lean kernel build locally)"
        )
    raise unittest.SkipTest(
        "Lean binary not built and `lake` is not available (set FRAKTOR_REQUIRE_LEAN_KERNEL=1 to fail closed)"
    )


class LeanKernelCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        ensure_lean_kernel_binary()

    def _run_kernel(self, ir: dict[str, Any]) -> subprocess.CompletedProcess[str]:
        with tempfile.NamedTemporaryFile("w", suffix=".json", encoding="utf-8", delete=False) as handle:
            json.dump(ir, handle, ensure_ascii=False)
            ir_path = Path(handle.name)
        try:
            return subprocess.run([str(BINARY_PATH), str(ir_path)], capture_output=True, text=True, check=False)
        finally:
            ir_path.unlink(missing_ok=True)

    def test_consistent_bilingual_pair_returns_sat(self) -> None:
        ir = _base_bilingual_ir(
            [
                _make_claim(
                    "en_1",
                    "en",
                    "actor_kernel",
                    "depends_on",
                    "std_library",
                    "AFF",
                    "MUST_NOT",
                    "website/docs/common/architecture.md",
                    10,
                    "`fraktor-actor-kernel` must not depend on `std`.",
                ),
                _make_claim(
                    "ja_1",
                    "ja",
                    "actor_kernel",
                    "depends_on",
                    "std_library",
                    "AFF",
                    "MUST_NOT",
                    "website/docs/common/architecture.ja.md",
                    12,
                    "`fraktor-actor-kernel` は `std` に依存してはならない。",
                ),
            ]
        )
        proc = self._run_kernel(ir)
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["status"], "SAT")
        self.assertEqual(payload["contradictions"], [])
        self.assertEqual(payload["parity_warnings"], [])

    def test_en_only_contradiction_returns_unsat(self) -> None:
        ir = _base_bilingual_ir(
            [
                _make_claim(
                    "en_1",
                    "en",
                    "actor_kernel",
                    "depends_on",
                    "std_library",
                    "AFF",
                    "MUST_NOT",
                    "website/docs/common/architecture.md",
                    10,
                    "`fraktor-actor-kernel` must not depend on `std`.",
                ),
                _make_claim(
                    "en_2",
                    "en",
                    "actor_kernel",
                    "depends_on",
                    "std_library",
                    "AFF",
                    "ASSERT",
                    "website/docs/common/architecture.md",
                    25,
                    "`fraktor-actor-kernel` depends on `std`.",
                ),
            ]
        )
        proc = self._run_kernel(ir)
        self.assertEqual(proc.returncode, 1)
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["status"], "UNSAT")
        self.assertEqual(len(payload["contradictions"]), 1)
        self.assertEqual(payload["contradictions"][0]["kind"], "DUTY_BRIDGE_CONFLICT")

    def test_ja_only_contradiction_returns_unsat(self) -> None:
        ir = _base_bilingual_ir(
            [
                _make_claim(
                    "ja_1",
                    "ja",
                    "supervision_strategy",
                    "preserves",
                    "pekko_v2_semantics",
                    "AFF",
                    "ASSERT",
                    "website/docs/common/architecture.ja.md",
                    8,
                    "デフォルトの Supervision 戦略は Pekko v2.0.0 の挙動を保持する。",
                ),
                _make_claim(
                    "ja_2",
                    "ja",
                    "supervision_strategy",
                    "preserves",
                    "pekko_v2_semantics",
                    "NEG",
                    "ASSERT",
                    "website/docs/common/architecture.ja.md",
                    19,
                    "デフォルトの Supervision 戦略は Pekko v2.0.0 の挙動を保持しない。",
                ),
            ]
        )
        proc = self._run_kernel(ir)
        self.assertEqual(proc.returncode, 1)
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["status"], "UNSAT")
        self.assertEqual(payload["contradictions"][0]["kind"], "SAME_LANG_CONFLICT")

    def test_cross_lingual_contradiction_reports_both_file_line_locations(self) -> None:
        ir = _base_bilingual_ir(
            [
                _make_claim(
                    "en_1",
                    "en",
                    "actor_kernel",
                    "depends_on",
                    "std_library",
                    "AFF",
                    "MUST_NOT",
                    "website/docs/common/architecture.md",
                    14,
                    "`fraktor-actor-kernel` must not depend on `std`.",
                ),
                _make_claim(
                    "ja_1",
                    "ja",
                    "actor_kernel",
                    "depends_on",
                    "std_library",
                    "AFF",
                    "ASSERT",
                    "website/docs/common/architecture.ja.md",
                    21,
                    "`fraktor-actor-kernel` は `std` に依存する。",
                ),
            ]
        )
        proc = self._run_kernel(ir)
        self.assertEqual(proc.returncode, 1)
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["status"], "UNSAT")
        self.assertEqual(len(payload["contradictions"]), 1)
        conflict = payload["contradictions"][0]
        self.assertEqual(conflict["kind"], "CROSS_LINGUAL_DUTY_BRIDGE")
        self.assertEqual(conflict["location1"], "website/docs/common/architecture.md:14")
        self.assertEqual(conflict["location2"], "website/docs/common/architecture.ja.md:21")
        self.assertEqual(conflict["evidence1"]["file"], "website/docs/common/architecture.md")
        self.assertEqual(conflict["evidence1"]["line"], 14)
        self.assertEqual(conflict["evidence2"]["file"], "website/docs/common/architecture.ja.md")
        self.assertEqual(conflict["evidence2"]["line"], 21)

    def test_domain_axiom_violation_returns_unsat(self) -> None:
        ir = _base_bilingual_ir(
            [
                _make_claim(
                    "en_1",
                    "en",
                    "kernel_domain",
                    "depends_on",
                    "parking_lot",
                    "AFF",
                    "MUST_NOT",
                    "website/docs/common/architecture.md",
                    30,
                    "`fraktor-actor-kernel-domain` must not depend on `parking_lot`.",
                ),
                _make_claim(
                    "ja_1",
                    "ja",
                    "kernel_domain",
                    "uses",
                    "parking_lot",
                    "AFF",
                    "ASSERT",
                    "website/docs/common/architecture.ja.md",
                    33,
                    "`fraktor-actor-kernel-domain` は `parking_lot` を使用する。",
                ),
            ]
        )
        proc = self._run_kernel(ir)
        self.assertEqual(proc.returncode, 1)
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["status"], "UNSAT")
        self.assertEqual(payload["contradictions"][0]["kind"], "CROSS_LINGUAL_DOMAIN_AXIOM")

    def test_asymmetric_translation_returns_sat_with_parity_warning(self) -> None:
        ir = _base_bilingual_ir(
            [
                _make_claim(
                    "en_only",
                    "en",
                    "cell_local_state",
                    "resets",
                    "incarnation_state",
                    "AFF",
                    "ASSERT",
                    "website/docs/common/architecture.md",
                    40,
                    "`CellLocalState` resets incarnation state.",
                )
            ]
        )
        proc = self._run_kernel(ir)
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["status"], "SAT")
        self.assertEqual(payload["contradictions"], [])
        self.assertEqual(len(payload["parity_warnings"]), 1)
        self.assertEqual(payload["parity_warnings"][0]["present_lang"], "en")
        self.assertEqual(payload["parity_warnings"][0]["missing_lang"], "ja")
        self.assertEqual(payload["parity_warnings"][0]["claim_id"], "en_only")

    def test_unknown_vocab_returns_fromjson_error(self) -> None:
        cases = [("predicate", "invented_predicate"), ("polarity", "MAYBE"), ("modality", "ALWAYS"), ("lang", "fr")]
        for field, bad_value in cases:
            with self.subTest(field=field, bad_value=bad_value):
                claim = _make_claim(
                    "bad_1",
                    "en",
                    "actor_kernel",
                    "depends_on",
                    "std_library",
                    "AFF",
                    "MUST_NOT",
                    "website/docs/common/architecture.md",
                    5,
                    "`fraktor-actor-kernel` must not depend on `std`.",
                )
                claim[field] = bad_value
                proc = self._run_kernel(_base_bilingual_ir([claim]))
                self.assertEqual(proc.returncode, 2)
                self.assertIn("FROMJSON_ERROR", proc.stderr)

    def test_ledger_with_is_proved_true_returns_fromjson_error(self) -> None:
        claim = _make_claim(
            "bad_ledger",
            "en",
            "actor_kernel",
            "depends_on",
            "std_library",
            "AFF",
            "MUST_NOT",
            "website/docs/common/architecture.md",
            5,
            "`fraktor-actor-kernel` must not depend on `std`.",
            provenance="ledger",
            is_proved=True,
        )
        proc = self._run_kernel(_base_bilingual_ir([claim]))
        self.assertEqual(proc.returncode, 2)
        self.assertIn("FROMJSON_ERROR", proc.stderr)

    def test_deontic_modality_with_neg_polarity_returns_fromjson_error(self) -> None:
        for modality in ("MUST", "MUST_NOT", "NOT_DUTY", "MAY", "SHOULD"):
            with self.subTest(modality=modality):
                claim = _make_claim(
                    f"bad_neg_{modality.lower()}",
                    "en",
                    "actor_kernel",
                    "depends_on",
                    "std_library",
                    "NEG",
                    modality,
                    "website/docs/common/architecture.md",
                    11,
                    "`fraktor-actor-kernel` must not depend on `std`.",
                )
                proc = self._run_kernel(_base_bilingual_ir([claim]))
                self.assertEqual(proc.returncode, 2)
                self.assertIn("FROMJSON_ERROR", proc.stderr)
                self.assertIn(f"bad_neg_{modality.lower()}", proc.stderr)

    def test_cross_lingual_hierarchy_cycle_reports_both_edge_locations(self) -> None:
        edges = [
            {
                "id": "e_en_ab",
                "relation": "is_a",
                "source": "type_a",
                "target": "type_b",
                "lang": "en",
                "provenance": "mechanical",
                "evidence": {"file": "website/docs/common/architecture.md", "line": 12, "quote": "A is a B."},
            },
            {
                "id": "e_ja_ba",
                "relation": "is_a",
                "source": "type_b",
                "target": "type_a",
                "lang": "ja",
                "provenance": "mechanical",
                "evidence": {
                    "file": "website/docs/common/architecture.ja.md",
                    "line": 24,
                    "quote": "B は A の一種である。",
                },
            },
        ]
        proc = self._run_kernel(_base_bilingual_ir([], edges=edges))
        self.assertEqual(proc.returncode, 1)
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["status"], "UNSAT")
        cycles = [c for c in payload["contradictions"] if c["kind"] == "CIRCULAR_HIERARCHY"]
        self.assertGreaterEqual(len(cycles), 1)
        first = cycles[0]
        self.assertEqual(first["location1"], "website/docs/common/architecture.md:12")
        self.assertEqual(first["location2"], "website/docs/common/architecture.ja.md:24")
        self.assertEqual(first["claim1_id"], "e_en_ab")
        self.assertEqual(first["claim2_id"], "e_ja_ba")

    def test_cross_lingual_disjoint_violation_reports_both_edge_locations(self) -> None:
        edges = [
            {
                "id": "e_en_disj",
                "relation": "disjoint",
                "source": "actor_kernel",
                "target": "actor_adaptor",
                "lang": "en",
                "provenance": "mechanical",
                "evidence": {
                    "file": "website/docs/common/architecture.md",
                    "line": 15,
                    "quote": "kernel and adaptor are disjoint.",
                },
            },
            {
                "id": "e_ja_isa",
                "relation": "is_a",
                "source": "actor_kernel",
                "target": "actor_adaptor",
                "lang": "ja",
                "provenance": "mechanical",
                "evidence": {
                    "file": "website/docs/common/architecture.ja.md",
                    "line": 28,
                    "quote": "kernel は adaptor の一種である。",
                },
            },
        ]
        proc = self._run_kernel(_base_bilingual_ir([], edges=edges))
        self.assertEqual(proc.returncode, 1)
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["status"], "UNSAT")
        disjoints = [c for c in payload["contradictions"] if c["kind"] == "DISJOINT_CONFLICT"]
        self.assertEqual(len(disjoints), 1)
        conflict = disjoints[0]
        self.assertEqual(conflict["location1"], "website/docs/common/architecture.md:15")
        self.assertEqual(conflict["location2"], "website/docs/common/architecture.ja.md:28")
        self.assertEqual(conflict["claim1_id"], "e_en_disj")
        self.assertEqual(conflict["claim2_id"], "e_ja_isa")

    def test_edge_contradiction_with_overlapping_id_does_not_suppress_claim_parity_warning(self) -> None:
        claim = _make_claim(
            "shared_id",
            "en",
            "cell_local_state",
            "resets",
            "incarnation_state",
            "AFF",
            "ASSERT",
            "website/docs/common/architecture.md",
            40,
            "`CellLocalState` resets incarnation state.",
        )
        edge = {
            "id": "shared_id",
            "relation": "disjoint",
            "source": "actor_kernel",
            "target": "actor_kernel",
            "lang": "en",
            "provenance": "mechanical",
            "evidence": {
                "file": "website/docs/common/architecture.md",
                "line": 50,
                "quote": "kernel is disjoint from itself.",
            },
        }
        proc = self._run_kernel(_base_bilingual_ir([claim], edges=[edge]))
        self.assertEqual(proc.returncode, 1)
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["status"], "UNSAT")
        self.assertEqual(len(payload["contradictions"]), 1)
        self.assertEqual(payload["contradictions"][0]["kind"], "DISJOINT_CONFLICT")
        self.assertEqual(len(payload["parity_warnings"]), 1)
        self.assertEqual(payload["parity_warnings"][0]["claim_id"], "shared_id")

    def test_duplicate_claim_ids_return_fromjson_error(self) -> None:
        c1 = _make_claim(
            "dup_id",
            "en",
            "actor_kernel",
            "depends_on",
            "std_library",
            "AFF",
            "MUST_NOT",
            "website/docs/common/architecture.md",
            10,
            "`fraktor-actor-kernel` must not depend on `std`.",
        )
        c2 = _make_claim(
            "dup_id",
            "en",
            "cell_local_state",
            "resets",
            "incarnation_state",
            "AFF",
            "ASSERT",
            "website/docs/common/architecture.md",
            40,
            "`CellLocalState` resets incarnation state.",
        )
        proc = self._run_kernel(_base_bilingual_ir([c1, c2]))
        self.assertEqual(proc.returncode, 2)
        self.assertIn("FROMJSON_ERROR", proc.stderr)
        self.assertIn("dup_id", proc.stderr)

    def test_invalid_source_sha256_returns_fromjson_error(self) -> None:
        for bad_sha in ("x", "A" * 64, "0" * 63, "0" * 65, "g" * 64):
            with self.subTest(bad_sha=bad_sha):
                ir = _base_bilingual_ir([])
                ir["sources"][0]["sha256"] = bad_sha
                proc = self._run_kernel(ir)
                self.assertEqual(proc.returncode, 2)
                self.assertIn("FROMJSON_ERROR", proc.stderr)
                self.assertIn("sha256", proc.stderr)

    def test_duplicate_hierarchy_edge_ids_return_fromjson_error(self) -> None:
        e1 = {
            "id": "dup_edge",
            "relation": "is_a",
            "source": "actor_kernel",
            "target": "actor_system",
            "lang": "en",
            "provenance": "mechanical",
            "evidence": {"file": "website/docs/common/architecture.md", "line": 10, "quote": "A is a B."},
        }
        e2 = {
            "id": "dup_edge",
            "relation": "part_of",
            "source": "actor_adaptor",
            "target": "actor_system",
            "lang": "ja",
            "provenance": "mechanical",
            "evidence": {"file": "website/docs/common/architecture.ja.md", "line": 12, "quote": "C は B の一部。"},
        }
        proc = self._run_kernel(_base_bilingual_ir([], edges=[e1, e2]))
        self.assertEqual(proc.returncode, 2)
        self.assertIn("FROMJSON_ERROR", proc.stderr)
        self.assertIn("dup_edge", proc.stderr)

    def test_live_check_axioms_and_main_succeed(self) -> None:
        if not _allow_lake_build(os.environ):
            self.skipTest(
                "Skipping live `lake` axiom probe outside GitHub Actions "
                "(set FRAKTOR_REQUIRE_LEAN_KERNEL=1 to run locally)"
            )
        if shutil.which("lake") is None:
            if os.environ.get("FRAKTOR_REQUIRE_LEAN_KERNEL") == "1":
                self.fail("FRAKTOR_REQUIRE_LEAN_KERNEL=1 requires `lake` on PATH for live axiom probe")
            self.skipTest("`lake` is not available on PATH for live `#print axioms` probe")
        self.assertEqual(check_lean_proofs.check_axioms(LEAN_DIR), [])
        stdout_buf = StringIO()
        stderr_buf = StringIO()
        with mock.patch.object(sys, "stdout", stdout_buf), mock.patch.object(sys, "stderr", stderr_buf):
            rc = check_lean_proofs.main([])
        self.assertEqual(rc, 0, msg=stderr_buf.getvalue())
        self.assertIn("axioms=std3", stdout_buf.getvalue())


if __name__ == "__main__":
    unittest.main()
