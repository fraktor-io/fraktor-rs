#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit and CLI tests for the SV2 Mathlib-free Lean 4 verification kernel."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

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
            errors = check_lean_proofs.check_sorry_and_omega(lean_dir)
            self.assertEqual(len(errors), 2)
            self.assertTrue(any("BadSorry.lean:3" in e and "`sorry`" in e for e in errors))
            self.assertTrue(any("BadOmega.lean:3" in e and "`omega`" in e for e in errors))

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


class LeanKernelCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        if not BINARY_PATH.is_file():
            if shutil.which("lake") is None:
                raise unittest.SkipTest("Lean binary not built and `lake` is not available")
            cmd = check_lean_proofs._build_lean_command(["lake", "build"])
            proc = subprocess.run(cmd, cwd=str(LEAN_DIR), capture_output=True, text=True, check=False)
            if proc.returncode != 0:
                raise RuntimeError(f"lake build failed: {proc.stderr or proc.stdout}")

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


if __name__ == "__main__":
    unittest.main()
