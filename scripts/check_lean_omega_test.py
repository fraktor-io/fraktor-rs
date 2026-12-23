#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail-First unit tests for scripts/check_lean_omega.py (#199)."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

import check_lean_omega  # noqa: E402


class CheckLeanOmegaTest(unittest.TestCase):
    def test_pr_175_new_omega_in_ask_pipe_timeout_proofs_fails(self) -> None:
        # Fail-First proof against real past mistake: PR #175 introduced `omega`
        # in tools/lean/product/AskPipeTimeout/Proofs.lean.
        proof = "theorem timeout_bound (n : Nat) (h : n < 10) : n <= 10 := by\n  omega\n"
        violations = check_lean_omega.check_file("tools/lean/product/AskPipeTimeout/Proofs.lean", proof)
        self.assertEqual(len(violations), 1)
        self.assertEqual(violations[0].line, 2)
        formatted = check_lean_omega.format_violation(violations[0])
        self.assertIn("scalar_tac", formatted)
        self.assertIn("agrind", formatted)
        self.assertIn("decide", formatted)
        self.assertIn("docs/guides/lean-aeneas.md", formatted)

    def test_explicit_tactic_and_commented_omega_pass(self) -> None:
        proof = (
            "-- Do not use omega here\n"
            "/- block comment mentioning omega -/\n"
            'def note : String := "omega"\n'
            "theorem timeout_bound (n : Nat) (h : n < 10) : n <= 10 := by\n"
            "  exact Nat.le_of_lt h\n"
        )
        violations = check_lean_omega.check_file("tools/lean/product/AskPipeTimeout/Proofs.lean", proof)
        self.assertEqual(violations, [])

    def test_ascii_tactic_bullet_omega_fails_while_qualified_name_passes(self) -> None:
        proof = "theorem t (n : Nat) : n <= n := by\n  .omega\n  . omega\n  exact Foo.omega\n"
        violations = check_lean_omega.check_file("tools/lean/Demo/Proofs.lean", proof)
        self.assertEqual([v.line for v in violations], [2, 3])

    def test_baseline_caps_existing_file_and_fails_on_growth(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            lean_file = root / "tools/lean/Demo/Proofs.lean"
            lean_file.parent.mkdir(parents=True)
            baseline = root / "baseline.json"
            baseline.write_text(json.dumps({"files": {"tools/lean/Demo/Proofs.lean": 1}}), encoding="utf-8")

            lean_file.write_text("theorem t1 : 1 < 2 := by omega\n", encoding="utf-8")
            self.assertEqual(check_lean_omega.main(["--root", str(root), "--baseline", str(baseline)]), 0)

            lean_file.write_text("theorem t1 : 1 < 2 := by omega\ntheorem t2 : 2 < 3 := by omega\n", encoding="utf-8")
            self.assertEqual(check_lean_omega.main(["--root", str(root), "--baseline", str(baseline)]), 1)


if __name__ == "__main__":
    unittest.main()
