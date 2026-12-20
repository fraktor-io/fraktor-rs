#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Which fast gates scripts/check_pr.sh asks for when no Rust input changed (#1847).
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

import check_workflows_check_pr  # noqa: E402

CHECK_PR = Path(check_workflows_check_pr.CHECK_PR)
FAST_GATES = "scripts/check_fast_gates.sh"
# The branch of the fast gates stage that check_pr.sh had before #1847.
SKIPPING = """elif [ -z "$scope" ] || [ "$scope" = syn-check ]; then
  FAST_GATES_SKIPPED_REPORT="$skipped_report" bash scripts/check_fast_gates.sh --skip-aislop
"""


def pre_1847_check_pr_text(check_pr: Path) -> str:
    text = check_pr.read_text(encoding="utf-8")
    stage = text.index('stage "fast gates"')
    branch = text.index("\nelse\n", stage) + 1
    return text[:branch] + SKIPPING + text[branch:]


def fast_gates_calls(check_pr: Path, scope: str) -> list[str]:
    _, ran = check_workflows_check_pr.check_pr_run(check_pr, scope=scope)
    return [line for line in ran if line.startswith(FAST_GATES)]


class FastGatesWithoutRustTest(unittest.TestCase):
    def test_a_change_without_rust_leaves_aislop_to_the_fast_gates(self):
        calls = fast_gates_calls(CHECK_PR, "")
        self.assertEqual(len(calls), 1, calls)
        self.assertNotIn("--skip-aislop", calls[0])

    def test_syn_check_scope_leaves_aislop_to_the_fast_gates(self):
        calls = fast_gates_calls(CHECK_PR, "syn-check")
        self.assertEqual(len(calls), 1, calls)
        self.assertNotIn("--skip-aislop", calls[0])

    def test_check_pr_before_1847_skips_aislop_for_a_python_change(self):
        with tempfile.TemporaryDirectory() as temporary:
            before = Path(temporary) / "check_pr.sh"
            before.write_text(pre_1847_check_pr_text(CHECK_PR), encoding="utf-8")
            calls = fast_gates_calls(before, "")
        self.assertEqual(len(calls), 1, calls)
        self.assertIn("--skip-aislop", calls[0])


if __name__ == "__main__":
    unittest.main()
