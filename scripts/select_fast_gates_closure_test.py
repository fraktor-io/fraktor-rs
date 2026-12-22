#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify the fast-gate tables cover the code each gate and slow test imports (#2428).

This file has no inputs, so it runs whenever the python gate runs.
"""

from __future__ import annotations

import ast
import subprocess
import sys
import unittest
from fnmatch import fnmatchcase
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

from select_fast_gates import GATE_INPUTS, PythonTest, python_tests, python_tests_for  # noqa: E402
from select_fast_gates_audit_test import GATE_AUDIT_COMMANDS  # noqa: E402

AUDIT_TEST = "scripts/select_fast_gates_audit_test.py"
PYTHON_TESTS = tuple(python_tests(REPO))

# Slow-test input patterns intentionally excluded from GATE_INPUTS["python"] (#2445).
# Changes to these files are checked locally by ledger/license/hygiene/aislop gates
# and by the full python gate in CI; running the python gate on every Rust or ledger
# edit would add heavy cargo/slow-test overhead to unrelated changes.
PYTHON_GATE_EXCLUDED_SLOW_TEST_INPUTS: dict[str, str] = {
    "ledger/*": "non-tool ledger data is covered locally by the ledger gate",
    ".gitignore": "covered locally by the ledger and aislop gates",
    "crates/*": "Rust sources are covered by license/hygiene/aislop and dynamic ledger selection; avoids cargo slow tests",
    "docs/pekko-differences.md": "covered locally by the ledger gate",
    "docs/pekko-differences/*": "covered locally by the ledger gate",
    "docs/baseline/*": "covered locally by the ledger gate",
    "scripts/aislop-*": "covered locally by the aislop gate; avoids cargo-backed verify_green_test",
    "package*.json": "package.json is in GATE_INPUTS['python']; package-lock.json is covered by the aislop gate",
    "Cargo.lock": "covered locally by aislop and Rust build; avoids cargo-backed actor_internal_hook_test",
}

GATE_DIRECT_SCRIPTS = {
    "python": ("scripts/mbt_registry.py", "scripts/quint_lean_inventory.py"),
    "ledger": (
        "ledger/tools/pekko_baseline.py",
        "ledger/tools/relocate_nodes.py",
        "ledger/tools/report_ledger_1to1.py",
        "ledger/tools/spec_port_gaps_guard.py",
        "scripts/check_pekko_differences.py",
    ),
    "license": ("tools/license-headers/license_headers.py", "tools/license-headers/check_changed_origins.py"),
    "hygiene": (
        "scripts/check_ignored_tests.py",
        "scripts/check_typed_actor_context_tests.py",
        "scripts/check_direct_spin_mutex.py",
    ),
}


def local_import_closure(start: Path) -> set[str]:
    """Return repo files imported, directly or transitively, from start's dir or scripts/."""
    seen: set[Path] = set()
    pending = [start]
    while pending:
        path = pending.pop()
        if path in seen:
            continue
        seen.add(path)
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = (
                [alias.name for alias in node.names]
                if isinstance(node, ast.Import)
                else ([node.module] if isinstance(node, ast.ImportFrom) and node.module and not node.level else [])
            )
            for name in names:
                for directory in (path.parent, SCRIPTS):
                    candidate = directory / f"{name.split('.')[0]}.py"
                    if candidate.is_file():
                        pending.append(candidate)
                        break
    return {path.relative_to(REPO).as_posix() for path in seen}


def code_read_by(test: str) -> set[str]:
    """Python files whose change can alter the slow test's result."""
    code = local_import_closure(REPO / test)
    if test == AUDIT_TEST:
        for _, _, argv in GATE_AUDIT_COMMANDS:
            code |= local_import_closure(REPO / argv[0])
    return code


def tracked_repo_files() -> list[str]:
    out = subprocess.run(["git", "ls-files"], cwd=REPO, check=True, capture_output=True, text=True).stdout
    return out.splitlines()


def uncovered_slow_test_inputs(
    tests: tuple[PythonTest, ...],
    python_gate_inputs: tuple[str, ...],
    excluded: dict[str, str],
    repo_files: list[str] | None = None,
) -> tuple[list[tuple[str, str]], list[str]]:
    """Return (uncovered (test_path, pattern) pairs, unused exclusion keys)."""
    files = tracked_repo_files() if repo_files is None else repo_files
    uncovered: list[tuple[str, str]] = []
    used_exclusions: set[str] = set()
    for test in tests:
        if test.inputs is None:
            continue
        for pattern in test.inputs:
            matched = [path for path in files if fnmatchcase(path, pattern)]
            samples = matched if matched else [pattern.replace("*", "sample")]
            if all(any(fnmatchcase(sample, gate_pattern) for gate_pattern in python_gate_inputs) for sample in samples):
                continue
            if pattern in excluded:
                used_exclusions.add(pattern)
                continue
            uncovered.append((test.path, pattern))
    unused = sorted(set(excluded) - used_exclusions)
    return uncovered, unused


class FastGateImportClosureTest(unittest.TestCase):
    def test_gate_inputs_cover_imported_modules(self) -> None:
        for test in PYTHON_TESTS:
            with self.subTest(gate="python", script=test.path):
                for module in local_import_closure(REPO / test.path):
                    self.assertTrue(
                        any(fnmatchcase(module, pattern) for pattern in GATE_INPUTS["python"]),
                        f"{test.path} imports {module}, which GATE_INPUTS['python'] misses",
                    )
        for gate, scripts in GATE_DIRECT_SCRIPTS.items():
            for script in scripts:
                with self.subTest(gate=gate, script=script):
                    for module in local_import_closure(REPO / script):
                        self.assertTrue(
                            any(fnmatchcase(module, pattern) for pattern in GATE_INPUTS[gate]),
                            f"{script} imports {module}, which GATE_INPUTS[{gate!r}] misses",
                        )

    def test_a_change_to_code_a_slow_test_reads_runs_it(self) -> None:
        for test in PYTHON_TESTS:
            if test.inputs is None:
                continue
            with self.subTest(test=test.path):
                missed = sorted(
                    path
                    for path in code_read_by(test.path)
                    if not any(fnmatchcase(path, pattern) for pattern in GATE_INPUTS["python"])
                    or test not in python_tests_for(PYTHON_TESTS, {path})
                )
                self.assertEqual(missed, [], f"a change to these does not run {test.path}; add them to its inputs")

    def test_slow_test_inputs_are_covered_by_python_gate_or_explicitly_excluded(self) -> None:
        uncovered, unused = uncovered_slow_test_inputs(
            PYTHON_TESTS, GATE_INPUTS["python"], PYTHON_GATE_EXCLUDED_SLOW_TEST_INPUTS
        )
        self.assertEqual(
            uncovered, [], f"slow-test inputs missing from GATE_INPUTS['python'] and exclusion table: {uncovered}"
        )
        self.assertEqual(unused, [], f"stale entries in PYTHON_GATE_EXCLUDED_SLOW_TEST_INPUTS: {unused}")

    def test_negative_control_rejects_unexcluded_slow_test_input(self) -> None:
        broken_gate_inputs = tuple(p for p in GATE_INPUTS["python"] if p != "tools/opencode-router/*")
        uncovered, _ = uncovered_slow_test_inputs(
            PYTHON_TESTS, broken_gate_inputs, PYTHON_GATE_EXCLUDED_SLOW_TEST_INPUTS
        )
        self.assertIn(("tools/opencode-router/opencode_router_test.py", "tools/opencode-router/*"), uncovered)

    def test_hygiene_gate_covers_xtask_manifests_for_src_hygiene(self) -> None:
        for path in ("tools/xtask/Cargo.lock", "tools/xtask/Cargo.toml", "tools/xtask/xtask/Cargo.toml"):
            with self.subTest(path=path):
                self.assertTrue(
                    any(fnmatchcase(path, pattern) for pattern in GATE_INPUTS["hygiene"]),
                    f"{path} must trigger the hygiene gate (xtask src-hygiene build inputs)",
                )


if __name__ == "__main__":
    unittest.main()
