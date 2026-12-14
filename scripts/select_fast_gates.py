#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select the fast gates affected by changes since the merge-base with main."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from fnmatch import fnmatchcase
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))

from select_fast_gates_git import changed_paths, license_inputs_changed, merge_base  # noqa: E402
from select_fast_gates_inputs import GATE_INPUTS, PYTHON_TESTS, PythonTest  # noqa: E402
from select_fast_gates_ledger import ledger_path_matcher, registered_mbt_inputs  # noqa: E402


def gates_for_changes() -> set[str]:
    base = merge_base()
    paths = changed_paths(base)
    if "scripts/check_fast_gates.sh" in paths:
        return set(GATE_INPUTS)
    gates = {
        gate
        for gate, patterns in GATE_INPUTS.items()
        if any(fnmatchcase(path, pattern) for path in paths for pattern in patterns)
    }
    if "python" not in gates and paths & registered_mbt_inputs():
        gates.add("python")
    crate_paths = {path for path in paths if fnmatchcase(path, "crates/*")}
    if crate_paths and "ledger" not in gates and any(map(ledger_path_matcher(), crate_paths)):
        gates.add("ledger")
    if paths and "license" not in gates and license_inputs_changed(paths, base):
        gates.add("license")
    return gates


def select_gates(run_all: bool, *, docs_only: bool = False) -> list[str]:
    if docs_only:
        return ["docs"]
    if run_all:
        return list(GATE_INPUTS)
    try:
        gates = gates_for_changes()
    except (OSError, UnicodeError, subprocess.CalledProcessError):
        print("info: could not read fast gate inputs; running all fast gates", file=sys.stderr)
        return list(GATE_INPUTS)
    return [gate for gate in GATE_INPUTS if gate in gates]


def select_python_tests(run_all: bool) -> tuple[list[PythonTest], list[PythonTest]]:
    """Return the python tests to run and the ones the change does not reach."""
    if run_all:
        return list(PYTHON_TESTS), []
    try:
        paths = changed_paths(merge_base())
    except (OSError, UnicodeError, subprocess.CalledProcessError):
        return list(PYTHON_TESTS), []
    chosen = python_tests_for(paths)
    return chosen, [test for test in PYTHON_TESTS if test not in chosen]


def python_tests_for(paths: set[str]) -> list[PythonTest]:
    """The python tests a change to paths runs, given the python gate runs."""
    if "scripts/check_fast_gates.sh" in paths or unclaimed_python_code(paths):
        return list(PYTHON_TESTS)
    return [test for test in PYTHON_TESTS if test.selected_by(paths)]


def unclaimed_python_code(paths: set[str]) -> list[str]:
    """Python code of the python gate that no slow test declares as an input.

    The inputs were audited, but a slow test may come to read code they miss,
    so such a change runs every test. Data files keep the narrowed selection.
    """
    declared = [test for test in PYTHON_TESTS if test.inputs is not None]
    return [
        path
        for path in sorted(paths)
        if path.endswith(".py")
        and any(fnmatchcase(path, pattern) for pattern in GATE_INPUTS["python"])
        and not any(test.selected_by({path}) for test in declared)
    ]


def report_python_gate_skipped() -> None:
    """List every python test in FAST_GATES_SKIPPED_REPORT when the python gate is not selected."""
    report = os.environ.get("FAST_GATES_SKIPPED_REPORT")
    if report:
        with open(report, "a", encoding="utf-8") as handle:
            for test in PYTHON_TESTS:
                handle.write(f"python test {test.path}: no input of the python gate changed\n")


def print_python_tests(run_all: bool) -> None:
    """Print `yaml|plain <path>` per test to run; list the skipped ones in FAST_GATES_SKIPPED_REPORT."""
    chosen, skipped = select_python_tests(run_all)
    for test in chosen:
        print(f"{'yaml' if test.yaml else 'plain'} {test.path}")
    report = os.environ.get("FAST_GATES_SKIPPED_REPORT")
    if report and skipped:
        with open(report, "a", encoding="utf-8") as handle:
            for test in skipped:
                handle.write(f"python test {test.path}: none of its inputs changed\n")


def main() -> None:
    parser = argparse.ArgumentParser(prog="bash scripts/check_fast_gates.sh", add_help=False, allow_abbrev=False)
    parser.add_argument("--all", action="store_true")
    parser.add_argument("--docs-only", action="store_true")
    parser.add_argument("--skip-aislop", action="store_true")
    parser.add_argument("--python-tests", action="store_true")
    parser.add_argument("--report-python-gate-skipped", action="store_true")
    args = parser.parse_args()
    run_all = args.all or os.environ.get("GITHUB_ACTIONS") == "true"
    if args.report_python_gate_skipped:
        report_python_gate_skipped()
        return
    if args.python_tests:
        print_python_tests(run_all)
        return
    gates = select_gates(run_all, docs_only=args.docs_only)
    print(" ".join(gate for gate in gates if gate != "aislop" or not args.skip_aislop))


if __name__ == "__main__":
    main()
