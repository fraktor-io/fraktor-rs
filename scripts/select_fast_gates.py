#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select the fast gates affected by changes since the merge-base with main."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from collections.abc import Sequence
from fnmatch import fnmatchcase
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))

from select_fast_gates_git import changed_paths, license_inputs_changed, merge_base, tracked_files  # noqa: E402
from select_fast_gates_inputs import (  # noqa: E402
    EXTRA_TESTS,
    GATE_INPUTS,
    LEDGER_NODES_TESTS,
    PYTHON_TEST_FILES,
    RUN_ELSEWHERE,
    SLOW_TEST_INPUTS,
    PythonTest,
)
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


class DiscoveryError(Exception):
    """The python tests could not be discovered, so no selection may be trusted."""


def python_tests(root: Path) -> list[PythonTest]:
    """Every python test of the python gate under root, in code-point order of the path."""
    try:
        discovered = tracked_files(root, PYTHON_TEST_FILES)
        extras = set(tracked_files(root, *EXTRA_TESTS))
    except OSError as error:
        raise DiscoveryError(f"could not list tracked files with git: {error}") from error
    except subprocess.CalledProcessError as error:
        detail = os.fsdecode(error.stderr or b"").strip() or f"exit status {error.returncode}"
        raise DiscoveryError(f"could not list tracked files with git: {detail}") from error
    if not discovered:
        raise DiscoveryError(f"no tracked {PYTHON_TEST_FILES} under {root}; the python gate would run nothing")
    problems = [
        *(f"EXTRA_TESTS names {path} twice" for path in sorted({p for p in EXTRA_TESTS if EXTRA_TESTS.count(p) > 1})),
        *(f"EXTRA_TESTS names {path}, which is not tracked" for path in sorted(set(EXTRA_TESTS) - extras)),
        *(
            f"EXTRA_TESTS names {path}, which already matches {PYTHON_TEST_FILES}"
            for path in sorted(set(EXTRA_TESTS) & set(discovered))
        ),
        *(
            f"RUN_ELSEWHERE names {path}, which is not a tracked {PYTHON_TEST_FILES}"
            for path in sorted(set(RUN_ELSEWHERE) - set(discovered))
        ),
    ]
    paths = sorted((set(discovered) - set(RUN_ELSEWHERE)) | set(EXTRA_TESTS))
    problems += [
        f"SLOW_TEST_INPUTS names {path}, which the python gate does not run"
        for path in sorted(set(SLOW_TEST_INPUTS) - set(paths))
    ]
    problems += [
        f"{path!r} cannot be passed to python3 as a script path by check_fast_gates.sh; rename it"
        for path in paths
        if path.startswith("-") or path != path.strip() or not path.isprintable()
    ]
    if problems:
        raise DiscoveryError("; ".join(problems))
    return [PythonTest(path, SLOW_TEST_INPUTS.get(path)) for path in paths]


def ledger_nodes_tests(root: Path) -> list[PythonTest]:
    """The python tests a docs-only change runs: the ones that read ledger/nodes.yaml."""
    tests = [test for test in python_tests(root) if test.path in LEDGER_NODES_TESTS]
    if missing := sorted(set(LEDGER_NODES_TESTS) - {test.path for test in tests}):
        raise DiscoveryError(f"LEDGER_NODES_TESTS names {', '.join(missing)}, which the python gate does not run")
    return tests


def select_python_tests(run_all: bool) -> tuple[list[PythonTest], list[PythonTest]]:
    """Return the python tests to run and the ones the change does not reach."""
    tests = python_tests(Path.cwd())
    if run_all:
        return tests, []
    try:
        paths = changed_paths(merge_base())
    except (OSError, UnicodeError, subprocess.CalledProcessError):
        return tests, []
    chosen = python_tests_for(tests, paths)
    return chosen, [test for test in tests if test not in chosen]


def python_tests_for(tests: Sequence[PythonTest], paths: set[str]) -> list[PythonTest]:
    """The python tests a change to paths runs, given the python gate runs."""
    if "scripts/check_fast_gates.sh" in paths or unclaimed_python_code(tests, paths):
        return list(tests)
    return [test for test in tests if test.selected_by(paths)]


def unclaimed_python_code(tests: Sequence[PythonTest], paths: set[str]) -> list[str]:
    """Python code of the python gate that no slow test declares as an input.

    The inputs were audited, but a slow test may come to read code they miss,
    so such a change runs every test. Data files keep the narrowed selection.
    """
    declared = [test for test in tests if test.inputs is not None]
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
            for test in python_tests(Path.cwd()):
                handle.write(f"python test {test.path}: no input of the python gate changed\n")


def print_python_tests(run_all: bool) -> None:
    """Print the path of each test to run; list the skipped ones in FAST_GATES_SKIPPED_REPORT."""
    chosen, skipped = select_python_tests(run_all)
    for test in chosen:
        print(test.path)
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
    try:
        if args.report_python_gate_skipped:
            report_python_gate_skipped()
            return
        if args.python_tests and args.docs_only:
            print("\n".join(test.path for test in ledger_nodes_tests(Path.cwd())))
            return
        if args.python_tests:
            print_python_tests(run_all)
            return
    except DiscoveryError as error:
        sys.exit(f"error: {error}")
    gates = select_gates(run_all, docs_only=args.docs_only)
    print(" ".join(gate for gate in gates if gate != "aislop" or not args.skip_aislop))


if __name__ == "__main__":
    main()
