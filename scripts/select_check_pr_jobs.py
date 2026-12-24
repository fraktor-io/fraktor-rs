#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select the jobs of ci.yml outside its check job that scripts/check_pr.sh runs (#1960).

Since #1778 a PR to main runs only light checks, and these jobs run first in
merge_group. check_pr.sh runs them on Spark too, each only when the change
touches one of its inputs; #1976 left the queue on condition-one-coverage
after a change to the kernel's publish.

A job is selected when the crate scope of scripts/select_rust_scope.py (the
changed crates and every crate that depends on them, a changed replay
registration counting as a change to its test) holds one of its crates, or a
changed path matches one of its paths. `all` selects every job. The paths list what the
Cargo graph does not show: the job's own tools, the scripts it runs, and the
files its crates read through a symbolic link, `#[path]` or `include_str!`.

Prints the selected job names, space-separated, or an empty line.

Usage:
    python3 scripts/select_check_pr_jobs.py --scope "$(python3 scripts/select_rust_scope.py)"
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from collections.abc import Iterable
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import select_rust_scope  # noqa: E402


@dataclass(frozen=True)
class Inputs:
    crates: frozenset[str] = frozenset()
    paths: tuple[str, ...] = ()


# tools/kernel-source-tests builds crates/actor/kernel/src through the
# symbolic link src/kernel_src, so the Cargo graph shows only the crates the
# kernel depends on.
KERNEL_SOURCE_TESTS = Inputs(
    frozenset({"fraktor-actor-kernel"}), ("tools/kernel-source-tests/*", "tools/kernel-test-host/*")
)
JOBS: dict[str, Inputs] = {
    "kernel-no-std": KERNEL_SOURCE_TESTS,
    "condition-one-coverage": Inputs(
        KERNEL_SOURCE_TESTS.crates, (*KERNEL_SOURCE_TESTS.paths, "scripts/condition_one_coverage.py")
    ),
    "fsm-timer-scan-coverage": KERNEL_SOURCE_TESTS,
    # The model compiles the files of the two counters with #[path], not the kernel crate.
    "id-allocator": Inputs(
        paths=(
            "crates/actor/kernel/src/kernel/id_allocator*.rs",
            "crates/actor/kernel/src/kernel/sync/critical_u64*.rs",
            "scripts/issue-263/*",
        )
    ),
    "execution-host-link-check": Inputs(
        frozenset({"fraktor-actor-kernel", "fraktor-actor-port"}), ("tools/execution-host-link-check/*",)
    ),
    "embedded-link-check": Inputs(frozenset({"fraktor-actor"}), ("tools/embedded-link-check/*",)),
}


def select_jobs(paths: Iterable[str], scope: str) -> list[str]:
    """The jobs whose inputs the change touches, in the order of JOBS."""
    if scope == select_rust_scope.ALL:
        return list(JOBS)
    crates = set(scope.split())
    paths = list(paths)
    return [
        name
        for name, inputs in JOBS.items()
        if inputs.crates & crates or any(fnmatchcase(path, pattern) for path in paths for pattern in inputs.paths)
    ]


def main() -> None:
    parser = argparse.ArgumentParser(prog="python3 scripts/select_check_pr_jobs.py", allow_abbrev=False)
    parser.add_argument("--scope", required=True, help="the output of scripts/select_rust_scope.py")
    scope = parser.parse_args().scope
    paths: set[str] = set()
    if scope != select_rust_scope.ALL:
        try:
            paths = select_rust_scope.changed_paths()
        except (OSError, UnicodeError, ValueError, subprocess.CalledProcessError):
            print("info: could not read the changed paths; running every job", file=sys.stderr)
            scope = select_rust_scope.ALL
    print(" ".join(select_jobs(sorted(paths), scope)))


if __name__ == "__main__":
    main()
