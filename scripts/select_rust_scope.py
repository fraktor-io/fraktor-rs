#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select the workspace crates scripts/check_pr.sh checks (#1317).

Prints `all`, or the space-separated workspace packages whose files changed
since the merge-base with main plus every package that depends on them
(normal, build or dev dependency, transitively). An empty line means no Rust
input changed. `syn-check` means only tools/syn-check changed, so only its
tests and its checks of every crate need to run (#1502). A change outside crates/ that the Cargo graph cannot attribute
(root manifests, toolchain, tools/, docs/design/ specs the tests read, ...)
selects `all`, as do --all, GitHub Actions and any failure to read the inputs.
The full workspace is always checked by the PR's CI.

Usage:
    python3 scripts/select_rust_scope.py [--all]
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections.abc import Callable, Iterable
from fnmatch import fnmatchcase
from pathlib import Path, PurePosixPath

sys.path.insert(0, str(Path(__file__).resolve().parent))

from select_fast_gates_git import git_output, merge_base, tracked_paths  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
ALL = "all"
REPLAYS = "mbt-replays/*.json"
SYN_CHECK = "syn-check"
SYN_CHECK_INPUTS = ("tools/syn-check/*", "scripts/syn_check_at_base.sh")
# Paths no cargo command of check_pr.sh reads. fnmatchcase matches '/' with '*'.
# The other tools/ projects are built only by the PR's CI.
NON_RUST_INPUTS = (
    "*.md",
    ".github/*",
    ".claude/*",
    ".agents/*",
    "ledger/*",
    "scripts/*",
    "tools/*",
    "docs/baseline/*",
    "docs/design/issue-206-*",
    "docs/pekko-differences/*",
    "quint-verify.json",
    "quint-verify/*",
    "docs/verification/public-api-*",
    "package.json",
    "package-lock.json",
    "mbt-replays.json",
    "mbt-replays/*",
    ".gitignore",
    "NOTICE",
    "LICENSE*",
    "deny.toml",
)
# Checked before NON_RUST_INPUTS: check_pr.sh runs these tools and scripts in every non-empty scope.
FULL_RUN_INPUTS = (
    "tools/xtask/draft-ready/*",
    "tools/actor-architecture/*",
    "tools/no-std-reentry-verify/*",
    "tools/no-test-support-verify/*",
    "scripts/check_crate_dependencies*.py",
    "scripts/check_execution_host_definers*.py",
    "scripts/check_kernel_source_tests_manifest*.py",
    "tools/xtask/*",
    # The replays of quint_shards.qnt and the comparison with the planners (#2620).
    "tools/quint-shards-domain/*",
    "scripts/quint_pr_shards.py",
    "scripts/quint_empty_shards.py",
    "scripts/quint_changes.py",
)

# Files of one crate that another crate's source reads (include_str!), with the reader.
# The kernel's tests replay traces kept beside fraktor-actor's tests (#1960).
READ_BY = (("crates/fraktor-actor/tests/*.json", "fraktor-actor-kernel"),)


def workspace_graph() -> dict[str, tuple[str, set[str]]]:
    """Map each workspace package to its directory and its workspace dependencies."""
    metadata = json.loads(
        subprocess.run(
            ["cargo", "metadata", "--no-deps", "--format-version", "1", "--offline"], check=True, capture_output=True
        ).stdout
    )
    root = Path(metadata["workspace_root"])
    members = {package["name"]: package for package in metadata["packages"]}
    return {
        name: (
            Path(package["manifest_path"]).parent.relative_to(root).as_posix(),
            {dependency["name"] for dependency in package["dependencies"] if dependency["name"] in members},
        )
        for name, package in members.items()
    }


def scope_for_paths(paths: Iterable[str], graph: dict[str, tuple[str, set[str]]]) -> set[str] | str | None:
    """Return the packages to check, SYN_CHECK, or None when the whole workspace must be checked."""
    touched = set()
    syn_check = False
    for path in paths:
        if any(fnmatchcase(path, pattern) for pattern in SYN_CHECK_INPUTS):
            syn_check = True
            continue
        owner = next(
            (name for name, (directory, _) in graph.items() if PurePosixPath(path).is_relative_to(directory)), None
        )
        if owner is not None:
            directory, _ = graph[owner]
            if not PurePosixPath(directory).is_relative_to("crates"):
                print(
                    f"info: {path} belongs to workspace package {owner} outside crates/; checking the whole workspace",
                    file=sys.stderr,
                )
                return None
            touched.add(owner)
            touched.update(reader for pattern, reader in READ_BY if fnmatchcase(path, pattern) and reader in graph)
        elif any(fnmatchcase(path, pattern) for pattern in FULL_RUN_INPUTS) or not any(
            fnmatchcase(path, pattern) for pattern in NON_RUST_INPUTS
        ):
            print(f"info: {path} is outside the crate graph; checking the whole workspace", file=sys.stderr)
            return None
    if syn_check:
        if touched:
            print("info: tools/syn-check and crates changed together; checking the whole workspace", file=sys.stderr)
            return None
        return SYN_CHECK
    selected = set(touched)
    while True:
        dependents = {
            name for name, (_, dependencies) in graph.items() if name not in selected and dependencies & selected
        }
        if not dependents:
            return selected
        selected |= dependents


def replay_sources(paths: Iterable[str], read: Callable[[str], str | None]) -> set[str]:
    """The test files that the changed replay registrations (mbt-replays/*.json) name (#1960).

    A registration's test runs in its crate's scope, and its job checks that the
    test is selected ("MBT replays are selected"), so a new or changed
    registration checks the crate of its `source`. A deleted one names nothing.
    """
    sources = set()
    for path in paths:
        if not fnmatchcase(path, REPLAYS):
            continue
        try:
            row = json.loads(read(path) or "null")
        except json.JSONDecodeError:
            continue
        if isinstance(row, dict) and isinstance(row.get("source"), str):
            sources.add(row["source"])
    return sources


def read_worktree(path: str) -> str | None:
    try:
        return (ROOT / path).read_text(encoding="utf-8")
    except (OSError, UnicodeError):
        return None


def changed_paths() -> set[str]:
    untracked = git_output("ls-files", "-z", "--others", "--exclude-standard")
    paths = tracked_paths(merge_base()) | (set(os.fsdecode(untracked).split("\0")) - {""})
    return paths | replay_sources(paths, read_worktree)


def syn_check_dirs_for_packages(packages: Iterable[str], graph: dict[str, tuple[str, set[str]]]) -> list[str]:
    """Resolve scoped workspace packages to their directories under crates/ or examples for syn-check (#2110, #2265)."""
    dirs: set[str] = set()
    for package in packages:
        entry = graph.get(package)
        if entry is None:
            raise ValueError(f"unknown workspace package: {package}")
        directory, _ = entry
        if PurePosixPath(directory).is_relative_to("crates") or directory == "examples":
            dirs.add(directory)
    return sorted(dirs)


def select_scope(run_all: bool) -> str:
    if run_all:
        return ALL
    try:
        scope = scope_for_paths(changed_paths(), workspace_graph())
    except (OSError, UnicodeError, ValueError, KeyError, subprocess.CalledProcessError):
        print("info: could not read the changed crates; checking the whole workspace", file=sys.stderr)
        return ALL
    if scope is None:
        return ALL
    return scope if isinstance(scope, str) else " ".join(sorted(scope))


def main() -> None:
    parser = argparse.ArgumentParser(prog="python3 scripts/select_rust_scope.py", allow_abbrev=False)
    parser.add_argument("--all", action="store_true")
    parser.add_argument(
        "--syn-check-dirs",
        nargs="+",
        metavar="PACKAGE",
        help="print the crates/ directories for the given workspace packages, one per line",
    )
    args = parser.parse_args()
    if args.syn_check_dirs is not None:
        for directory in syn_check_dirs_for_packages(args.syn_check_dirs, workspace_graph()):
            print(directory)
        return
    print(select_scope(args.all or os.environ.get("GITHUB_ACTIONS") == "true"))


if __name__ == "__main__":
    main()
