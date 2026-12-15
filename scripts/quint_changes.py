#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Decide whether a Quint Verify run checks anything, and against which base (#1604).

A pull_request run checks out the merge of the PR head into main, and main is
its first parent. The event's `pull_request.base.sha` can be older than that
main, and a diff against it counted the `.qnt` files only main changed as the
PR's. So a pull_request run compares with the first parent of the merge, and a
merge_group run with the `merge_group.base_sha` of the queue entry.

The GitHub output gives `base`, which the PR Quint Verify passes as its
base-ref, `should_run`, set when a `.qnt`, the registration or this workflow
changes, and `registry_changed`, set when the registration, a planner file, a
recorded-pass file or the workflow changes; such a run ignores recorded passes.
"""

from __future__ import annotations

import argparse
import fnmatch
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# The planner files decide which specs each shard checks, so a change to them
# checks every spec on all seven shards like a registration change. The
# recorded-pass files decide which specs a run skips, so a change to them, or
# to either workflow, runs every spec without the records (#597).
REGISTRY = (
    ".github/workflows/quint-result-record.yml",
    ".github/workflows/quint-verify.yml",
    "quint-verify.json",
    "quint-verify/*",
    "scripts/mbt_registry.py",
    "scripts/quint_changes.py",
    "scripts/quint_empty_shards.py",
    "scripts/quint_pr_shards.py",
    "scripts/quint_result_cache.py",
    "scripts/quint_result_record.py",
)
QUINT = (
    "*.qnt",
    ".github/workflows/quint-verify.yml",
    "scripts/check_merge_group_precondition.py",
    "scripts/merge_group_precondition_hash.py",
)


def git(root: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True).stdout


def base_commit(root: Path, event: str, merge_group_base: str) -> str:
    """The commit of main the run's HEAD is compared with."""
    if event == "merge_group":
        if not merge_group_base:
            raise SystemExit("merge_group.base_sha is empty")
        if (
            subprocess.run(
                ["git", "-C", str(root), "cat-file", "-e", f"{merge_group_base}^{{commit}}"], capture_output=True
            ).returncode
            != 0
        ):
            git(root, "fetch", "--no-tags", "--depth=1", "origin", merge_group_base)
        return merge_group_base
    if event == "pull_request":
        git(root, "rev-parse", "--verify", "HEAD^2")  # HEAD is the merge of the PR head into main.
        return git(root, "rev-parse", "--verify", "HEAD^1").strip()
    raise SystemExit(f"unsupported event: {event}")


def classify(changed: set[str]) -> tuple[bool, bool]:
    """`(should_run, registry_changed)` for the changed paths."""
    registry = any(fnmatch.fnmatchcase(path, pattern) for path in changed for pattern in REGISTRY)
    quint = any(fnmatch.fnmatchcase(path, pattern) for path in changed for pattern in QUINT)
    return registry or quint, registry


def changed_files(root: Path, base: str) -> set[str]:
    listed = git(root, "-c", "core.quotepath=false", "diff", "--name-only", "--no-renames", "-z", base, "HEAD")
    return {path for path in listed.split("\0") if path}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--event", required=True, choices=("pull_request", "merge_group"))
    parser.add_argument("--merge-group-base", default="", help="merge_group.base_sha of the event")
    parser.add_argument("--github-output", type=Path)
    args = parser.parse_args(argv)
    base = base_commit(args.root, args.event, args.merge_group_base)
    should_run, registry_changed = classify(changed_files(args.root, base))
    lines = [
        f"base={base}",
        f"should_run={str(should_run).lower()}",
        f"registry_changed={str(registry_changed).lower()}",
    ]
    print("\n".join(lines))
    if args.github_output:
        with args.github_output.open("a", encoding="utf-8") as output:
            output.write("".join(line + "\n" for line in lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
