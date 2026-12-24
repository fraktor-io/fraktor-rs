#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Chooses the parts of ci.yml's quint job (#1457).

A pull request, to main or to another branch, runs only the mbt part, which
replays the Rust code against the specs and gates merging through Fraktor CI
Gate. The spec, fixture and mutant parts check the specs themselves and run in
the hourly run on main, where Quint Net opens a bug issue for a failure (owner
decision of 2026-12-19). A merge group runs the spec, fixture and mutant parts
only when it changes what those parts read: a Quint spec, a fixture, an MBT or
Quint Verify registration, a script of the Quint steps, the pinned and patched
quint or its evaluator, or this choice and its workflow. These parts read no
Rust source. A merge group compares its head with the group's base, so every
PR of the group counts (#1786). A merge group run that leaves the parts out
reports specs=unchanged, which Fraktor CI Gate accepts with the reason; any
other merge group run without them fails the gate. Every other event
(schedule, workflow_dispatch) runs every part.
Design: docs/design/merge-queue-heavy-jobs.md.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys

# mutants runs the quint run mutant checks apart from specs, whose time is near its bound (#1743).
# Each part is (name, timeout in minutes, shards). With three specs shards
# simulating every spec, repeated quint process startup pushed shards past the
# 20-minute bound on ubuntu-latest (#169). Each specs shard now checks and
# simulates only its own specs, and two shards replaced four to free self-hosted
# runners (#1066). scripts/quint_fixture_checks.py splits
# fixtures into three shards (#2691).
# `xtask replay-pool` splits mbt into six shards (#127, #168).
# Each limit carries 15 extra minutes until Node is preinstalled on the self-hosted
# runners: a slow setup-node npm cache restore alone took 13 minutes (#589, #567).
PARTS = (("specs", 35, 2), ("mbt", 30, 6), ("fixtures", 40, 3), ("mutants", 20, 1))
SPEC_PARTS = {"specs", "fixtures", "mutants"}
SPEC_INPUTS = re.compile(
    r"\.qnt$"
    r"|^crates/.+/specs/"
    r"|^crates/.+/tests/.*\.json$"
    r"|^crates/actor/bundle/tests/fixtures/test_fsm_ref_decision/0x1756\.txt$"
    r"|^tools/xtask/(generate\.py|tests/workflows\.json)$"
    r"|^tools/no-std-reentry-verify/tests/.*\.json$"
    r"|^scripts/(quint|mbt_)"
    r"|^scripts/[^/]+_(traces|fixtures|sections)\.py$"
    r"|^(mbt-replays|quint-verify|ledger/mbt-targets)(\.json$|/)"
    r"|^tools/xtask/draft-ready/(generate\.sh|tests/decisions\.json)$"
    r"|^package(-lock)?\.json$"
    r"|^patches/@informalsystems\+quint\+"
    r"|^\.github/actions/quint-evaluator/"
    r"|^\.github/workflows/ci\.yml$"
    r"|^scripts/ci_quint_parts\.py$"
    r"|^(mise\.toml|\.mise\.toml|\.node-version|\.nvmrc|\.tool-versions)$"
)

# The switch of #1786. False turns the merge group back to running every part
# (as before #1786); the issue the push net opens names this line.
MERGE_GROUP_SELECTIVE = True


def touches_spec_inputs(paths: list[str]) -> bool:
    return any(SPEC_INPUTS.search(path) for path in paths)


def selective(event: str, base_ref: str) -> bool:
    """A merge group may leave out the spec parts; a pull request always does (see `choose`)."""
    return event == "merge_group" and MERGE_GROUP_SELECTIVE


def entries(part: str, timeout: int, shards: int) -> list[dict]:
    """The matrix entries of one part: every shard of it, so a part never runs in part."""
    if shards == 1:
        return [{"part": part, "label": part, "shard": 1, "shards": 1, "timeout": timeout}]
    return [
        {"part": part, "label": f"{part} {shard}/{shards}", "shard": shard, "shards": shards, "timeout": timeout}
        for shard in range(1, shards + 1)
    ]


def matrix_of(chosen: list[str]) -> list[dict]:
    return [entry for part, timeout, shards in PARTS if part in chosen for entry in entries(part, timeout, shards)]


def choose(event: str, base_ref: str, paths: list[str]) -> list[dict]:
    if event == "pull_request":
        return matrix_of(["mbt"])
    run_specs = not selective(event, base_ref) or touches_spec_inputs(paths)
    return matrix_of([part for part, _, _ in PARTS if run_specs or part not in SPEC_PARTS])


def git_diff(base: str) -> list[str]:
    out = subprocess.run(
        ["git", "diff", "-z", "--name-only", "--no-renames", base, "HEAD"], check=True, capture_output=True, text=True
    ).stdout
    return [path for path in out.split("\0") if path]


def changed_paths(merge_group_base: str) -> list[str] | None:
    """The files the run changes against its base, or None when they cannot be read.

    A PR's test merge commit is compared with its first parent. A merge group's
    head is compared with the group's base, which is fetched first: the head's
    first parent is the previous group's head when the queue holds more PRs.
    """
    if not merge_group_base:
        return git_diff("HEAD^1")
    try:
        present = (
            subprocess.run(["git", "cat-file", "-e", f"{merge_group_base}^{{commit}}"], capture_output=True).returncode
            == 0
        )
        if not present:
            # The repository is public, so the fetch needs no credentials.
            subprocess.run(
                ["git", "fetch", "--no-tags", "--depth=1", "origin", merge_group_base],
                check=True,
                capture_output=True,
                text=True,
            )
        return git_diff(merge_group_base)
    except subprocess.CalledProcessError as error:
        print(
            f"::warning::cannot diff against the merge group base {merge_group_base}; "
            f"running every part: {error.stderr.strip()}",
            file=sys.stderr,
        )
        return None


def skip_pr_mbt(event: str, pr_mbt_mode: str) -> bool:
    """Fail-closed toggle: skip pull_request quint (mbt) only for exact lowercase 'off'."""
    return event == "pull_request" and pr_mbt_mode == "off"


def specs_output(event: str, matrix: list[dict]) -> str:
    if any(entry["part"] in SPEC_PARTS for entry in matrix):
        return "true"
    return "unchanged" if event == "merge_group" else "false"


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--event", required=True)
    parser.add_argument("--base-ref", default="")
    parser.add_argument("--merge-group-base", default="", help="github.event.merge_group.base_sha")
    parser.add_argument("--pr-mbt-mode", default="", help="vars.PR_CI_QUINT_MBT_MODE")
    args = parser.parse_args(argv)
    if args.event == "merge_group" and MERGE_GROUP_SELECTIVE and not args.merge_group_base:
        print("::warning::no merge group base was given; running every part", file=sys.stderr)
        paths = None
    else:
        paths = changed_paths(args.merge_group_base) if selective(args.event, args.base_ref) else []
    if paths is None:
        matrix = matrix_of([part for part, _, _ in PARTS])
    else:
        matrix = choose(args.event, args.base_ref, paths)
    specs = specs_output(args.event, matrix)
    mbt_skipped = skip_pr_mbt(args.event, args.pr_mbt_mode)
    if mbt_skipped:
        print(
            "::warning::PR_CI_QUINT_MBT_MODE=off: skipping pull_request quint (mbt 1/6..6/6) shards. "
            "Unset PR_CI_QUINT_MBT_MODE or set it to 'on' to restore PR MBT gating.",
            file=sys.stderr,
        )
    lines = [
        f"matrix={json.dumps(matrix, separators=(',', ':'))}",
        f"specs={specs}",
        f"skip-mbt={'true' if mbt_skipped else 'false'}",
    ]
    print("\n".join(lines))
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as handle:
            handle.write("\n".join(lines) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
