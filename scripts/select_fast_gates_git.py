#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Git diff and license-input helpers for fast-gate selection."""

from __future__ import annotations

import csv
import os
import subprocess
from pathlib import Path

from select_fast_gates_inputs import LICENSE_MANIFEST


def git_output(*args: str) -> bytes:
    return subprocess.run(["git", *args], check=True, capture_output=True).stdout


def tracked_files(root: Path, *patterns: str) -> list[str]:
    """Tracked files under root matching any pathspec in patterns, outside node_modules/, in code-point order."""
    listed = git_output("-C", str(root), "ls-files", "-z", "--", *patterns)
    return sorted(path for path in os.fsdecode(listed).split("\0") if path and not path.startswith("node_modules/"))


def merge_base() -> str:
    try:
        base = git_output("merge-base", "HEAD", "refs/remotes/origin/main")
    except subprocess.CalledProcessError:
        base = git_output("merge-base", "HEAD", "refs/heads/main")
    return base.strip().decode("ascii")


def tracked_paths(base: str, *filters: str) -> set[str]:
    diff = ("diff", "--name-only", "-z", "--no-renames", *filters)
    working = git_output(*diff, base, "--")
    staged = git_output(*diff, "--cached", base, "--")
    return set(os.fsdecode(working + staged).split("\0")) - {""}


def changed_paths(base: str) -> set[str]:
    untracked = git_output("ls-files", "-z", "--others", "--exclude-standard")
    return tracked_paths(base) | (set(os.fsdecode(untracked).split("\0")) - {""})


def license_inputs_changed(paths: set[str], base: str) -> bool:
    with LICENSE_MANIFEST.open(encoding="utf-8", newline="") as manifest:
        rows = csv.DictReader(manifest, delimiter="\t", quoting=csv.QUOTE_NONE)
        if any(row.get("path") in paths for row in rows):
            return True
    return bool(tracked_paths(base, "-G", "SPDX-License-Identifier:"))
