# SPDX-License-Identifier: Apache-2.0
"""Recognize a pure `git mv` in a baseline keyed by file path (#1077).

A path-keyed baseline (`docs/design/issue-206-file-origin.tsv`,
`scripts/domain-lean-coverage-baseline.json`) that only lets entries go away
would read a moved file as one entry removed and one entry added. An added path
counts as the move of a removed path only when all of these hold:

- the added path did not exist at the base, and is a file in the work tree;
- the removed path was a blob at the base, and is gone from the work tree;
- both hold the same blob, so the content did not change.

Each removed path backs at most one added path, so a copy cannot claim it twice.
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Iterable
from pathlib import Path


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=False)


def _base_entry(repo: Path, base: str, path: str) -> tuple[str, str] | None:
    """The (type, object id) of `path` at `base`, or None when the base has no such path."""
    listed = _git(repo, "ls-tree", "-z", base, "--", path)
    if listed.returncode != 0:
        raise ValueError(f"cannot list {path} at {base}: {listed.stderr.strip()}")
    for entry in listed.stdout.split("\0"):
        meta, _, name = entry.partition("\t")
        if name == path:
            _mode, kind, oid = meta.split()
            return kind, oid
    return None


def pure_renames(repo: Path, base: str, added: Iterable[str], removed: Iterable[str]) -> dict[str, str]:
    """Map each added path that is a pure move to the removed path it was moved from."""
    sources: dict[str, list[str]] = {}
    for old in sorted(removed):
        if os.path.lexists(repo / old):
            continue
        entry = _base_entry(repo, base, old)
        if entry is not None and entry[0] == "blob":
            sources.setdefault(entry[1], []).append(old)
    moves: dict[str, str] = {}
    for new in sorted(added):
        if not (repo / new).is_file() or _base_entry(repo, base, new) is not None:
            continue
        hashed = _git(repo, "hash-object", "--", new)
        if hashed.returncode != 0:
            continue
        candidates = sources.get(hashed.stdout.strip())
        if candidates:
            moves[new] = candidates.pop(0)
    return moves
