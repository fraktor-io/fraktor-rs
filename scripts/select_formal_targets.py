#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select changed Quint Verify and Lean Verify targets for scripts/check_pr.sh (#2062).

Outputs JSON describing the formal verification targets affected by committed,
staged, unstaged, or untracked changes since the merge-base with origin/main
(or all targets with --all).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from fnmatch import fnmatchcase
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import lean_verify_ci  # noqa: E402
import mbt_registry  # noqa: E402
import quint_full_frame  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def git_output(root: Path, *args: str) -> bytes:
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True).stdout


def resolve_base(root: Path, base: str | None) -> str:
    if base:
        return base
    for ref in ("refs/remotes/origin/main", "refs/heads/main"):
        result = subprocess.run(["git", "-C", str(root), "merge-base", "HEAD", ref], capture_output=True)
        if result.returncode == 0:
            return result.stdout.strip().decode("ascii")
    raise RuntimeError("could not resolve merge-base with origin/main or main")


def collect_changed_paths(root: Path, base: str) -> set[str]:
    diff = ("diff", "--name-only", "-z", "--no-renames")
    working = git_output(root, *diff, base, "--")
    staged = git_output(root, *diff, "--cached", base, "--")
    untracked = git_output(root, "ls-files", "-z", "--others", "--exclude-standard")
    return set(os.fsdecode(working + staged + untracked).split("\0")) - {""}


def select_quint_targets(root: Path, changed: set[str], *, run_all: bool, base: str | None = None) -> list[dict]:
    tree = mbt_registry.WorkTree(root)
    quint_dir = root / "quint-verify"
    if not quint_dir.is_dir():
        return []
    head_specs = mbt_registry.load_quint(tree)["specs"]
    if run_all:
        return head_specs
    if not changed:
        return []
    base_specs: list[dict] = []
    if base:
        try:
            base_specs = mbt_registry.load_quint(mbt_registry.GitTree(root, base))["specs"]
        except (OSError, ValueError, KeyError, subprocess.CalledProcessError):
            base_specs = []
    return quint_full_frame.select(base_specs, head_specs, changed, tree.read)


def select_lean_targets(root: Path, changed: set[str], *, run_all: bool) -> list[dict]:
    if not (root / lean_verify_ci.TARGETS_DIR).is_dir():
        return []
    targets = lean_verify_ci.load_targets(root)
    if run_all:
        return [{**t, "rust_changed": bool(t.get("extract"))} for t in targets]
    if not changed:
        return []
    shared_hit = any(fnmatchcase(path, pattern) for path in changed for pattern in lean_verify_ci.SHARED_LEAN_PATHS)
    selected = []
    for target in targets:
        rust_hit = any(fnmatchcase(path, pattern) for path in changed for pattern in target["rust_paths"])
        lean_hit = any(
            fnmatchcase(path, pattern)
            for path in changed
            for pattern in (*target["lean_paths"], lean_verify_ci.target_file(target["name"]))
        )
        if shared_hit or rust_hit or lean_hit:
            selected.append({**target, "rust_changed": bool(rust_hit and target.get("extract"))})
    return selected


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/select_formal_targets.py", allow_abbrev=False)
    parser.add_argument("--kind", required=True, choices=("quint", "lean"))
    parser.add_argument("--all", dest="run_all", action="store_true")
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--base", default=None)
    args = parser.parse_args(argv)

    root = args.root.resolve()
    base: str | None = None
    changed: set[str] = set()
    if not args.run_all:
        base = resolve_base(root, args.base)
        changed = collect_changed_paths(root, base)

    if args.kind == "quint":
        items = select_quint_targets(root, changed, run_all=args.run_all, base=base)
        payload = {"kind": "quint", "targets": items}
    else:
        items = select_lean_targets(root, changed, run_all=args.run_all)
        payload = {"kind": "lean", "targets": items}

    print(json.dumps(payload, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
