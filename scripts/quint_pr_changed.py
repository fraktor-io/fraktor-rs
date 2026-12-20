#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select registered Quint specs affected by a pull request for PR-budget Apalache verification.

Reuses `quint_full_frame.select` so that:
- specs whose `quint-verify/<stem>.json` registration was added or modified are selected,
- specs whose `.qnt` file was added or modified are selected, and
- specs that directly or transitively import/export a modified library `.qnt` file are selected.

Each selected entry gets the PR cutoff (`max(timeout_sec, cutoff_sec)`) via
`mbt_registry.with_cutoff`, matching `quint-verify.yml`'s PR budget.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mbt_registry  # noqa: E402
import quint_full_frame  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CUTOFF_SEC = 120


def build_pr_manifest(root: Path, base: str, cutoff_sec: int = DEFAULT_CUTOFF_SEC) -> list[dict]:
    """Return the PR-budget manifest entries for specs affected between `base` and `HEAD`."""
    base_specs = mbt_registry.load_quint(mbt_registry.GitTree(root, base))["specs"]
    tree = mbt_registry.WorkTree(root)
    head_specs = mbt_registry.load_quint(tree)["specs"]
    changed = quint_full_frame.changed_files(root, base)
    selected = quint_full_frame.select(base_specs, head_specs, changed, tree.read)
    return mbt_registry.with_cutoff(selected, cutoff_sec)


def format_summary(specs: list[dict]) -> list[str]:
    """Format human-readable lines summarizing the selected specs."""
    if not specs:
        return ["No registered Quint specs affected by this PR; skipping Apalache verification."]
    lines = [
        f"Verify (PR budget): {entry['spec']} (max_steps={entry['max_steps']}, timeout_sec={entry['timeout_sec']})"
        for entry in specs
    ]
    lines.append(f"Selected {len(specs)} registered Quint spec(s) for PR verification.")
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--base", required=True, help="commit of the base branch (e.g. HEAD^1)")
    parser.add_argument("--cutoff-sec", type=int, default=DEFAULT_CUTOFF_SEC)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--github-output", type=Path)
    args = parser.parse_args(argv)

    specs = build_pr_manifest(args.root, args.base, args.cutoff_sec)
    mbt_registry.write_json(args.output, {"specs": specs})
    for line in format_summary(specs):
        print(line)
    if args.github_output:
        with args.github_output.open("a", encoding="utf-8") as output:
            output.write(f"count={len(specs)}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
