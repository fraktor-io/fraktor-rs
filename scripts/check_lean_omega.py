#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Forbid introducing new `omega` tactic calls in Lean 4 proof files (#199).

Reuses the shared Lean lexer in `scripts/lean_proof_source.py` so occurrences
inside comments or string literals are ignored. Existing occurrences are capped
per file in `scripts/lean-omega-baseline.json`; adding any new `omega` fails.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

import lean_proof_source  # noqa: E402

DEFAULT_BASELINE_REL = Path("scripts/lean-omega-baseline.json")
LEAN_DIR_REL = Path("tools/lean")
SKIP_DIR_NAMES = frozenset({".lake", ".aeneas"})
FIX_HINT = (
    "Do not use `omega`; use `scalar_tac` or `agrind` first, or explicit structural/decidable "
    "tactics (`decide`, `simp`, `Nat.lt_of_lt_of_le`, `Int.le_trans`). "
    "See docs/guides/lean-aeneas.md."
)


@dataclass(frozen=True)
class Violation:
    path: str
    line: int
    count: int
    allowed: int


def load_baseline(path: Path) -> dict[str, int]:
    if not path.is_file():
        return {}
    raw = json.loads(path.read_text(encoding="utf-8"))
    files = raw.get("files", {}) if isinstance(raw, dict) else {}
    return {str(rel): int(limit) for rel, limit in files.items()}


def find_omega_lines(text: str) -> list[int]:
    """Return 1-based line numbers for each bare `omega` token outside comments and strings."""
    code = lean_proof_source.mask_lean_source(text)
    lines: list[int] = []
    for match in lean_proof_source.NAME_RE.finditer(code):
        if match[0] != "omega":
            continue
        if match.start() > 0 and code[match.start() - 1] == ".":
            continue
        lines.append(code.count("\n", 0, match.start()) + 1)
    return lines


def check_file(display_path: str, text: str, baseline: dict[str, int] | None = None) -> list[Violation]:
    hits = find_omega_lines(text)
    allowed = (baseline or {}).get(display_path, 0)
    if len(hits) <= allowed:
        return []
    return [Violation(display_path, line, len(hits), allowed) for line in hits[allowed:]]


def discover_lean_files(root: Path, paths: list[str]) -> list[Path]:
    if paths:
        bases = [root / raw for raw in paths]
        missing = [str(base) for base in bases if not base.exists()]
        if missing:
            raise FileNotFoundError(", ".join(missing))
    else:
        lean_root = root / LEAN_DIR_REL
        bases = [lean_root] if lean_root.is_dir() else []

    files: set[Path] = set()
    for base in bases:
        if base.is_file():
            if base.suffix == ".lean":
                files.add(base)
        else:
            for candidate in base.rglob("*.lean"):
                if candidate.is_file() and not (SKIP_DIR_NAMES & set(candidate.parts)):
                    files.add(candidate)
    return sorted(files)


def format_violation(violation: Violation) -> str:
    return (
        f"{violation.path}:{violation.line}: [lean-omega] `omega` count {violation.count} "
        f"exceeds baseline {violation.allowed}\n  fix: {FIX_HINT}"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check tools/lean/**/*.lean for new `omega` tactic usage.")
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--baseline", type=Path, default=None)
    parser.add_argument("paths", nargs="*", help="optional Lean files or directories to check")
    args = parser.parse_args(argv)

    root = args.root.resolve()
    baseline_path = args.baseline.resolve() if args.baseline is not None else (root / DEFAULT_BASELINE_REL)
    try:
        baseline = load_baseline(baseline_path)
        targets = discover_lean_files(root, args.paths)
    except (FileNotFoundError, json.JSONDecodeError, ValueError, TypeError) as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2

    violations = [
        violation
        for target in targets
        for violation in check_file(target.relative_to(root).as_posix(), target.read_text(encoding="utf-8"), baseline)
    ]
    for violation in violations:
        sys.stderr.write(f"{format_violation(violation)}\n")
    sys.stdout.write(f"lean omega check: checked {len(targets)} file(s), {len(violations)} violation(s)\n")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
