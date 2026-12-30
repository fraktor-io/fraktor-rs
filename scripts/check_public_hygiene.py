#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Forbid local filesystem paths and internal bot workspace paths in tracked files (#199).

Prevents leaking workstation home paths, internal bot directories, or local
scratch report paths into this public repository. Legacy occurrences in a small
set of historical files are capped in `scripts/public-hygiene-baseline.json`;
adding any new occurrence fails the gate.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BASELINE_REL = Path("scripts/public-hygiene-baseline.json")

_UNIX_HOME = r"(?<![A-Za-z0-9_])/(?:" + "Users" + r"|home)/[A-Za-z0-9._-]+(?:/|(?![A-Za-z0-9._-]))"
_WIN_HOME = r"[A-Za-z]:\\{1,2}" + "Users" + r"\\{1,2}[A-Za-z0-9._-]+(?:\\{1,2}|(?![A-Za-z0-9._-]))"
_BOT_HOME = r"\.orca" + r"/bots(?:/|\b)"
_SCRATCH_REPORT = r"(?<![A-Za-z0-9_-])work" + r"/reports/"
_JP_ROLES = "\u526f\u5143\u5e25|\u5143\u5e25|\u4e2d\u5c06"
_EN_ROLES = r"\b(?:" + "sub-" + "marshal|" + "vice-" + "marshal|" + "lieut" + "enant" + r")\b"
_ORCA_IDS = r"\bdispatch:" + r"ctx_[0-9a-f]+\b|\bitem:" + r"[0-9]{3,}\b|\bmsg_" + r"[0-9a-f]{10,}\b"

RULES: tuple[tuple[str, re.Pattern[str], str], ...] = (
    (
        "local-user-home-path",
        re.compile(rf"{_UNIX_HOME}|{_WIN_HOME}"),
        "Remove workstation home directory paths; use repository-relative paths or placeholders.",
    ),
    (
        "internal-bot-path",
        re.compile(_BOT_HOME),
        "Remove internal bot workspace paths from public repository files; keep operational notes outside the repo.",
    ),
    (
        "local-scratch-report-path",
        re.compile(_SCRATCH_REPORT),
        "Do not reference local scratch report paths; commit durable design docs under docs/ or omit the link.",
    ),
    (
        "internal-dev-role",
        re.compile(rf"{_JP_ROLES}|{_EN_ROLES}", re.IGNORECASE),
        "Remove internal development role titles from public repository docs, code, or comments.",
    ),
    (
        "internal-orca-id",
        re.compile(_ORCA_IDS),
        "Remove internal orchestration tracking IDs from public repository docs, code, or comments; cite GitHub issue or PR numbers instead.",
    ),
)

RULE_HINTS = {name: hint for name, _, hint in RULES}

# Lower-case literals of which every match of the rule contains one. str.find skips almost every file at a
# fraction of the regex cost. "-mar" and "eutenant" hold no letter with an extra IGNORECASE fold (i, k, s).
RULE_LITERALS: dict[str, tuple[str, ...]] = {
    "local-user-home-path": ("/" + "users/", "/" + "home/", "\\" + "users\\"),
    "internal-bot-path": (".orca" + "/bots",),
    "local-scratch-report-path": ("work" + "/reports/",),
    "internal-dev-role": (*_JP_ROLES.split("|"), "-mar", "eutenant"),
    "internal-orca-id": ("dispatch:" + "ctx_", "item:", "msg_"),
}
SKIP_PREFIXES = ("node_modules/", "pekko/", "target/")


@dataclass(frozen=True)
class Violation:
    path: str
    line: int
    rule: str
    snippet: str


def load_baseline(path: Path) -> dict[str, dict[str, int]]:
    if not path.is_file():
        return {}
    raw = json.loads(path.read_text(encoding="utf-8"))
    files = raw.get("files", {}) if isinstance(raw, dict) else {}
    result: dict[str, dict[str, int]] = {}
    for rel, counts in files.items():
        if isinstance(counts, dict):
            result[str(rel)] = {str(rule): int(limit) for rule, limit in counts.items()}
    return result


def rules_to_scan(text: str) -> list[tuple[str, re.Pattern[str]]]:
    """The rules that match somewhere in `text`; no rule can match across a line break."""
    lowered = text.lower()
    return [
        (name, pattern)
        for name, pattern, _ in RULES
        if any(literal in lowered for literal in RULE_LITERALS[name]) and pattern.search(text)
    ]


def check_text(display_path: str, text: str, baseline: dict[str, dict[str, int]] | None = None) -> list[Violation]:
    hits_by_rule: dict[str, list[tuple[int, str]]] = {name: [] for name, _, _ in RULES}
    rules = rules_to_scan(text)
    for line_no, line in enumerate(text.splitlines() if rules else (), start=1):
        for name, pattern in rules:
            for _ in pattern.finditer(line):
                hits_by_rule[name].append((line_no, line.strip()))

    file_caps = (baseline or {}).get(display_path, {})
    violations: list[Violation] = []
    for name, hits in hits_by_rule.items():
        allowed = file_caps.get(name, 0)
        if len(hits) > allowed:
            for line_no, snippet in hits[allowed:]:
                suffix = f" (count {len(hits)} exceeds baseline {allowed})" if allowed else ""
                violations.append(Violation(display_path, line_no, name, f"{snippet}{suffix}"))
    return sorted(violations, key=lambda item: (item.line, item.rule))


def discover_targets(root: Path, paths: list[str]) -> list[Path]:
    if paths:
        out: list[Path] = []
        for raw in paths:
            candidate = root / raw
            if not candidate.exists():
                raise FileNotFoundError(str(candidate))
            if candidate.is_file():
                out.append(candidate)
            else:
                out.extend(p for p in candidate.rglob("*") if p.is_file())
        return sorted(set(out))

    res = subprocess.run(["git", "-C", str(root), "ls-files", "-z"], capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"git ls-files failed: {res.stderr.strip()}")
    targets: list[Path] = []
    for rel in res.stdout.split("\0"):
        if not rel or rel.startswith(SKIP_PREFIXES):
            continue
        candidate = root / rel
        if candidate.is_file():
            targets.append(candidate)
    return sorted(targets)


def format_violation(violation: Violation) -> str:
    hint = RULE_HINTS.get(violation.rule, "")
    suffix = f"\n  fix: {hint}" if hint else ""
    return f"{violation.path}:{violation.line}: [{violation.rule}] {violation.snippet}{suffix}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check tracked files for public-repository hygiene leaks.")
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--baseline", type=Path, default=None)
    parser.add_argument("paths", nargs="*", help="optional files or directories to check")
    args = parser.parse_args(argv)

    root = args.root.resolve()
    baseline_path = args.baseline.resolve() if args.baseline is not None else (root / DEFAULT_BASELINE_REL)
    try:
        baseline = load_baseline(baseline_path)
        targets = discover_targets(root, args.paths)
    except (FileNotFoundError, RuntimeError, json.JSONDecodeError, ValueError, TypeError) as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2

    violations: list[Violation] = []
    checked = 0
    for target in targets:
        rel = target.relative_to(root).as_posix()
        try:
            text = target.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue
        checked += 1
        violations.extend(check_text(rel, text, baseline))

    for violation in violations:
        sys.stderr.write(f"{format_violation(violation)}\n")
    sys.stdout.write(f"public hygiene: checked {checked} file(s), {len(violations)} violation(s)\n")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
