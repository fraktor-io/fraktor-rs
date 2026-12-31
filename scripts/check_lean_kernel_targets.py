#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Keep new Lean 4 targets out of `crates/*/kernel` (#3844).

Pure values and decisions belong in `crates/<group>/domain`, so a Lean target must name its Rust
there. This check reads every `tools/lean/targets/<Name>.json` and collects the sources that point
into a kernel crate: the `rust_paths` (a glob counts when it matches a kernel file), `extract.crate_dir`,
and a kernel package that `extract.cargo_args` selects. Each one must be listed under its target in
`scripts/lean-kernel-targets-baseline.json`, in one of two lists:

- `exceptions`: the source stays in the kernel for the stated reason. A run prints a warning for each
  one that the base commit does not have, so that a reviewer judges the reason.
- `migration_debt`: the source moves to a domain crate under the stated issue. Every run prints a
  warning for every row. The list never grows; only the rename of a kernel file without a content
  change may rename its source.

A listed source that its target no longer names fails, so the lists shrink with the migration.
"""

from __future__ import annotations

import argparse
import json
import os
import posixpath
import re
import subprocess
import sys
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import lean_verify_ci  # noqa: E402
from baseline_renames import pure_renames  # noqa: E402
from check_direct_spin_mutex import detect_base_ref  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
LOCK_REL = "scripts/lean-kernel-targets-baseline.json"
EXCEPTIONS = "exceptions"
DEBT = "migration_debt"
ROW_KEYS = {"target", "sources", "issue", "reason"}
KERNEL_PATH_RE = re.compile(r"crates/[^/]+/kernel(?:/|$)")
KERNEL_MANIFEST_RE = re.compile(r"(?:^|/)(crates/[^/]+/kernel)(?:/|$)")
KERNEL_PACKAGE_RE = re.compile(r"(?:-p|--package=)?fraktor-([a-z0-9-]+)-kernel(?:@.*)?")
ISSUE_RE = re.compile(r"#[1-9][0-9]*")

Source = tuple[str, str]
"""A target name and one of its kernel sources."""


@dataclass(frozen=True)
class Row:
    target: str
    sources: tuple[str, ...]
    issue: str
    reason: str


@dataclass(frozen=True)
class Lock:
    exceptions: tuple[Row, ...]
    migration_debt: tuple[Row, ...]

    def lists(self) -> tuple[tuple[str, tuple[Row, ...]], ...]:
        return (EXCEPTIONS, self.exceptions), (DEBT, self.migration_debt)


@dataclass(frozen=True)
class Warn:
    rule: str
    file: str
    text: str


def row_sources(rows: tuple[Row, ...]) -> set[Source]:
    return {(row.target, source) for row in rows for source in row.sources}


def kernel_files(root: Path) -> list[str]:
    return [path.relative_to(root).as_posix() for crate in root.glob("crates/*/kernel") for path in crate.rglob("*.rs")]


def _manifest_kernel_source(crate_dir: str, manifest_path: str) -> str | None:
    resolved = posixpath.normpath(
        manifest_path.lstrip("/") if manifest_path.startswith("/") else posixpath.join(crate_dir, manifest_path)
    )
    if match := KERNEL_MANIFEST_RE.search(resolved):
        return match.group(1)
    return None


def target_kernel_sources(target: dict, files: list[str]) -> set[str]:
    """The sources of one target that point into `crates/*/kernel`, as the target file writes them."""
    sources = {
        path
        for path in target["rust_paths"]
        if KERNEL_PATH_RE.match(posixpath.normpath(path))
        or (any(char in path for char in "*?[") and any(fnmatchcase(file, path) for file in files))
    }
    extract = target.get("extract") or {}
    crate_dir = posixpath.normpath(extract.get("crate_dir") or ".")
    if KERNEL_PATH_RE.match(crate_dir):
        sources.add(crate_dir)
    cargo_args = extract.get("cargo_args") or []
    for index, argument in enumerate(cargo_args):
        if package := KERNEL_PACKAGE_RE.fullmatch(argument):
            sources.add(f"crates/{package[1]}/kernel")
        elif argument == "--manifest-path" and index + 1 < len(cargo_args):
            if source := _manifest_kernel_source(crate_dir, cargo_args[index + 1]):
                sources.add(source)
        elif argument.startswith("--manifest-path="):
            if source := _manifest_kernel_source(crate_dir, argument.removeprefix("--manifest-path=")):
                sources.add(source)
    return sources


def _parse_row(raw: object, where: str) -> Row:
    if not isinstance(raw, dict) or set(raw) != ROW_KEYS:
        raise ValueError(f"{where}: expected the keys {sorted(ROW_KEYS)}")
    for key in ("target", "reason"):
        if not isinstance(raw[key], str) or not raw[key].strip():
            raise ValueError(f"{where}: {key} must be a non-empty string")
    if not isinstance(raw["issue"], str) or not ISSUE_RE.fullmatch(raw["issue"]):
        raise ValueError(f'{where}: issue must be "#<number>"')
    sources = raw["sources"]
    if (
        not isinstance(sources, list)
        or not sources
        or not all(isinstance(source, str) for source in sources)
        or sources != sorted(set(sources))
    ):
        raise ValueError(f"{where}: sources must be a sorted list of one or more distinct paths")
    return Row(raw["target"], tuple(sources), raw["issue"], raw["reason"])


def parse_lock(text: str) -> Lock:
    raw = json.loads(text)
    if not isinstance(raw, dict) or set(raw) != {EXCEPTIONS, DEBT}:
        raise ValueError(f"expected a JSON object with the keys {EXCEPTIONS} and {DEBT}")
    lists: dict[str, tuple[Row, ...]] = {}
    for name, entries in raw.items():
        if not isinstance(entries, list):
            raise ValueError(f"{name} must be a list")
        rows = tuple(_parse_row(entry, f"{name}[{index}]") for index, entry in enumerate(entries))
        targets = [row.target for row in rows]
        if targets != sorted(set(targets)):
            raise ValueError(f"{name} targets must be sorted and distinct")
        lists[name] = rows
    for target, source in sorted(row_sources(lists[EXCEPTIONS]) & row_sources(lists[DEBT])):
        raise ValueError(f"{target} lists {source} in {EXCEPTIONS} and in {DEBT}")
    return Lock(lists[EXCEPTIONS], lists[DEBT])


def load_base_lock(root: Path, base_ref: str | None) -> tuple[str, Lock] | None:
    """The base commit with its lists, or None without a base commit or when it has no lists yet."""
    if base_ref == "":
        raise ValueError("cannot read git base '': empty revision")
    base = detect_base_ref(root, base_ref)
    if base is None:
        return None
    listed = subprocess.run(
        ["git", "-C", str(root), "ls-tree", "--name-only", f"{base}^{{commit}}", "--", LOCK_REL],
        capture_output=True,
        text=True,
        check=False,
    )
    if listed.returncode != 0:
        raise ValueError(f"cannot read git base {base!r}: {listed.stderr.strip()}")
    if not listed.stdout.strip():
        return None
    return base, parse_lock(lean_verify_ci.git(root, "show", f"{base}:{LOCK_REL}"))


def _stale_and_unlisted(found: set[Source], lock: Lock) -> list[str]:
    errors = [
        f"{lean_verify_ci.target_file(target)}: unapproved kernel source {source}\n"
        f"  fix: move the pure type or decision to crates/<group>/domain and prove it there (#3844); if it depends\n"
        f"  on a runtime concern, list it under {EXCEPTIONS} in {LOCK_REL} with the reason"
        for target, source in sorted(found - row_sources(lock.exceptions) - row_sources(lock.migration_debt))
    ]
    for name, rows in lock.lists():
        errors.extend(
            f"{LOCK_REL}: {name} row {target} lists {source}, which the target no longer names\n"
            f"  fix: remove it from the row, and the row with its last source"
            for target, source in sorted(row_sources(rows) - found)
        )
    return errors


def _debt_growth(root: Path, base: str, debt: set[Source], base_debt: set[Source]) -> list[str]:
    added, removed = debt - base_debt, base_debt - debt
    moves = pure_renames(root, base, {source for _, source in added}, {source for _, source in removed})
    return [
        f"{LOCK_REL}: added {DEBT} source {source} of {target}; the list is strictly non-increasing\n"
        f"  fix: move the pure type or decision to crates/<group>/domain in this change"
        for target, source in sorted(added)
        if (target, moves.get(source)) not in removed
    ]


def _warnings(lock: Lock, base_lock: Lock | None) -> list[Warn]:
    warnings = [
        Warn(
            "lean-kernel-target",
            lean_verify_ci.target_file(row.target),
            f"{', '.join(row.sources)}: {row.reason} Move to crates/<group>/domain ({row.issue})",
        )
        for row in lock.migration_debt
    ]
    if not lock.migration_debt:
        warnings.append(
            Warn("empty-lean-kernel-debt", LOCK_REL, f"no {DEBT} row is left; delete the list and its rules")
        )
    if base_lock is not None:
        known = row_sources(base_lock.exceptions)
        for row in lock.exceptions:
            if new := [source for source in row.sources if (row.target, source) not in known]:
                text = f"{', '.join(new)}: new exception, review its reason: {row.reason} ({row.issue})"
                warnings.append(Warn("new-lean-kernel-exception", lean_verify_ci.target_file(row.target), text))
    return warnings


def check_all(root: Path, base_ref: str | None = None) -> tuple[list[str], list[Warn]]:
    try:
        targets = lean_verify_ci.load_targets(root)
    except ValueError as exc:
        return [f"{lean_verify_ci.TARGETS_DIR}: cannot read targets: {exc}"], []
    try:
        lock = parse_lock((root / LOCK_REL).read_text(encoding="utf-8"))
        base = load_base_lock(root, base_ref)
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        return [f"{LOCK_REL}: cannot read the list: {exc}"], []
    files = kernel_files(root)
    found = {(target["name"], source) for target in targets for source in target_kernel_sources(target, files)}
    errors = _stale_and_unlisted(found, lock)
    if base is not None:
        commit, base_lock = base
        errors += _debt_growth(root, commit, row_sources(lock.migration_debt), row_sources(base_lock.migration_debt))
    return errors, _warnings(lock, base[1] if base is not None else None)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/check_lean_kernel_targets.py", allow_abbrev=False)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--base", default=None)
    args = parser.parse_args(argv)
    errors, warnings = check_all(args.root.resolve(), args.base)
    for warning in warnings:
        print(f"warning[{warning.rule}]: {warning.file}: {warning.text}", file=sys.stderr)
        if os.environ.get("GITHUB_ACTIONS") == "true":
            print(f"::warning file={warning.file},title={warning.rule}::{warning.text}")
    for error in errors:
        print(error, file=sys.stderr)
    print(f"lean kernel target check: {len(errors)} violations, {len(warnings)} warnings")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
