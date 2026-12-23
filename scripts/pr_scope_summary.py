#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Report PR diff scope and check Sub-issue plan-review triggers (#199).

Measures changed files, changed lines (additions + deletions), touched workspace
crates, hot files, and mixed architectural layers against the base branch.
By default this tool is non-blocking (exit 0) so it provides scope visibility
without imposing blind mechanical line slicing. Pass `--require-review-ack` (with
optional `--review-ref <id>`) in a pre-PR intake backstop to require a reviewed
Sub-issue split plan or explicit exception approval when triggers fire.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tomllib
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path, PurePosixPath

sys.path.insert(0, str(Path(__file__).resolve().parent))

from workspace_crates import WorkspaceCrate, WorkspaceCratesError, find_crate_for_path, load_workspace_crates  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent

TRIGGER_FILES = 30
TRIGGER_LINES = 1500
TRIGGER_CRATES = 1

HOT_FILE_PATTERNS = (
    "ledger/nodes.yaml",
    "docs/verification/public-api-*.tsv",
    "docs/verification/public-api-*.json",
    "tools/lean/product/RestartHistory/*",
)

FIX_HINT = (
    "Re-estimate against the 1..21 story-point anchor table: if > 8 pt (or scope "
    "swelled beyond ~30 files / ~1,500 lines / multiple crates or layers), decompose "
    "separable precursors into a reviewed Sub-issue split plan (each sub-issue <= 8 pt, "
    "standalone green, zero throwaway compat shims) or obtain explicit exception approval "
    "for an indivisible remainder."
)


@dataclass(frozen=True)
class ScopeReport:
    changed_files: int
    added_lines: int
    deleted_lines: int
    touched_crates: tuple[str, ...]
    hot_files: tuple[str, ...]
    layers: tuple[str, ...]

    @property
    def total_lines(self) -> int:
        return self.added_lines + self.deleted_lines


def _git(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True, check=False)


def detect_base_ref(root: Path, explicit_base: str | None = None) -> str | None:
    if explicit_base:
        res = _git(root, "merge-base", "HEAD", explicit_base)
        if res.returncode != 0:
            raise ValueError(f"cannot resolve merge-base for {explicit_base!r}: {res.stderr.strip()}")
        return res.stdout.strip()
    candidates: list[str] = []
    gh_base = os.environ.get("GITHUB_BASE_REF", "").strip()
    if gh_base:
        candidates.extend([f"refs/remotes/origin/{gh_base}", f"refs/heads/{gh_base}", gh_base])
    candidates.extend(["refs/remotes/origin/main", "refs/heads/main"])
    for ref in candidates:
        res = _git(root, "merge-base", "HEAD", ref)
        if res.returncode == 0 and res.stdout.strip():
            return res.stdout.strip()
    return None


def classify_layer(rel_path: str, crate: WorkspaceCrate | None = None) -> str | None:
    path = rel_path.replace("\\", "/")
    if path.startswith("tools/lean/") or (
        crate.is_domain if crate is not None else (path.startswith("crates/") and "-domain/" in path)
    ):
        return "domain-lean"
    if path.endswith(".qnt") or path.startswith(("mbt-replays/", "quint-verify/")) or "_mbt_test.rs" in path:
        return "quint-mbt"
    if path.startswith(".github/workflows/"):
        return "ci-workflow"
    if path.startswith("crates/") and "/src/" in path:
        return "runtime"
    return None


def _is_hot_file(rel_path: str) -> bool:
    norm = rel_path.replace("\\", "/")
    return any(fnmatchcase(norm, pattern) for pattern in HOT_FILE_PATTERNS)


def _resolve_base_crate(
    root: Path, base: str, rel_path: str, cache: dict[str, WorkspaceCrate | None]
) -> WorkspaceCrate | None:
    """Resolve a deleted/moved `crates/...` path by walking ancestors in `base` for `Cargo.toml`."""
    norm = rel_path.replace("\\", "/")
    if norm.startswith("./"):
        norm = norm[2:]
    current = PurePosixPath(norm).parent
    while str(current).startswith("crates/") and str(current) != "crates":
        dir_str = current.as_posix()
        if dir_str not in cache:
            res = _git(root, "show", f"{base}:{dir_str}/Cargo.toml")
            resolved: WorkspaceCrate | None = None
            if res.returncode == 0:
                try:
                    parsed = tomllib.loads(res.stdout)
                except tomllib.TOMLDecodeError:
                    parsed = {}
                pkg = parsed.get("package")
                if isinstance(pkg, dict) and isinstance(pkg.get("name"), str) and pkg["name"]:
                    resolved = WorkspaceCrate(
                        name=pkg["name"], rel_dir=dir_str, manifest_path=(root / dir_str / "Cargo.toml"), has_lib=False
                    )
            cache[dir_str] = resolved
        if cache[dir_str] is not None:
            return cache[dir_str]
        current = current.parent
    return None


def collect_scope(root: Path, base: str, include_working_tree: bool = True) -> ScopeReport:
    diff_args = ["diff", "--numstat", "-z", "--no-renames", base, "--"]
    if not include_working_tree:
        diff_args = ["diff", "--numstat", "-z", "--no-renames", f"{base}..HEAD", "--"]
    res = _git(root, *diff_args)
    if res.returncode != 0:
        raise ValueError(f"git diff failed: {res.stderr.strip()}")

    files: set[str] = set()
    added = 0
    deleted = 0
    for record in res.stdout.split("\0"):
        if not record:
            continue
        parts = record.split("\t", 2)
        if len(parts) != 3:
            continue
        add_s, del_s, rel_path = parts
        files.add(rel_path)
        if add_s.isdigit():
            added += int(add_s)
        if del_s.isdigit():
            deleted += int(del_s)

    if include_working_tree:
        untracked = _git(root, "ls-files", "-z", "--others", "--exclude-standard")
        if untracked.returncode == 0:
            for rel_path in untracked.stdout.split("\0"):
                if not rel_path or rel_path in files:
                    continue
                files.add(rel_path)
                file_path = root / rel_path
                if file_path.is_file():
                    try:
                        added += len(file_path.read_text(encoding="utf-8").splitlines())
                    except (OSError, UnicodeDecodeError):
                        pass

    product_crates = load_workspace_crates(root)
    base_cache: dict[str, WorkspaceCrate | None] = {}
    resolved_crates: dict[str, WorkspaceCrate | None] = {}
    for path in sorted(files):
        match = find_crate_for_path(product_crates, path)
        if match is not None:
            resolved_crates[path] = match[0]
            continue
        norm = path.replace("\\", "/")
        if norm.startswith("./"):
            norm = norm[2:]
        if norm.startswith("crates/"):
            base_crate = _resolve_base_crate(root, base, norm, base_cache)
            if base_crate is None:
                raise ValueError(f"cannot resolve workspace crate for changed path under crates/: {path}")
            resolved_crates[path] = base_crate
        else:
            resolved_crates[path] = None
    crates = tuple(sorted({wc.name for wc in resolved_crates.values() if wc is not None}))
    hot = tuple(sorted(path for path in files if _is_hot_file(path)))
    layers = tuple(
        sorted({layer for path, wc in resolved_crates.items() if (layer := classify_layer(path, wc)) is not None})
    )
    return ScopeReport(len(files), added, deleted, crates, hot, layers)


def plan_review_triggers(report: ScopeReport) -> list[str]:
    """Return human-readable plan-review triggers fired by `report`."""
    triggers: list[str] = []
    if report.changed_files > TRIGGER_FILES:
        triggers.append(f"file-scale ({report.changed_files} changed files > {TRIGGER_FILES})")
    if report.total_lines > TRIGGER_LINES:
        triggers.append(
            f"line-scale ({report.total_lines} changed lines "
            f"+{report.added_lines}/-{report.deleted_lines} > {TRIGGER_LINES})"
        )
    if len(report.touched_crates) > TRIGGER_CRATES:
        triggers.append(f"cross-crate ({len(report.touched_crates)} crates: {', '.join(report.touched_crates)})")
    if report.hot_files:
        triggers.append(f"hot-files ({', '.join(report.hot_files)})")
    if len(report.layers) >= 3:
        triggers.append(f"mixed-layers ({', '.join(report.layers)})")
    return triggers


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Report PR scope and evaluate Sub-issue plan-review triggers.")
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--base", default=None, help="base git ref (defaults to GITHUB_BASE_REF or origin/main)")
    parser.add_argument("--committed-only", action="store_true", help="compare base..HEAD only")
    parser.add_argument(
        "--require-review-ack", action="store_true", help="fail if any plan-review trigger fires without --review-ref"
    )
    parser.add_argument("--review-ref", default="", help="reviewed split-plan or exception approval reference")
    args = parser.parse_args(argv)

    root = args.root.resolve()
    try:
        base = detect_base_ref(root, args.base)
    except ValueError as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2
    if base is None:
        if args.require_review_ack:
            sys.stderr.write(
                "error: cannot resolve base ref for --require-review-ack; "
                "fetch origin/main or pass --base <ref> before running.\n"
            )
            return 1
        sys.stdout.write("pr scope summary: skipped (no base ref found)\n")
        return 0

    try:
        report = collect_scope(root, base, include_working_tree=not args.committed_only)
    except (ValueError, WorkspaceCratesError) as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2

    triggers = plan_review_triggers(report)
    sys.stdout.write(
        f"pr scope summary: {report.changed_files} file(s), {report.total_lines} line(s) "
        f"(+{report.added_lines}/-{report.deleted_lines}), {len(report.touched_crates)} crate(s), "
        f"{len(triggers)} plan-review trigger(s)\n"
    )
    if triggers:
        for trigger in triggers:
            sys.stdout.write(f"  trigger: {trigger}\n")
        if args.require_review_ack and not args.review_ref.strip():
            sys.stderr.write(f"error: Sub-issue plan-review required before opening PR.\n  fix: {FIX_HINT}\n")
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
