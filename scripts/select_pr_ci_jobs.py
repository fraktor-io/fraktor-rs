#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select which of the 5 heavy CI jobs must run and whether a change is docs-only (#2281, #249).

Fail-closed by design: any unsupported event, non-main target branch,
missing/zero base SHA, git diff error, empty file list, or path outside the
explicitly proven dependency table enables all 5 heavy jobs.

It also reports docs-only: a pull_request, merge_group, or push targeting main
that changes only allowed Markdown and PNG images, website/**, tools/doc-semantic-verify/**
files (excluding *.qnt and DOCS_ONLY_EXCLUDED), or ledger/nodes.yaml runs docs-check instead of
check, fast-gates, quint, windows, id-allocator, and the 5 heavy jobs
(docs/design/ci-md-only-skip-design.md).
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections.abc import Callable, Iterable
from fnmatch import fnmatchcase
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import crate_paths  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
ZERO_SHA = "0" * 40
REGULAR_MODES = ("000000", "100644", "100755")  # git's modes of an absent file and of a regular one

HEAVY_JOBS: tuple[str, ...] = (
    "no-std-reentry",
    "kernel-no-std",
    "embedded-link-check",
    "execution-host-link-check",
    "condition-one-coverage",
)
ALL_JOBS: frozenset[str] = frozenset(HEAVY_JOBS)
KERNEL_SOURCE_JOBS: frozenset[str] = frozenset({"kernel-no-std", "condition-one-coverage"})
MBT_HEAVY_JOBS: frozenset[str] = frozenset({"kernel-no-std", "no-std-reentry"})
DOCS_ONLY = "docs-only"
RUN_CHECK_TOOLS = "run-check-tools"
QUINT_PR_CHECKS = "quint-pr-checks"
QUINT_PR_CHECKS_PATTERNS: tuple[str, ...] = tuple(
    """
    *.qnt quint-fixtures/* quint-verify/* quint-verify.json mbt-replays/* mbt-replays.json
    tools/xtask/Cargo.lock tools/xtask/src/bin/quint-pr-specs.rs tools/xtask/quint-pr-specs-domain/*
    tools/xtask/src/quint_content.rs tools/xtask/xtask/src/main.rs tools/xtask/xtask/src/quint_fixtures*
    tools/xtask/quint-fixtures-domain/* scripts/quint-check-specs.sh scripts/select_pr_ci_jobs.py
    package.json package-lock.json patches/* .github/actions/quint-evaluator/* .github/workflows/ci.yml
    """.split()
)
PRODUCT_CODE_SUBDIRS: frozenset[str] = frozenset({"src", "tests", "specs", "benches", "examples"})
# Records whose content no step of `check-tools` reads (`tools_check_domain::is_product_record`).
PRODUCT_RECORDS = ("docs/verification/public-api-coverage.tsv", "docs/verification/public-api-evidence.json")
DOCS_ONLY_EVENTS: frozenset[str] = frozenset({"pull_request", "merge_group", "push"})
DOCS_ONLY_PREFIXES: tuple[str, ...] = ("website/", "tools/doc-semantic-verify/")
# No build reads it, and `check_fast_gates.sh --docs-only` runs its every check.
DOCS_ONLY_EXACT: frozenset[str] = frozenset({"ledger/nodes.yaml"})
# Explicit fail-closed allowlist for non-executable .github/ files (#418). Workflows, actions,
# scripts, tests, dependabot, and any unknown .github/ files stay docs_only = false.
GITHUB_DOCS_ONLY_EXACT: frozenset[str] = frozenset({".github/CODEOWNERS"})
GITHUB_DOCS_ONLY_EXCLUDED_PREFIXES: tuple[str, ...] = (".github/actions/", ".github/tests/")
GITHUB_ISSUE_TEMPLATE_PREFIX = ".github/ISSUE_TEMPLATE/"
GITHUB_ISSUE_TEMPLATE_EXTENSIONS: tuple[str, ...] = (".md", ".yml", ".yaml")
# A PNG is documentation as Markdown is; every other image format still runs everything.
DOCS_ONLY_SUFFIXES: tuple[str, ...] = (".md", ".png")
# Markdown or an image that a build or a Rust test may read (tools/syn-check/tests/legacy_ui reads its
# RESULTS.md and SUMMARY.md). The tests of qnt-spec-lint read the templates of the spec-kind pages (#3000).
DOCS_ONLY_EXCLUDED: tuple[str, ...] = (".github/*", "crates/*", "tools/*/src/*", "tools/*/tests/*")
DOCS_ONLY_EXCLUDED += ("docs/design/spec-kind.md", "docs/design/spec-kind.ja.md")

# Ordered path rules evaluated top-to-bottom; first match decides the affected
# heavy jobs. Any path matching no rule falls through to fail-closed (ALL_JOBS).
#
# Dependencies are verified directly from workspace and tools/*/Cargo.toml,
# tools/kernel-source-tests/src/kernel_src symlink, and include_str! reads:
# - tools/no-std-reentry-verify -> fraktor-actor-adaptor-std, fraktor-actor-kernel,
#   fraktor-actor-domain, fraktor-actor-port, fraktor-actor-typed-kernel,
#   fraktor-stream-kernel, fraktor-stream-domain, fraktor-stream-port
# - tools/kernel-source-tests -> fraktor-actor-kernel (symlink),
#   fraktor-actor-domain, fraktor-actor-port, tools/kernel-test-host,
#   crates/fraktor-actor/tests/*.json (include_str!)
# - tools/embedded-link-check -> fraktor-actor, fraktor-actor-kernel,
#   fraktor-actor-domain, fraktor-actor-port (+ adaptor-* fail-closed)
# - tools/execution-host-link-check -> fraktor-actor-kernel,
#   fraktor-actor-domain, fraktor-actor-port
PATH_RULES: tuple[tuple[tuple[str, ...], frozenset[str]], ...] = (
    # Global fail-closed inputs: root Cargo, toolchain, CI, scripts.
    (
        ("Cargo.toml", "Cargo.lock", "rust-toolchain", "rust-toolchain.toml", ".cargo/*", ".github/*", "scripts/*"),
        ALL_JOBS,
    ),
    # Core crates affecting all 5 heavy jobs directly or transitively.
    (("crates/fraktor-actor-port/*", "crates/fraktor-actor-kernel/*", "crates/fraktor-actor-domain/*"), ALL_JOBS),
    # Adaptor and bundle crates.
    (("crates/fraktor-actor-adaptor-std/*",), frozenset({"no-std-reentry", "embedded-link-check"})),
    (("crates/fraktor-actor-adaptor-tokio/*",), frozenset({"embedded-link-check"})),
    # fraktor-actor/tests/*.json fixtures are include_str!-ed by kernel tests.
    (("crates/fraktor-actor/tests/*",), KERNEL_SOURCE_JOBS | frozenset({"embedded-link-check"})),
    (("crates/fraktor-actor/*",), frozenset({"embedded-link-check"})),
    # Direct and transitive dependencies of tools/no-std-reentry-verify.
    (
        (
            "crates/fraktor-actor-typed-kernel/*",
            "crates/fraktor-stream-kernel/*",
            "crates/fraktor-stream-domain/*",
            "crates/fraktor-stream-port/*",
        ),
        frozenset({"no-std-reentry"}),
    ),
    # Standalone verification tools mapped to their owning heavy jobs.
    (("tools/no-std-reentry-verify/*",), frozenset({"no-std-reentry"})),
    (("tools/kernel-source-tests/*", "tools/kernel-test-host/*"), KERNEL_SOURCE_JOBS),
    (("tools/embedded-link-check/*",), frozenset({"embedded-link-check"})),
    (("tools/execution-host-link-check/*",), frozenset({"execution-host-link-check"})),
    # Lean 4 proof project is verified by lean-verify.yml and never read by the 5 jobs.
    (("tools/lean/*",), frozenset()),
    # Proven independent crates, examples, docs, and metadata.
    (
        tuple(
            """
            crates/fraktor-config/* crates/fraktor-config-*/* crates/fraktor-stream-testkit/*
            crates/fraktor-stream-typed-kernel/* crates/fraktor-testkit/* crates/fraktor-testkit-typed/*
            examples/* docs/* website/* tools/doc-semantic-verify/* specs/requirements/* ledger/*
            itf-cache/* quint-verify/* quint-verify.json README.md README.ja.md AGENTS.md
            AGENTS.ja.md CLAUDE.md SECURITY.md NOTICE LICENSE-APACHE
            """.split()
        ),
        frozenset(),
    ),
)


def _normalize_path(raw: str) -> str:
    normalized = raw.strip().replace("\\", "/")
    while normalized.startswith("./"):
        normalized = normalized[2:]
    return normalized


def _mbt_replay_jobs(path: str, read_file: Callable[[str], str | None]) -> frozenset[str]:
    """Resolve an mbt-replays/*.json entry to the heavy job it names, fail-closed."""
    content = read_file(path)
    if content is None:
        return MBT_HEAVY_JOBS
    try:
        data = json.loads(content)
    except json.JSONDecodeError:
        return MBT_HEAVY_JOBS
    job = data.get("job") if isinstance(data, dict) else None
    if not isinstance(job, str):
        return MBT_HEAVY_JOBS
    return frozenset({job}) if job in ALL_JOBS else frozenset()


def affected_jobs_for_path(
    path: str, read_file: Callable[[str], str | None] | None = None, *, crate_map: dict[str, str] | None = None
) -> frozenset[str]:
    """Return the subset of HEAVY_JOBS affected by a single repository-relative path."""
    normalized = _normalize_path(path)
    if not normalized or normalized.startswith("/") or ".." in normalized.split("/"):
        return ALL_JOBS
    if normalized == "mbt-replays.json":
        return MBT_HEAVY_JOBS
    if fnmatchcase(normalized, "mbt-replays/*.json"):
        if read_file is None:
            return MBT_HEAVY_JOBS
        return _mbt_replay_jobs(normalized, read_file)
    if normalized.startswith("crates/"):
        normalized = crate_paths.canonicalize_crate_path(
            normalized, read_file or read_repo_file(ROOT), crate_map, "enabling all heavy jobs"
        )
        if normalized is None:
            return ALL_JOBS
    for patterns, jobs in PATH_RULES:
        if any(fnmatchcase(normalized, pattern) for pattern in patterns):
            return jobs
    return ALL_JOBS


def _all_true() -> dict[str, bool]:
    return {job: True for job in HEAVY_JOBS}


def _normalize_base_ref(event: str, base_ref: str) -> str:
    ref = base_ref.strip()
    if event in ("merge_group", "push") and ref.startswith("refs/heads/"):
        return ref.removeprefix("refs/heads/")
    return ref


def _is_allowed_github_docs_path(path: str) -> bool:
    """True only for explicitly allowlisted non-executable .github/ files (#418)."""
    if not path.startswith(".github/") or path.startswith(GITHUB_DOCS_ONLY_EXCLUDED_PREFIXES):
        return False
    if path in GITHUB_DOCS_ONLY_EXACT:
        return True
    if path.startswith(GITHUB_ISSUE_TEMPLATE_PREFIX):
        return path.endswith(GITHUB_ISSUE_TEMPLATE_EXTENSIONS)
    return path.endswith(".md")


def _is_docs_only_path(raw_path: str) -> bool:
    """True when a single repository-relative path is allowed in a docs-only change."""
    if raw_path in DOCS_ONLY_EXACT:  # not normalized: `ledger\nodes.yaml` names another file
        return True
    path = _normalize_path(raw_path)
    if not path or path.startswith("/") or path.endswith("/") or ".." in path.split("/"):
        return False
    # docs-ci.yml verifies these directories, test fixtures included, and no Rust test reads them.
    # Checked first, so DOCS_ONLY_EXCLUDED ("tools/*/tests/*") applies only to files outside them.
    if path.startswith(DOCS_ONLY_PREFIXES):
        return not path.endswith(".qnt")
    if path.startswith(".github/"):
        return _is_allowed_github_docs_path(path)
    return path.endswith(DOCS_ONLY_SUFFIXES) and not any(fnmatchcase(path, pattern) for pattern in DOCS_ONLY_EXCLUDED)


def docs_only(event: str, paths: Iterable[str] | None, *, base_ref: str = "main") -> bool:
    """True only for pull_request, merge_group, or push to main with exclusively docs-only paths."""
    if event not in DOCS_ONLY_EVENTS or _normalize_base_ref(event, base_ref) != "main" or paths is None:
        return False
    path_list = list(paths)
    return bool(path_list) and all(_is_docs_only_path(path) for path in path_list)


def select_pr_ci_jobs(
    event: str,
    paths: Iterable[str] | None,
    *,
    base_ref: str = "main",
    read_file: Callable[[str], str | None] | None = None,
    repo_root: Path = ROOT,
    crate_map: dict[str, str] | None = None,
) -> dict[str, bool]:
    """Decide which of the 5 heavy jobs must run; fail-closed on any ambiguity."""
    path_list = list(paths) if paths is not None else []
    if not path_list:
        return _all_true()
    if docs_only(event, path_list, base_ref=base_ref):
        return {job: False for job in HEAVY_JOBS}
    # A merge group runs the heavy jobs its own change selects, as a PR does (#576).
    if event not in ("pull_request", "merge_group") or _normalize_base_ref(event, base_ref) != "main":
        return _all_true()
    resolved_crates, ok = crate_paths.resolve_crates_for_paths(
        path_list, read_file or read_repo_file(repo_root), crate_map, "enabling all heavy jobs"
    )
    if not ok:
        return _all_true()
    required: set[str] = set()
    for path in path_list:
        required |= affected_jobs_for_path(path, read_file=read_file, crate_map=resolved_crates)
        if required == ALL_JOBS:
            break
    return {job: job in required for job in HEAVY_JOBS}


def read_repo_file(repo_root: Path) -> Callable[[str], str | None]:
    """Return a safe file reader rooted at repo_root."""

    def _reader(rel_path: str) -> str | None:
        try:
            return (repo_root / rel_path).read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            return None

    return _reader


def read_git_file(repo_root: Path, rev: str) -> Callable[[str], str | None]:
    """Return a safe file reader that reads blobs from git revision `rev`."""
    rev_clean = rev.strip()

    def _reader(rel_path: str) -> str | None:
        if not rev_clean:
            return None
        try:
            proc = subprocess.run(
                ["git", "-C", str(repo_root), "show", f"{rev_clean}:{rel_path}"],
                check=True,
                capture_output=True,
                text=True,
            )
        except (OSError, UnicodeError, subprocess.CalledProcessError):
            return None
        return proc.stdout

    return _reader


def git_changed_files(base: str, head: str, repo_root: Path = ROOT) -> list[str] | None:
    """Return paths changed in `base..head`, or None on missing base, git error, symbolic link, or submodule."""
    base_clean = base.strip()
    head_clean = head.strip()
    if not base_clean or base_clean == ZERO_SHA or not head_clean:
        return None
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "diff", "-z", "--raw", "--no-renames", f"{base_clean}..{head_clean}"],
            check=True,
            capture_output=True,
            text=True,
        )
    except (OSError, UnicodeError, subprocess.CalledProcessError) as error:
        print(f"warning: git diff failed ({error}); enabling all heavy jobs", file=sys.stderr)
        return None
    fields = proc.stdout.split("\0")[:-1]  # `:<old mode> <new mode> <old blob> <new blob> <status>`, then the path
    if any(mode not in REGULAR_MODES for entry in fields[::2] for mode in entry[1:].split(" ")[:2]):
        print("warning: a changed path is no regular file; enabling all heavy jobs", file=sys.stderr)
        return None
    return fields[1::2]


def skips_check_tools(raw_path: str, *, repo_root: Path = ROOT, crate_map: dict[str, str] | None = None) -> bool:
    """True only for product records and existing `<crate_dir>/(src|tests|specs|benches|examples)/...` (#2075, #2184)."""
    if raw_path != raw_path.strip():
        return False
    path = raw_path
    while path.startswith("./"):
        path = path[2:]
    if not path or path.startswith("/") or path.endswith("/") or "\\" in path:
        return False
    parts = path.split("/")
    if any(part in ("", ".", "..") for part in parts) or (path not in PRODUCT_RECORDS and parts[0] != "crates"):
        return False
    if path in PRODUCT_RECORDS:
        return True
    canonical = crate_paths.canonicalize_crate_path(path, read_repo_file(repo_root), crate_map, "running check-tools")
    if canonical is None:
        return False
    cparts = canonical.split("/")
    if len(cparts) < 4 or cparts[0] != "crates" or cparts[2] not in PRODUCT_CODE_SUBDIRS:
        return False
    return all(ch.isascii() and (ch.isalnum() or ch in "-_") for ch in cparts[1])


def run_check_tools(
    event: str,
    paths: Iterable[str] | None,
    *,
    base_ref: str = "main",
    repo_root: Path = ROOT,
    read_file: Callable[[str], str | None] | None = None,
    crate_map: dict[str, str] | None = None,
) -> bool:
    """Fail-closed decision on whether `check-tools` must run (#2075)."""
    if docs_only(event, paths, base_ref=base_ref):
        return False
    if event not in ("pull_request", "merge_group") or _normalize_base_ref(event, base_ref) != "main":
        return True
    path_list = list(paths) if paths is not None else []
    if not path_list:
        return True
    resolved_crates, ok = crate_paths.resolve_crates_for_paths(
        path_list, read_file or read_repo_file(repo_root), crate_map, "running check-tools"
    )
    if not ok:
        return True
    return not all(skips_check_tools(path, repo_root=repo_root, crate_map=resolved_crates) for path in path_list)


def _is_quint_pr_check_path(path: str) -> bool:
    if not path or path.startswith("/") or ".." in path.split("/"):
        return True
    if any(fnmatchcase(path, pattern) for pattern in QUINT_PR_CHECKS_PATTERNS):
        return True
    return path.endswith("_traces.json") or (
        path.startswith(("crates/", "tools/", "examples/")) and path.endswith(".json")
    )


def needs_quint_pr_checks(event: str, paths: Iterable[str] | None, *, base_ref: str = "main") -> bool:
    """Fail-closed decision on whether `quint-pr-checks` must run on a pull_request (#2879).

    Mirrors `tools_check_domain::should_run_quint_pr_checks` (proved in `tools/lean/tooling/ToolsCheck.lean`);
    `scope_select_parity.rs` keeps both in step.
    """
    if docs_only(event, paths, base_ref=base_ref) or event != "pull_request":
        return False
    if _normalize_base_ref(event, base_ref) != "main" or paths is None:
        return True
    path_list = [_normalize_path(p) for p in paths]
    return not path_list or any(_is_quint_pr_check_path(path) for path in path_list)


def format_github_output(selection: dict[str, bool]) -> str:
    """Format selection as GitHub Actions GITHUB_OUTPUT key=value lines."""
    return "".join(
        f"{key}={'true' if selection[key] else 'false'}\n"
        for key in (*HEAVY_JOBS, DOCS_ONLY, RUN_CHECK_TOOLS, QUINT_PR_CHECKS)
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python3 scripts/select_pr_ci_jobs.py", description=__doc__.splitlines()[0], allow_abbrev=False
    )
    parser.add_argument("--event", default=os.environ.get("GITHUB_EVENT_NAME", ""), help="GitHub event name")
    parser.add_argument("--base-ref", default=os.environ.get("GITHUB_BASE_REF", "main"), help="Target branch/ref")
    parser.add_argument("--base", default="", help="Base commit SHA or ref for git diff")
    parser.add_argument("--head", default="HEAD", help="Head commit SHA or ref for git diff")
    parser.add_argument("--files", nargs="*", default=None, help="Explicit changed file paths instead of git diff")
    parser.add_argument("--repo-root", type=Path, default=ROOT, help="Repository root for git diff and lookups")
    parser.add_argument("--github-output", default=os.environ.get("GITHUB_OUTPUT", ""), help="GITHUB_OUTPUT file path")
    args = parser.parse_args(argv)

    paths: list[str] | None
    if args.files is not None:
        paths = args.files
    elif args.event not in DOCS_ONLY_EVENTS or _normalize_base_ref(args.event, args.base_ref) != "main":
        paths = None
    else:
        paths = git_changed_files(args.base, args.head, repo_root=args.repo_root)

    reader = read_repo_file(args.repo_root) if args.files is not None else read_git_file(args.repo_root, args.head)
    base_reader = None if args.files is not None else read_git_file(args.repo_root, args.base)
    crate_map, ok = crate_paths.resolve_crates_for_paths(
        paths, reader, None, "enabling all heavy jobs and check-tools", base_reader=base_reader
    )
    if ok:
        kw = {"base_ref": args.base_ref, "read_file": reader, "repo_root": args.repo_root, "crate_map": crate_map}
        selection = select_pr_ci_jobs(args.event, paths, **kw)
        selection[RUN_CHECK_TOOLS] = run_check_tools(args.event, paths, **kw)
    else:
        selection = {**_all_true(), RUN_CHECK_TOOLS: True}
    selection[DOCS_ONLY] = docs_only(args.event, paths, base_ref=args.base_ref)
    selection[QUINT_PR_CHECKS] = needs_quint_pr_checks(args.event, paths, base_ref=args.base_ref)
    print(json.dumps(selection, separators=(",", ":")))
    if args.github_output:
        with open(args.github_output, "a", encoding="utf-8") as handle:
            handle.write(format_github_output(selection))
    return 0


if __name__ == "__main__":
    sys.exit(main())
