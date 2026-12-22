#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Select which of the 6 heavy CI jobs must run and whether a change is docs-only (#2281, #249).

Fail-closed by design: any ambiguity, unreadable/duplicate/empty workspace manifest, or unknown
path enables all 6 heavy jobs and `check-tools`.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tomllib
from collections.abc import Callable, Iterable
from fnmatch import fnmatchcase
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ZERO_SHA = "0" * 40

HEAVY_JOBS: tuple[str, ...] = tuple(
    "no-std-reentry kernel-no-std embedded-link-check execution-host-link-check fsm-timer-scan-coverage condition-one-coverage".split()
)
ALL_JOBS: frozenset[str] = frozenset(HEAVY_JOBS)
KERNEL_SOURCE_JOBS: frozenset[str] = frozenset({"kernel-no-std", "fsm-timer-scan-coverage", "condition-one-coverage"})
MBT_HEAVY_JOBS: frozenset[str] = frozenset({"kernel-no-std", "no-std-reentry"})
DOCS_ONLY = "docs-only"
RUN_CHECK_TOOLS = "run-check-tools"
PRODUCT_CODE_SUBDIRS: frozenset[str] = frozenset({"src", "tests", "specs", "benches", "examples"})
DOCS_ONLY_EVENTS: frozenset[str] = frozenset({"pull_request", "merge_group", "push"})
DOCS_ONLY_PREFIXES: tuple[str, ...] = ("website/", "tools/doc-semantic-verify/")
# Explicit fail-closed allowlist for non-executable .github/ files (#418).
GITHUB_DOCS_ONLY_EXACT: frozenset[str] = frozenset({".github/CODEOWNERS"})
GITHUB_DOCS_ONLY_EXCLUDED_PREFIXES: tuple[str, ...] = (".github/actions/", ".github/tests/")
GITHUB_ISSUE_TEMPLATE_PREFIX = ".github/ISSUE_TEMPLATE/"
GITHUB_ISSUE_TEMPLATE_EXTENSIONS: tuple[str, ...] = (".md", ".yml", ".yaml")
# Markdown that a build or Rust test may read (e.g. legacy_ui RESULTS.md / SUMMARY.md).
DOCS_ONLY_EXCLUDED: tuple[str, ...] = (".github/*", "crates/*", "tools/*/src/*", "tools/*/tests/*")

# Ordered path rules evaluated top-to-bottom; unmatched paths fail closed (ALL_JOBS).
PATH_RULES: tuple[tuple[tuple[str, ...], frozenset[str]], ...] = (
    (
        ("Cargo.toml", "Cargo.lock", "rust-toolchain", "rust-toolchain.toml", ".cargo/*", ".github/*", "scripts/*"),
        ALL_JOBS,
    ),
    (
        ("crates/fraktor-actor-port/*", "crates/fraktor-actor-kernel/*", "crates/fraktor-actor-kernel-domain/*"),
        ALL_JOBS,
    ),
    (("crates/fraktor-actor-adaptor-std/*",), frozenset({"no-std-reentry", "embedded-link-check"})),
    (("crates/fraktor-actor-adaptor-tokio/*",), frozenset({"embedded-link-check"})),
    (("crates/fraktor-actor/tests/*",), KERNEL_SOURCE_JOBS | frozenset({"embedded-link-check"})),
    (("crates/fraktor-actor/*",), frozenset({"embedded-link-check"})),
    (
        tuple(
            "crates/fraktor-actor-typed/* crates/fraktor-stream-kernel/* crates/fraktor-stream-kernel-domain/* crates/fraktor-stream-port/*".split()
        ),
        frozenset({"no-std-reentry"}),
    ),
    (("tools/no-std-reentry-verify/*",), frozenset({"no-std-reentry"})),
    (("tools/kernel-source-tests/*", "tools/kernel-test-host/*"), KERNEL_SOURCE_JOBS),
    (("tools/embedded-link-check/*",), frozenset({"embedded-link-check"})),
    (("tools/execution-host-link-check/*",), frozenset({"execution-host-link-check"})),
    (("tools/lean/*",), frozenset()),
    (
        tuple(
            (
                "crates/fraktor-config/* crates/fraktor-config-*/* crates/fraktor-stream-testkit/* "
                "crates/fraktor-stream-typed/* crates/fraktor-testkit/* crates/fraktor-testkit-typed/* "
                "examples/* docs/* website/* tools/doc-semantic-verify/* specs/requirements/* ledger/* "
                "quint-verify/* quint-verify.json README.md README.ja.md AGENTS.md AGENTS.ja.md "
                "CLAUDE.md SECURITY.md NOTICE LICENSE-APACHE"
            ).split()
        ),
        frozenset(),
    ),
)


def _normalize_path(raw: str) -> str:
    normalized = raw.strip().replace("\\", "/")
    while normalized.startswith("./"):
        normalized = normalized[2:]
    return normalized


def _parse_toml(read_file: Callable[[str], str | None], path: str) -> tuple[dict | None, str | None]:
    text = read_file(path)
    if text is None:
        return None, f"cannot read {path}"
    try:
        return tomllib.loads(text), None
    except tomllib.TOMLDecodeError as err:
        return None, f"invalid {path}: {err}"


def load_workspace_crates(read_file: Callable[[str], str | None]) -> tuple[dict[str, str] | None, str | None]:
    """Read workspace member directories under crates/ and their [package].name via tomllib (#2184)."""
    root_doc, err = _parse_toml(read_file, "Cargo.toml")
    if root_doc is None:
        return None, err
    workspace = root_doc.get("workspace")
    members = workspace.get("members") if isinstance(workspace, dict) else None
    if not isinstance(members, list) or not all(isinstance(m, str) for m in members):
        return None, "Cargo.toml missing [workspace].members"
    dir_to_pkg: dict[str, str] = {}
    seen_names: set[str] = set()
    for raw_member in members:
        rel_dir = _normalize_path(raw_member).rstrip("/")
        if rel_dir == "crates":
            return None, "workspace crate cannot live directly at crates/Cargo.toml"
        if not rel_dir.startswith("crates/"):
            continue
        if any(seg in ("", ".", "..") for seg in rel_dir.split("/")):
            return None, f"invalid workspace member path: {raw_member!r}"
        manifest = f"{rel_dir}/Cargo.toml"
        pkg_doc, pkg_err = _parse_toml(read_file, manifest)
        if pkg_doc is None:
            return None, pkg_err
        pkg_table = pkg_doc.get("package")
        name = pkg_table.get("name") if isinstance(pkg_table, dict) else None
        if not isinstance(name, str) or not name:
            return None, f"{manifest} missing [package].name"
        if name in seen_names or rel_dir in dir_to_pkg:
            return None, f"duplicate workspace crate ({name} at {rel_dir})"
        seen_names.add(name)
        dir_to_pkg[rel_dir] = name
    return (dir_to_pkg, None) if dir_to_pkg else (None, "no workspace crates found under crates/")


def normalize_crate_path(path: str, crate_map: dict[str, str] | None) -> str | None:
    """Rewrite `<crate_dir>/<rest>` to `crates/<package_name>/<rest>` by longest `/` boundary match."""
    normalized = _normalize_path(path)
    if not normalized.startswith("crates/"):
        return normalized
    if crate_map is None:
        return None
    matches = [
        (len(d), pkg, normalized[len(d) + 1 :])
        for d, pkg in crate_map.items()
        if normalized.startswith(f"{d}/") and len(normalized) > len(d) + 1
    ]
    if not matches:
        return None
    _, pkg, rest = max(matches, key=lambda item: item[0])
    return f"crates/{pkg}/{rest}"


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
    return (frozenset({job}) if job in ALL_JOBS else frozenset()) if isinstance(job, str) else MBT_HEAVY_JOBS


def _resolve_crates(
    read_file: Callable[[str], str | None] | None, repo_root: Path, crate_map: dict[str, str] | None, action: str
) -> tuple[dict[str, str] | None, bool]:
    if crate_map is not None:
        return crate_map, True
    loaded, reason = load_workspace_crates(read_file or read_repo_file(repo_root))
    if loaded is None:
        print(f"warning: {reason}; {action}", file=sys.stderr)
        return None, False
    return loaded, True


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
        return MBT_HEAVY_JOBS if read_file is None else _mbt_replay_jobs(normalized, read_file)
    if normalized.startswith("crates/"):
        resolved, ok = _resolve_crates(read_file, ROOT, crate_map, "enabling all heavy jobs")
        canonical = normalize_crate_path(normalized, resolved) if ok else None
        if canonical is None:
            return ALL_JOBS
        normalized = canonical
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
    if not path.startswith(".github/"):
        return False
    if path.startswith(GITHUB_DOCS_ONLY_EXCLUDED_PREFIXES):
        return False
    if path in GITHUB_DOCS_ONLY_EXACT:
        return True
    if path.startswith(GITHUB_ISSUE_TEMPLATE_PREFIX):
        return path.endswith(GITHUB_ISSUE_TEMPLATE_EXTENSIONS)
    return path.endswith(".md")


def _is_docs_only_path(raw_path: str) -> bool:
    """True when a single repository-relative path is allowed in a docs-only change."""
    path = _normalize_path(raw_path)
    if not path or path.startswith("/") or path.endswith("/") or ".." in path.split("/"):
        return False
    # website/** and tools/doc-semantic-verify/** are checked by docs-ci.yml (never read by Rust tests).
    if path.startswith(DOCS_ONLY_PREFIXES):
        return not path.endswith(".qnt")
    if path.startswith(".github/"):
        return _is_allowed_github_docs_path(path)
    return path.endswith(".md") and not any(fnmatchcase(path, pattern) for pattern in DOCS_ONLY_EXCLUDED)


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
    """Decide which of the 6 heavy jobs must run; fail-closed on any ambiguity."""
    path_list = [] if paths is None else list(paths)
    if not path_list:
        return _all_true()
    if docs_only(event, path_list, base_ref=base_ref):
        return {job: False for job in HEAVY_JOBS}
    if event not in ("pull_request", "merge_group") or _normalize_base_ref(event, base_ref) != "main":
        return _all_true()
    resolved_crates = crate_map
    if any(_normalize_path(path).startswith("crates/") for path in path_list):
        resolved_crates, ok = _resolve_crates(read_file, repo_root, crate_map, "enabling all heavy jobs")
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
    """Return paths changed in `base..head`, or None on missing base or git error."""
    base_clean = base.strip()
    head_clean = head.strip()
    if not base_clean or base_clean == ZERO_SHA or not head_clean:
        return None
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "diff", "-z", "--name-only", "--no-renames", f"{base_clean}..{head_clean}"],
            check=True,
            capture_output=True,
            text=True,
        )
    except (OSError, UnicodeError, subprocess.CalledProcessError) as error:
        print(f"warning: git diff failed ({error}); enabling all heavy jobs", file=sys.stderr)
        return None
    return [entry for entry in proc.stdout.split("\0") if entry]


def is_product_code_path(raw_path: str, *, repo_root: Path = ROOT, crate_map: dict[str, str] | None = None) -> bool:
    """True only for existing product crate code paths `<crate_dir>/(src|tests|specs|benches|examples)/...` (#2075, #2184)."""
    if raw_path != raw_path.strip() or "\\" in raw_path:
        return False
    path = raw_path
    while path.startswith("./"):
        path = path[2:]
    parts = path.split("/")
    if (
        not path
        or path.startswith("/")
        or path.endswith("/")
        or any(p in ("", ".", "..") for p in parts)
        or parts[0] != "crates"
    ):
        return False
    resolved_crates, ok = _resolve_crates(None, repo_root, crate_map, "running check-tools")
    canonical = normalize_crate_path(path, resolved_crates) if ok else None
    if canonical is None:
        return False
    cparts = canonical.split("/")
    return (
        len(cparts) >= 4
        and cparts[0] == "crates"
        and cparts[2] in PRODUCT_CODE_SUBDIRS
        and all(ch.isascii() and (ch.isalnum() or ch in "-_") for ch in cparts[1])
    )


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
    path_list = [] if paths is None else list(paths)
    if event not in ("pull_request", "merge_group") or _normalize_base_ref(event, base_ref) != "main" or not path_list:
        return True
    resolved_crates = crate_map
    if any(_normalize_path(path).startswith("crates/") for path in path_list):
        resolved_crates, ok = _resolve_crates(read_file, repo_root, crate_map, "running check-tools")
        if not ok:
            return True
    return not all(is_product_code_path(path, repo_root=repo_root, crate_map=resolved_crates) for path in path_list)


def format_github_output(selection: dict[str, bool]) -> str:
    """Format selection as GitHub Actions GITHUB_OUTPUT key=value lines."""
    return "".join(
        f"{key}={'true' if selection[key] else 'false'}\n" for key in (*HEAVY_JOBS, DOCS_ONLY, RUN_CHECK_TOOLS)
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python3 scripts/select_pr_ci_jobs.py", description=__doc__.splitlines()[0], allow_abbrev=False
    )
    parser.add_argument("--event", default=os.environ.get("GITHUB_EVENT_NAME", ""))
    parser.add_argument("--base-ref", default=os.environ.get("GITHUB_BASE_REF", "main"))
    parser.add_argument("--base", default="")
    parser.add_argument("--head", default="HEAD")
    parser.add_argument("--files", nargs="*", default=None)
    parser.add_argument("--repo-root", type=Path, default=ROOT)
    parser.add_argument("--github-output", default=os.environ.get("GITHUB_OUTPUT", ""))
    args = parser.parse_args(argv)

    if args.files is not None:
        paths: list[str] | None = args.files
    elif args.event not in DOCS_ONLY_EVENTS or _normalize_base_ref(args.event, args.base_ref) != "main":
        paths = None
    else:
        paths = git_changed_files(args.base, args.head, repo_root=args.repo_root)

    reader = read_repo_file(args.repo_root) if args.files is not None else read_git_file(args.repo_root, args.head)
    crate_map, manifest_error = (
        load_workspace_crates(reader)
        if paths and any(_normalize_path(p).startswith("crates/") for p in paths)
        else (None, None)
    )
    if manifest_error is not None:
        print(f"warning: {manifest_error}; enabling all heavy jobs and check-tools", file=sys.stderr)
        selection = {
            **_all_true(),
            DOCS_ONLY: docs_only(args.event, paths, base_ref=args.base_ref),
            RUN_CHECK_TOOLS: True,
        }
    else:
        selection = select_pr_ci_jobs(
            args.event, paths, base_ref=args.base_ref, read_file=reader, repo_root=args.repo_root, crate_map=crate_map
        )
        selection[DOCS_ONLY] = docs_only(args.event, paths, base_ref=args.base_ref)
        selection[RUN_CHECK_TOOLS] = run_check_tools(
            args.event, paths, base_ref=args.base_ref, repo_root=args.repo_root, read_file=reader, crate_map=crate_map
        )
    print(json.dumps(selection, separators=(",", ":")))
    if args.github_output:
        with open(args.github_output, "a", encoding="utf-8") as handle:
            handle.write(format_github_output(selection))
    return 0


if __name__ == "__main__":
    sys.exit(main())
