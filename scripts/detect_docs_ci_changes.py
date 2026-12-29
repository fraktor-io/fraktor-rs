#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Detect which independent Docs CI jobs must run for a GitHub Actions event (#249).

Fail-closed by design: any git diff error, missing/zero base SHA, invalid path,
or unsupported event enables every downstream check whose target entrypoint
exists in the repository.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections.abc import Iterable
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ZERO_SHA = "0" * 40

WEBSITE_ENTRYPOINT = Path("website/scripts/build_site.py")
SEMANTIC_VERIFY_ENTRYPOINT = Path("tools/doc-semantic-verify/scripts/run_tests.sh")

META_PATHS: frozenset[str] = frozenset({".github/workflows/docs-ci.yml", "scripts/detect_docs_ci_changes.py"})
DIFF_EVENTS: frozenset[str] = frozenset({"pull_request", "merge_group", "push"})
FULL_EVENTS: frozenset[str] = frozenset({"workflow_dispatch"})
OUTPUT_KEYS: tuple[str, ...] = ("run-website", "run-semantic-verify", "run_docs_hygiene", "docs-changed")


def _normalize_path(raw: str) -> str:
    normalized = raw.strip().replace("\\", "/")
    while normalized.startswith("./"):
        normalized = normalized[2:]
    return normalized


def _is_valid_rel_path(path: str) -> bool:
    return bool(path) and not path.startswith("/") and ".." not in path.split("/")


# Paths outside Markdown that `select_pr_ci_jobs.py` treats as documentation by their full name.
DOCS_HYGIENE_EXACT: frozenset[str] = frozenset({".github/CODEOWNERS", "ledger/nodes.yaml"})
GITHUB_ISSUE_TEMPLATE_PREFIX = ".github/ISSUE_TEMPLATE/"
GITHUB_ISSUE_TEMPLATE_EXTENSIONS: tuple[str, ...] = (".md", ".yml", ".yaml")


def _is_docs_hygiene_path(path: str) -> bool:
    return (
        path.startswith(("docs/", "website/", "tools/doc-semantic-verify/"))
        or path.endswith((".md", ".png"))
        or path in DOCS_HYGIENE_EXACT
        or (path.startswith(GITHUB_ISSUE_TEMPLATE_PREFIX) and path.endswith(GITHUB_ISSUE_TEMPLATE_EXTENSIONS))
        or path in META_PATHS
    )


def detect_docs_ci_changes(event: str, paths: Iterable[str] | None, *, repo_root: Path = ROOT) -> dict[str, bool]:
    """Decide which Docs CI jobs must run; fail-closed on diff errors when targets exist."""
    has_website = (repo_root / WEBSITE_ENTRYPOINT).is_file()
    has_semantic_verify = (repo_root / SEMANTIC_VERIFY_ENTRYPOINT).is_file()
    fail_closed = {
        "run-website": has_website,
        "run-semantic-verify": has_semantic_verify,
        "run_docs_hygiene": True,
        "docs-changed": True,
    }

    if event in FULL_EVENTS:
        return fail_closed
    if event not in DIFF_EVENTS or paths is None:
        return fail_closed

    normalized = [_normalize_path(path) for path in paths]
    if any(not _is_valid_rel_path(path) for path in normalized):
        return fail_closed

    website_touched = any(path.startswith("website/") or path in META_PATHS for path in normalized)
    semantic_touched = any(
        path.startswith(("tools/doc-semantic-verify/", "website/docs/")) or path in META_PATHS for path in normalized
    )
    docs_hygiene_touched = any(_is_docs_hygiene_path(path) for path in normalized)

    if event == "push":
        return {
            "run-website": has_website,
            "run-semantic-verify": has_semantic_verify,
            "run_docs_hygiene": docs_hygiene_touched,
            "docs-changed": docs_hygiene_touched or has_website or has_semantic_verify,
        }

    return {
        "run-website": website_touched and has_website,
        "run-semantic-verify": semantic_touched and has_semantic_verify,
        "run_docs_hygiene": docs_hygiene_touched,
        "docs-changed": docs_hygiene_touched,
    }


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
        print(f"warning: git diff failed ({error}); failing closed for docs CI", file=sys.stderr)
        return None
    return [entry for entry in proc.stdout.split("\0") if entry]


def format_github_output(selection: dict[str, bool]) -> str:
    """Format selection as GitHub Actions GITHUB_OUTPUT key=value lines."""
    return "".join(f"{key}={'true' if selection[key] else 'false'}\n" for key in OUTPUT_KEYS)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python3 scripts/detect_docs_ci_changes.py", description=__doc__.splitlines()[0], allow_abbrev=False
    )
    parser.add_argument(
        "--event",
        default=os.environ.get("GITHUB_EVENT_NAME", ""),
        help="GitHub event name (pull_request, merge_group, push, workflow_dispatch)",
    )
    parser.add_argument("--base", default="", help="Base commit SHA or ref for git diff")
    parser.add_argument("--head", default="HEAD", help="Head commit SHA or ref for git diff")
    parser.add_argument(
        "--files", nargs="*", default=None, help="Explicit changed file paths instead of running git diff"
    )
    parser.add_argument("--repo-root", type=Path, default=ROOT, help="Repository root for git diff and target lookup")
    parser.add_argument(
        "--github-output",
        default=os.environ.get("GITHUB_OUTPUT", ""),
        help="Path to append GITHUB_OUTPUT key=value lines",
    )
    args = parser.parse_args(argv)

    paths: list[str] | None
    if args.files is not None:
        paths = args.files
    elif args.event in FULL_EVENTS:
        paths = None
    elif args.event in DIFF_EVENTS:
        paths = git_changed_files(args.base, args.head, repo_root=args.repo_root)
    else:
        paths = None

    selection = detect_docs_ci_changes(args.event, paths, repo_root=args.repo_root)
    print(json.dumps(selection, separators=(",", ":")))
    if args.github_output:
        with open(args.github_output, "a", encoding="utf-8") as handle:
            handle.write(format_github_output(selection))
    return 0


if __name__ == "__main__":
    sys.exit(main())
