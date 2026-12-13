#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Git helpers and shared constants for Pekko stream inventory tools."""

from __future__ import annotations

import re
import subprocess

STREAM_MODULES = ("stream", "stream-testkit", "stream-tests", "stream-tests-tck", "stream-typed", "stream-typed-tests")

SPEC_TEST_RE = re.compile(r"(Spec|Test|Tests|Suite)\.(scala|java)$")


def git_resolve_commit(pekko_repo: str, ref: str) -> str:
    return subprocess.check_output(["git", "-C", pekko_repo, "rev-parse", f"{ref}^{{commit}}"], text=True).strip()


def git_ls_tree(pekko_repo: str, ref: str, paths: tuple[str, ...]) -> list[str]:
    out = subprocess.check_output(
        ["git", "-C", pekko_repo, "ls-tree", "-r", "--name-only", ref, "--", *paths], text=True
    )
    return [line for line in out.splitlines() if line]


def git_show_text(pekko_repo: str, ref: str, path: str) -> str:
    return subprocess.check_output(["git", "-C", pekko_repo, "show", f"{ref}:{path}"], text=True, errors="replace")
