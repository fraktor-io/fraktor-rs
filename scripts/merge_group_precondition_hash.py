#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Deterministic input-tree hashing for Quint/Lean merge_group preconditions (#2718)."""

from __future__ import annotations

import hashlib
import io
import json
import posixpath
import re
import subprocess
import sys
import zipfile
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from merge_group_precondition_lean import load_lean_dynamic_patterns

SCHEMA_VERSION = 1
WORKFLOW_KINDS = ("quint", "lean", "main-pr-ci", "docs-ci")
WORKFLOW_FILES = {
    "quint": ".github/workflows/quint-verify.yml",
    "lean": ".github/workflows/lean-verify.yml",
    "main-pr-ci": ".github/workflows/main-pr-ci.yml",
    "docs-ci": ".github/workflows/docs-ci.yml",
}
ARTIFACT_PREFIXES = {
    "quint": "quint-verify-precondition",
    "lean": "lean-verify-precondition",
    "main-pr-ci": "main-pr-ci-precondition",
    "docs-ci": "docs-ci-precondition",
}
PRECONDITION_SCRIPTS = ("scripts/check_merge_group_precondition.py", "scripts/merge_group_precondition_hash.py")
DOCS_CI_EXACT_INPUTS = frozenset(
    (
        "scripts/check_public_hygiene.py",
        "scripts/public-hygiene-baseline.json",
        "scripts/detect_docs_ci_changes.py",
        ".github/workflows/docs-ci.yml",
        *PRECONDITION_SCRIPTS,
    )
)


class PreconditionError(RuntimeError):
    """Fail-closed error raised when precondition computation or verification cannot succeed."""


@dataclass(frozen=True)
class TreeSnapshot:
    """Deterministic hash and path-to-blob-sha mapping for a workflow's input set."""

    kind: str
    ref: str
    input_tree_hash: str
    files: dict[str, str]

    def hash_desc(self) -> str:
        if self.kind == "main-pr-ci":
            return f"tree_hash={self.input_tree_hash}"
        return f"input_tree_hash={self.input_tree_hash} ({len(self.files)} files)"


def run_git_bytes(root: Path, *args: str) -> bytes:
    proc = subprocess.run(["git", "-C", str(root), *args], capture_output=True, check=False)
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        raise PreconditionError(f"git {' '.join(args)} failed: {err}")
    return proc.stdout


def verify_merge_group_parents(root: Path, ref: str, base_sha: str, head_sha: str, kind: str = "main-pr-ci") -> None:
    """Verify local checkout SHA and first-parent ancestry for merge_group."""
    if not base_sha or not head_sha:
        raise PreconditionError(f"merge_group_base_sha and merge_group_head_sha are required for {kind}")
    checkout_sha = run_git_bytes(root, "rev-parse", "--verify", f"{ref}^{{commit}}").decode("ascii").strip()
    if checkout_sha != head_sha:
        raise PreconditionError(f"checkout commit {checkout_sha} != merge_group head_sha {head_sha}")
    first_parents = run_git_bytes(root, "rev-list", "--first-parent", "--skip=1", head_sha).decode("ascii").splitlines()
    if base_sha not in first_parents:
        raise PreconditionError(f"merge_group base_sha {base_sha} is not on the first-parent chain of {head_sha}")


def list_tree_entries_with_modes(root: Path, ref: str = "HEAD") -> dict[str, tuple[str, str]]:
    """Return {posix_path: (git_mode, object_sha)} for all entries in `git ls-tree -r -z <ref>`."""
    raw = run_git_bytes(root, "ls-tree", "-r", "-z", ref)
    entries: dict[str, tuple[str, str]] = {}
    for record in raw.split(b"\x00"):
        if not record:
            continue
        meta, sep, path_bytes = record.partition(b"\t")
        if not sep:
            raise PreconditionError(f"malformed git ls-tree record: {record!r}")
        parts = meta.decode("ascii").split()
        if len(parts) != 3:
            raise PreconditionError(f"malformed git ls-tree metadata: {meta!r}")
        entries[path_bytes.decode("utf-8")] = (parts[0], parts[2])
    if not entries:
        raise PreconditionError(f"git ls-tree returned no entries for {ref}")
    return entries


def list_tree_entries(root: Path, ref: str = "HEAD") -> dict[str, str]:
    """Return {posix_path: object_sha} for all entries in `git ls-tree -r -z <ref>`."""
    return {path: sha for path, (_, sha) in list_tree_entries_with_modes(root, ref).items()}


def _match_path_or_glob(path: str, pattern: str) -> bool:
    if any(ch in pattern for ch in "*?["):
        return fnmatchcase(path, pattern)
    return path == pattern or path.startswith(f"{pattern}/")


def _is_quint_input(path: str) -> bool:
    return (
        path.endswith(".qnt")
        or path == "quint-verify.json"
        or path.startswith("quint-verify/")
        or fnmatchcase(path, "scripts/quint_*.py")
        or path == "scripts/mbt_registry.py"
        or path in PRECONDITION_SCRIPTS
        or path == ".github/workflows/quint-verify.yml"
    )


def _is_lean_static_input(path: str) -> bool:
    return (
        path.startswith("tools/lean/")
        or path in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml")
        or fnmatchcase(path, "scripts/lean_*")
        or path in PRECONDITION_SCRIPTS
        or path in ("scripts/merge_group_precondition_lean.py", ".github/workflows/lean-verify.yml")
    )


def _is_docs_ci_input(path: str) -> bool:
    return (
        path.startswith(("docs/", "website/", "tools/doc-semantic-verify/"))
        or path.endswith(".md")
        or path in DOCS_CI_EXACT_INPUTS
    )


def _is_closed_docs_ci_symlink(
    root: Path, path: str, tree: dict[str, str], selected: dict[str, str], modes: dict[str, str]
) -> bool:
    """Allow a docs-ci symlink only outside website/semantic-verify when targeting a non-symlink in `selected`."""
    if path.startswith(("website/", "tools/doc-semantic-verify/")):
        return False
    try:
        raw_target = run_git_bytes(root, "cat-file", "blob", tree[path]).decode("utf-8").strip()
    except (PreconditionError, UnicodeDecodeError):
        return False
    if not raw_target or raw_target.startswith("/"):
        return False
    parent = posixpath.dirname(path)
    resolved = posixpath.normpath(posixpath.join(parent, raw_target) if parent else raw_target)
    return (
        bool(resolved)
        and resolved != ".."
        and not resolved.startswith(("../", "/"))
        and resolved in selected
        and modes.get(resolved) != "120000"
    )


def select_input_files(
    root: Path, kind: str, tree: dict[str, str], modes: dict[str, str] | None = None
) -> dict[str, str]:
    """Select the closed input file set for `kind` from `tree`, rejecting unsafe symlinks (mode 120000)."""
    if kind == "quint":
        selected = {path: sha for path, sha in tree.items() if _is_quint_input(path)}
    elif kind == "lean":
        dynamic_patterns = load_lean_dynamic_patterns(root, tree, run_git_bytes, PreconditionError)
        selected = {
            path: sha
            for path, sha in tree.items()
            if _is_lean_static_input(path) or any(_match_path_or_glob(path, pat) for pat in dynamic_patterns)
        }
    elif kind == "docs-ci":
        selected = {path: sha for path, sha in tree.items() if _is_docs_ci_input(path)}
    else:
        raise PreconditionError(f"unsupported workflow_kind: {kind!r}")
    if not selected:
        raise PreconditionError(f"input file set for {kind!r} is empty")
    if modes is not None:
        symlinks = sorted(
            path
            for path in selected
            if modes.get(path) == "120000"
            and not (kind == "docs-ci" and _is_closed_docs_ci_symlink(root, path, tree, selected, modes))
        )
        if symlinks:
            raise PreconditionError(
                f"symlink entry (mode 120000) is not allowed in {kind} precondition inputs: {', '.join(symlinks)}"
            )
    return dict(sorted(selected.items()))


def compute_tree_hash(files: dict[str, str]) -> str:
    """Compute SHA-256 over sorted `<path>\\0<blob_sha>\\n` entries."""
    if not files:
        raise PreconditionError("cannot hash an empty file set")
    hasher = hashlib.sha256()
    for path in sorted(files):
        hasher.update(path.encode("utf-8"))
        hasher.update(b"\x00")
        hasher.update(files[path].encode("ascii"))
        hasher.update(b"\n")
    return hasher.hexdigest()


def snapshot_inputs(root: Path, kind: str, ref: str = "HEAD") -> TreeSnapshot:
    """Compute the deterministic TreeSnapshot for `kind` at `ref`."""
    if kind == "main-pr-ci":
        tree_hash = run_git_bytes(root, "rev-parse", "--verify", f"{ref}^{{tree}}").decode("ascii").strip()
        if not HEX_TREE_RE.match(tree_hash):
            raise PreconditionError(f"invalid git tree hash for {ref}: {tree_hash!r}")
        return TreeSnapshot(kind=kind, ref=ref, input_tree_hash=tree_hash, files={})
    entries = list_tree_entries_with_modes(root, ref)
    tree = {path: sha for path, (_, sha) in entries.items()}
    modes = {path: mode for path, (mode, _) in entries.items()}
    selected = select_input_files(root, kind, tree, modes=modes)
    return TreeSnapshot(kind=kind, ref=ref, input_tree_hash=compute_tree_hash(selected), files=selected)


def artifact_name(kind: str, pr_number: int, pr_head_sha: str) -> str:
    """Canonical GitHub Actions artifact name for a PR precondition record."""
    return f"{ARTIFACT_PREFIXES[kind]}-pr-{pr_number}-{pr_head_sha}"


def build_record(snapshot: TreeSnapshot, repo: str, pr_number: int, pr_head_sha: str) -> dict[str, Any]:
    """Build the precondition JSON record uploaded on pull_request success."""
    if not repo or "/" not in repo:
        raise PreconditionError(f"invalid repo: {repo!r}")
    if pr_number <= 0:
        raise PreconditionError(f"invalid pr_number: {pr_number!r}")
    if not pr_head_sha:
        raise PreconditionError("pr_head_sha must be non-empty")
    return {
        "schema_version": SCHEMA_VERSION,
        "workflow_kind": snapshot.kind,
        "repo": repo,
        "pr_number": pr_number,
        "pr_head_sha": pr_head_sha,
        "input_tree_hash": snapshot.input_tree_hash,
        "verified": True,
        "file_count": len(snapshot.files),
        "files": snapshot.files,
    }


def diff_file_maps(expected: dict[str, str], actual: dict[str, str]) -> dict[str, list[str]]:
    """Return added/removed/modified paths between an artifact's files and current merge_group files."""
    expected_keys = set(expected)
    actual_keys = set(actual)
    return {
        "added": sorted(actual_keys - expected_keys),
        "removed": sorted(expected_keys - actual_keys),
        "modified": sorted(path for path in (expected_keys & actual_keys) if expected[path] != actual[path]),
    }


HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
HEX_TREE_RE = re.compile(r"^[0-9a-f]{40}([0-9a-f]{24})?$")


def validate_artifact_record(payload: Any, *, kind: str, repo: str, pr_number: int, pr_head_sha: str) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise PreconditionError("precondition artifact JSON must be an object")
    checks = (
        ("schema_version", SCHEMA_VERSION),
        ("workflow_kind", kind),
        ("repo", repo),
        ("pr_number", pr_number),
        ("pr_head_sha", pr_head_sha),
        ("verified", True),
    )
    for key, expected in checks:
        if payload.get(key) != expected:
            raise PreconditionError(f"{key} mismatch: {payload.get(key)!r} != {expected!r}")
    tree_hash = payload.get("input_tree_hash")
    hash_re = HEX_TREE_RE if kind == "main-pr-ci" else HEX64_RE
    if not isinstance(tree_hash, str) or not hash_re.match(tree_hash):
        raise PreconditionError(f"invalid input_tree_hash: {tree_hash!r}")
    return payload


def extract_json_from_zip(raw_zip: bytes) -> Any:
    try:
        with zipfile.ZipFile(io.BytesIO(raw_zip)) as zf:
            names = [name for name in zf.namelist() if not name.endswith("/")]
            if len(names) != 1 or not names[0].endswith(".json"):
                raise PreconditionError(f"artifact archive must contain exactly one .json file, found {names!r}")
            raw_json = zf.read(names[0])
    except zipfile.BadZipFile as exc:
        raise PreconditionError(f"corrupt artifact zip: {exc}") from exc
    try:
        return json.loads(raw_json.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PreconditionError(f"corrupt precondition JSON in artifact: {exc}") from exc
