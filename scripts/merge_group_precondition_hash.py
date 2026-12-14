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
import tomllib
import zipfile
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

SCHEMA_VERSION = 1
WORKFLOW_KINDS = ("quint", "lean", "main-pr-ci")
WORKFLOW_FILES = {
    "quint": ".github/workflows/quint-verify.yml",
    "lean": ".github/workflows/lean-verify.yml",
    "main-pr-ci": ".github/workflows/main-pr-ci.yml",
}
ARTIFACT_PREFIXES = {
    "quint": "quint-verify-precondition",
    "lean": "lean-verify-precondition",
    "main-pr-ci": "main-pr-ci-precondition",
}
PRECONDITION_SCRIPTS = ("scripts/check_merge_group_precondition.py", "scripts/merge_group_precondition_hash.py")
LEAN_TARGET_KEYS = frozenset(
    {
        "name",
        "rust_paths",
        "lean_paths",
        "axioms_file",
        "depends_on",
        "extract",
        "src_dir",
        "roots",
        "default_target",
        "crate",
        "crate_dir",
    }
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


def verify_merge_group_parents(root: Path, ref: str, base_sha: str, head_sha: str) -> None:
    """Verify local checkout SHA and first-parent ancestry for main-pr-ci merge_group."""
    if not base_sha or not head_sha:
        raise PreconditionError("merge_group_base_sha and merge_group_head_sha are required for main-pr-ci")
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


def _normalize_rel_path(raw: str, source: str) -> str:
    cleaned = raw.strip().lstrip("./").rstrip("/")
    if not cleaned or cleaned.startswith("/") or ".." in cleaned.split("/"):
        raise PreconditionError(f"{source}: invalid relative path {raw!r}")
    return posixpath.normpath(cleaned)


def _match_path_or_glob(path: str, pattern: str) -> bool:
    if any(ch in pattern for ch in "*?["):
        return fnmatchcase(path, pattern)
    return path == pattern or path.startswith(f"{pattern}/")


def _extract_lean_target_patterns(target: Any, source: str) -> list[str]:
    if not isinstance(target, dict):
        raise PreconditionError(f"{source}: target entry must be a JSON object")
    unknown = sorted(set(target) - LEAN_TARGET_KEYS)
    if unknown:
        raise PreconditionError(f"{source}: unknown target keys {unknown}")
    patterns: list[str] = []
    for list_key in ("rust_paths", "lean_paths"):
        if list_key in target:
            val = target[list_key]
            if not isinstance(val, list) or not all(isinstance(item, str) and item.strip() for item in val):
                raise PreconditionError(f"{source}: {list_key} must be a list of non-empty strings")
            patterns.extend(_normalize_rel_path(item, source) for item in val)
    for dir_key in ("crate_dir", "crate"):
        if target.get(dir_key) is not None:
            val = target[dir_key]
            if not isinstance(val, str) or not val.strip():
                raise PreconditionError(f"{source}: {dir_key} must be a non-empty string")
            patterns.append(_normalize_rel_path(val, source))
    ext = target.get("extract")
    if ext is not None:
        if not isinstance(ext, dict):
            raise PreconditionError(f"{source}: extract must be an object or null")
        for dir_key in ("crate_dir", "crate"):
            if ext.get(dir_key) is not None:
                val = ext[dir_key]
                if not isinstance(val, str) or not val.strip():
                    raise PreconditionError(f"{source}: extract.{dir_key} must be a non-empty string")
                patterns.append(_normalize_rel_path(val, source))
    return patterns


def _workspace_dep_paths(root: Path, tree: dict[str, str]) -> dict[str, str]:
    """Read `[workspace.dependencies]` local `path` entries from root `Cargo.toml` in `tree`."""
    if "Cargo.toml" not in tree:
        return {}
    blob = run_git_bytes(root, "cat-file", "blob", tree["Cargo.toml"])
    try:
        data = tomllib.loads(blob.decode("utf-8"))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise PreconditionError(f"Cargo.toml: failed to parse TOML: {exc}") from exc
    ws_deps = (data.get("workspace") or {}).get("dependencies")
    if not isinstance(ws_deps, dict):
        return {}
    mapping: dict[str, str] = {}
    for dep_name, spec in ws_deps.items():
        if isinstance(spec, dict) and isinstance(spec.get("path"), str) and spec["path"].strip():
            mapping[dep_name] = _normalize_rel_path(spec["path"], f"Cargo.toml[workspace.dependencies.{dep_name}]")
    return mapping


def _find_owning_crate_dir(pattern: str, tree: dict[str, str]) -> str | None:
    """Walk up from a pattern's static directory prefix to find the nearest Cargo.toml in `tree`."""
    parts = [p for p in pattern.split("/") if p and not any(ch in p for ch in "*?[")]
    for end in range(len(parts), 0, -1):
        candidate = "/".join(parts[:end])
        if f"{candidate}/Cargo.toml" in tree:
            return candidate
    return None


def _iter_dep_tables(cargo_data: dict[str, Any]) -> list[dict[str, Any]]:
    tables: list[dict[str, Any]] = []
    for section in ("dependencies", "build-dependencies"):
        tbl = cargo_data.get(section)
        if isinstance(tbl, dict):
            tables.append(tbl)
    targets = cargo_data.get("target")
    if isinstance(targets, dict):
        for target_cfg in targets.values():
            if not isinstance(target_cfg, dict):
                continue
            for section in ("dependencies", "build-dependencies"):
                tbl = target_cfg.get(section)
                if isinstance(tbl, dict):
                    tables.append(tbl)
    return tables


def _expand_local_crate_deps(root: Path, tree: dict[str, str], seed_patterns: list[str]) -> list[str]:
    """Transitively expand local Cargo `path` dependencies purely from `tree` blobs."""
    ws_paths = _workspace_dep_paths(root, tree)
    queue: list[str] = []
    visited: set[str] = set()
    for pat in seed_patterns:
        crate_dir = _find_owning_crate_dir(pat, tree)
        if crate_dir and crate_dir not in visited:
            visited.add(crate_dir)
            queue.append(crate_dir)

    while queue:
        crate_dir = queue.pop(0)
        manifest = f"{crate_dir}/Cargo.toml"
        if manifest not in tree:
            continue
        blob = run_git_bytes(root, "cat-file", "blob", tree[manifest])
        try:
            cargo_data = tomllib.loads(blob.decode("utf-8"))
        except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
            raise PreconditionError(f"{manifest}: failed to parse TOML: {exc}") from exc
        for table in _iter_dep_tables(cargo_data):
            for dep_name, spec in table.items():
                if not isinstance(spec, dict):
                    continue
                dep_dir: str | None = None
                if isinstance(spec.get("path"), str) and spec["path"].strip():
                    joined = posixpath.normpath(posixpath.join(crate_dir, spec["path"].strip()))
                    dep_dir = _normalize_rel_path(joined, f"{manifest}[{dep_name}]")
                elif spec.get("workspace") is True:
                    lookup = spec.get("package") if isinstance(spec.get("package"), str) else dep_name
                    dep_dir = ws_paths.get(lookup)
                if dep_dir and dep_dir not in visited:
                    visited.add(dep_dir)
                    queue.append(dep_dir)
    return sorted(visited)


def _load_lean_dynamic_patterns(root: Path, tree: dict[str, str]) -> list[str]:
    prefix = "tools/lean/targets/"
    target_paths = sorted(
        path
        for path in tree
        if path == "tools/lean/targets.json"
        or (path.startswith(prefix) and path.endswith(".json") and "/" not in path[len(prefix) :])
    )
    if not target_paths:
        raise PreconditionError("no tools/lean/targets/*.json or tools/lean/targets.json found in git tree")
    patterns: list[str] = []
    for path in target_paths:
        blob_bytes = run_git_bytes(root, "cat-file", "blob", tree[path])
        try:
            payload = json.loads(blob_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise PreconditionError(f"{path}: failed to parse Lean target JSON: {exc}") from exc
        if path == "tools/lean/targets.json":
            entries = (
                payload
                if isinstance(payload, list)
                else (payload.get("targets") if isinstance(payload, dict) else None)
            )
            if not isinstance(entries, list):
                raise PreconditionError(f"{path}: expected JSON array or object with 'targets' array")
            for idx, entry in enumerate(entries):
                patterns.extend(_extract_lean_target_patterns(entry, f"{path}[{idx}]"))
        else:
            patterns.extend(_extract_lean_target_patterns(payload, path))
    transitive_crates = _expand_local_crate_deps(root, tree, patterns)
    return sorted(set(patterns) | set(transitive_crates))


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
        or path == ".github/workflows/lean-verify.yml"
    )


def select_input_files(
    root: Path, kind: str, tree: dict[str, str], modes: dict[str, str] | None = None
) -> dict[str, str]:
    """Select the closed input file set for `kind` from `tree`, rejecting symlinks (mode 120000)."""
    if kind == "quint":
        selected = {path: sha for path, sha in tree.items() if _is_quint_input(path)}
    elif kind == "lean":
        dynamic_patterns = _load_lean_dynamic_patterns(root, tree)
        selected = {
            path: sha
            for path, sha in tree.items()
            if _is_lean_static_input(path) or any(_match_path_or_glob(path, pat) for pat in dynamic_patterns)
        }
    else:
        raise PreconditionError(f"unsupported workflow_kind: {kind!r}")
    if not selected:
        raise PreconditionError(f"input file set for {kind!r} is empty")
    if modes is not None:
        symlinks = sorted(path for path in selected if modes.get(path) == "120000")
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
