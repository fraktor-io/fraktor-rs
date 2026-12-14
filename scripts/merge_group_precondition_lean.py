#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Lean dynamic target parsing and local Cargo path-dependency expansion for merge_group preconditions (#2718)."""

from __future__ import annotations

import json
import posixpath
import tomllib
from collections.abc import Callable
from pathlib import Path
from typing import Any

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


def _normalize_rel_path(raw: str, source: str, error_cls: type[RuntimeError]) -> str:
    cleaned = raw.strip().lstrip("./").rstrip("/")
    if not cleaned or cleaned.startswith("/") or ".." in cleaned.split("/"):
        raise error_cls(f"{source}: invalid relative path {raw!r}")
    return posixpath.normpath(cleaned)


def _extract_dir_keys(obj: dict[str, Any], prefix: str, source: str, error_cls: type[RuntimeError]) -> list[str]:
    out: list[str] = []
    for dir_key in ("crate_dir", "crate"):
        if obj.get(dir_key) is not None:
            val = obj[dir_key]
            if not isinstance(val, str) or not val.strip():
                raise error_cls(f"{source}: {prefix}{dir_key} must be a non-empty string")
            out.append(_normalize_rel_path(val, source, error_cls))
    return out


def _extract_lean_target_patterns(target: Any, source: str, error_cls: type[RuntimeError]) -> list[str]:
    if not isinstance(target, dict):
        raise error_cls(f"{source}: target entry must be a JSON object")
    unknown = sorted(set(target) - LEAN_TARGET_KEYS)
    if unknown:
        raise error_cls(f"{source}: unknown target keys {unknown}")
    patterns: list[str] = []
    for list_key in ("rust_paths", "lean_paths"):
        if list_key in target:
            val = target[list_key]
            if not isinstance(val, list) or not all(isinstance(item, str) and item.strip() for item in val):
                raise error_cls(f"{source}: {list_key} must be a list of non-empty strings")
            patterns.extend(_normalize_rel_path(item, source, error_cls) for item in val)
    patterns.extend(_extract_dir_keys(target, "", source, error_cls))
    ext = target.get("extract")
    if ext is not None:
        if not isinstance(ext, dict):
            raise error_cls(f"{source}: extract must be an object or null")
        patterns.extend(_extract_dir_keys(ext, "extract.", source, error_cls))
    return patterns


def _workspace_dep_paths(
    root: Path, tree: dict[str, str], run_git: Callable[..., bytes], error_cls: type[RuntimeError]
) -> dict[str, str]:
    """Read `[workspace.dependencies]` local `path` entries from root `Cargo.toml` in `tree`."""
    if "Cargo.toml" not in tree:
        return {}
    blob = run_git(root, "cat-file", "blob", tree["Cargo.toml"])
    try:
        data = tomllib.loads(blob.decode("utf-8"))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise error_cls(f"Cargo.toml: failed to parse TOML: {exc}") from exc
    ws_deps = (data.get("workspace") or {}).get("dependencies")
    if not isinstance(ws_deps, dict):
        return {}
    mapping: dict[str, str] = {}
    for dep_name, spec in ws_deps.items():
        if isinstance(spec, dict) and isinstance(spec.get("path"), str) and spec["path"].strip():
            mapping[dep_name] = _normalize_rel_path(
                spec["path"], f"Cargo.toml[workspace.dependencies.{dep_name}]", error_cls
            )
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


def _expand_local_crate_deps(
    root: Path,
    tree: dict[str, str],
    seed_patterns: list[str],
    run_git: Callable[..., bytes],
    error_cls: type[RuntimeError],
) -> list[str]:
    """Transitively expand local Cargo `path` dependencies purely from `tree` blobs."""
    ws_paths = _workspace_dep_paths(root, tree, run_git, error_cls)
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
        blob = run_git(root, "cat-file", "blob", tree[manifest])
        try:
            cargo_data = tomllib.loads(blob.decode("utf-8"))
        except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
            raise error_cls(f"{manifest}: failed to parse TOML: {exc}") from exc
        for table in _iter_dep_tables(cargo_data):
            for dep_name, spec in table.items():
                if not isinstance(spec, dict):
                    continue
                dep_dir: str | None = None
                if isinstance(spec.get("path"), str) and spec["path"].strip():
                    joined = posixpath.normpath(posixpath.join(crate_dir, spec["path"].strip()))
                    dep_dir = _normalize_rel_path(joined, f"{manifest}[{dep_name}]", error_cls)
                elif spec.get("workspace") is True:
                    lookup = spec.get("package") if isinstance(spec.get("package"), str) else dep_name
                    dep_dir = ws_paths.get(lookup)
                if dep_dir and dep_dir not in visited:
                    visited.add(dep_dir)
                    queue.append(dep_dir)
    return sorted(visited)


def load_lean_dynamic_patterns(
    root: Path, tree: dict[str, str], run_git: Callable[..., bytes], error_cls: type[RuntimeError]
) -> list[str]:
    """Load Lean target JSON patterns and transitive local Cargo crate directories from `tree`."""
    prefix = "tools/lean/targets/"
    target_paths = sorted(
        path
        for path in tree
        if path == "tools/lean/targets.json"
        or (path.startswith(prefix) and path.endswith(".json") and "/" not in path[len(prefix) :])
    )
    if not target_paths:
        raise error_cls("no tools/lean/targets/*.json or tools/lean/targets.json found in git tree")
    patterns: list[str] = []
    for path in target_paths:
        blob_bytes = run_git(root, "cat-file", "blob", tree[path])
        try:
            payload = json.loads(blob_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise error_cls(f"{path}: failed to parse Lean target JSON: {exc}") from exc
        if path == "tools/lean/targets.json":
            entries = (
                payload
                if isinstance(payload, list)
                else (payload.get("targets") if isinstance(payload, dict) else None)
            )
            if not isinstance(entries, list):
                raise error_cls(f"{path}: expected JSON array or object with 'targets' array")
            for idx, entry in enumerate(entries):
                patterns.extend(_extract_lean_target_patterns(entry, f"{path}[{idx}]", error_cls))
        else:
            patterns.extend(_extract_lean_target_patterns(payload, path, error_cls))
    transitive_crates = _expand_local_crate_deps(root, tree, patterns, run_git, error_cls)
    return sorted(set(patterns) | set(transitive_crates))
