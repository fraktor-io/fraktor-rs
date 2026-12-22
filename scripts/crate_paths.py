#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Resolve workspace crate directories and normalize crate paths to package names (#2184)."""

from __future__ import annotations

import sys
import tomllib
from collections.abc import Callable, Iterable


def normalize_rel_path(raw: str) -> str:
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
        rel_dir = normalize_rel_path(raw_member).rstrip("/")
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
    normalized = normalize_rel_path(path)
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


def resolve_crates(
    read_file: Callable[[str], str | None], crate_map: dict[str, str] | None, action: str
) -> tuple[dict[str, str] | None, bool]:
    """Return `(crate_map, True)` or warn to stderr and return `(None, False)`."""
    if crate_map is not None:
        return crate_map, True
    loaded, reason = load_workspace_crates(read_file)
    if loaded is None:
        print(f"warning: {reason}; {action}", file=sys.stderr)
        return None, False
    return loaded, True


def resolve_crates_for_paths(
    paths: Iterable[str] | None, read_file: Callable[[str], str | None], crate_map: dict[str, str] | None, action: str
) -> tuple[dict[str, str] | None, bool]:
    """Resolve workspace crates only when `paths` contains a `crates/` entry."""
    if not paths or not any(normalize_rel_path(path).startswith("crates/") for path in paths):
        return crate_map, True
    return resolve_crates(read_file, crate_map, action)
