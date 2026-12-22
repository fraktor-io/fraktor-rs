#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Single source of truth for workspace crate locations via `cargo metadata` (#2184)."""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from pathlib import Path

EXCLUDED_SCAN_DIRS = frozenset({"target"})


class WorkspaceCratesError(RuntimeError):
    """Raised when workspace crate discovery fails or finds an unregistered crate manifest."""


@dataclass(frozen=True)
class WorkspaceCrate:
    """One workspace crate resolved from `cargo metadata --no-deps`."""

    name: str
    rel_dir: str
    manifest_path: Path
    has_lib: bool

    @property
    def is_domain(self) -> bool:
        return self.name.endswith("-domain")


def _normalize_member_dir(ws_root: Path, manifest: Path) -> str:
    manifest_dir = manifest.parent
    try:
        rel = manifest_dir.resolve().relative_to(ws_root.resolve())
    except ValueError as exc:
        raise WorkspaceCratesError(f"workspace member manifest {manifest} is outside workspace root {ws_root}") from exc
    if ".." in rel.parts:
        raise WorkspaceCratesError(f"workspace member path escapes workspace root: {rel.as_posix()}")
    return "." if not rel.parts else rel.as_posix()


def parse_workspace_crates(meta: dict, *, under_crates: bool = True) -> list[WorkspaceCrate]:
    """Parse `cargo metadata --format-version 1 --no-deps` JSON into sorted `WorkspaceCrate` entries."""
    ws_root_raw = meta.get("workspace_root")
    if not isinstance(ws_root_raw, str) or not ws_root_raw:
        raise WorkspaceCratesError("cargo metadata missing workspace_root")
    ws_root = Path(ws_root_raw)
    member_ids_raw = meta.get("workspace_members")
    if not isinstance(member_ids_raw, list) or not all(isinstance(v, str) for v in member_ids_raw):
        raise WorkspaceCratesError("cargo metadata missing workspace_members")
    member_ids = set(member_ids_raw)
    packages = meta.get("packages")
    if not isinstance(packages, list):
        raise WorkspaceCratesError("cargo metadata missing packages")

    seen_names: set[str] = set()
    seen_dirs: set[str] = set()
    crates: list[WorkspaceCrate] = []

    for pkg in packages:
        if not isinstance(pkg, dict):
            raise WorkspaceCratesError("cargo metadata package entry is not an object")
        pkg_id = pkg.get("id")
        if pkg_id not in member_ids:
            continue
        name = pkg.get("name")
        manifest_raw = pkg.get("manifest_path")
        if not isinstance(name, str) or not name:
            raise WorkspaceCratesError("cargo metadata package missing name")
        if not isinstance(manifest_raw, str) or not manifest_raw:
            raise WorkspaceCratesError(f"cargo metadata package `{name}` missing manifest_path")
        manifest_path = Path(manifest_raw).resolve()
        rel_dir = _normalize_member_dir(ws_root, manifest_path)
        if name in seen_names:
            raise WorkspaceCratesError(f"duplicate workspace package name: {name}")
        if rel_dir in seen_dirs:
            raise WorkspaceCratesError(f"duplicate workspace crate directory: {rel_dir}")
        seen_names.add(name)
        seen_dirs.add(rel_dir)
        if rel_dir == "crates":
            raise WorkspaceCratesError("workspace crate cannot live directly at crates/Cargo.toml")
        if under_crates and not rel_dir.startswith("crates/"):
            continue
        targets = pkg.get("targets") if isinstance(pkg.get("targets"), list) else ()
        has_lib = any(
            isinstance(t, dict) and isinstance(t.get("kind"), list) and any(k in ("lib", "rlib") for k in t["kind"])
            for t in targets
        )
        crates.append(WorkspaceCrate(name=name, rel_dir=rel_dir, manifest_path=manifest_path, has_lib=has_lib))

    crates.sort(key=lambda c: (c.rel_dir, c.name))
    return crates


def _verify_no_unregistered_manifests(root: Path, crates: Sequence[WorkspaceCrate]) -> None:
    crates_dir = root / "crates"
    if not crates_dir.is_dir():
        return
    known_dirs = {c.rel_dir for c in crates}
    unregistered: list[str] = []
    visited_dirs: set[Path] = {crates_dir.resolve()}
    stack = [crates_dir]
    while stack:
        current = stack.pop()
        for child in sorted(current.iterdir()):
            if child.is_dir():
                if child.name in EXCLUDED_SCAN_DIRS:
                    continue
                resolved = child.resolve()
                if resolved in visited_dirs:
                    continue
                visited_dirs.add(resolved)
                stack.append(child)
            elif child.is_file() and child.name == "Cargo.toml":
                rel_dir = current.relative_to(root).as_posix()
                if rel_dir not in known_dirs:
                    unregistered.append(child.relative_to(root).as_posix())
    if unregistered:
        unregistered.sort()
        raise WorkspaceCratesError(f"unregistered crate manifest(s) under crates/: {', '.join(unregistered)}")


def load_workspace_crates(
    root: Path, *, under_crates: bool = True, verify_unregistered: bool = True
) -> list[WorkspaceCrate]:
    """Load workspace crates from `cargo metadata --no-deps --offline`, failing closed on 0 or unregistered crates."""
    resolved_root = root.resolve()
    manifest_path = resolved_root / "Cargo.toml"
    if not manifest_path.is_file():
        raise WorkspaceCratesError(f"workspace manifest not found: {manifest_path}")
    cargo = os.environ.get("CARGO") or "cargo"
    result = subprocess.run(
        [cargo, "metadata", "--format-version", "1", "--no-deps", "--offline", "--manifest-path", str(manifest_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        detail = result.stderr.strip() or f"exit status {result.returncode}"
        raise WorkspaceCratesError(f"cargo metadata failed for {manifest_path}: {detail}")
    try:
        meta = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise WorkspaceCratesError(f"invalid cargo metadata JSON: {exc}") from exc
    if not isinstance(meta, dict):
        raise WorkspaceCratesError("cargo metadata output is not a JSON object")
    crates = parse_workspace_crates(meta, under_crates=under_crates)
    product_crates = [c for c in crates if c.rel_dir.startswith("crates/")]
    if verify_unregistered:
        _verify_no_unregistered_manifests(resolved_root, product_crates)
    if not product_crates:
        raise WorkspaceCratesError("no workspace crates found under crates/")
    return crates


def find_crate_for_path(crates: Sequence[WorkspaceCrate], rel_path: str) -> tuple[WorkspaceCrate, str] | None:
    """Resolve a repository-relative POSIX path to `(crate, remainder)` by longest `rel_dir` match."""
    normalized = rel_path.replace("\\", "/")
    if normalized.startswith("./"):
        normalized = normalized[2:]
    best: tuple[WorkspaceCrate, str] | None = None
    for crate in crates:
        prefix = f"{crate.rel_dir}/"
        if normalized.startswith(prefix):
            rest = normalized[len(prefix) :]
            if rest and (best is None or len(crate.rel_dir) > len(best[0].rel_dir)):
                best = (crate, rest)
    return best


def missing_crates(expected: Sequence[WorkspaceCrate], visited_names: Collection[str]) -> list[str]:
    """Return sorted names of expected crates that were not visited."""
    return sorted(c.name for c in expected if c.name not in visited_names)
