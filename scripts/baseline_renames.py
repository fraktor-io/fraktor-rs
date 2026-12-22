# SPDX-License-Identifier: Apache-2.0
"""Recognize pure `git mv` and same-crate directory moves in path-keyed baselines (#1077, #2184).

A path-keyed baseline (`docs/design/issue-206-file-origin.tsv`,
`scripts/domain-lean-coverage-baseline.json`) that only lets entries go away
would read a moved file as one entry removed and one entry added. An added path
counts as the move of a removed path when all of these hold:

- the added path did not exist at the base, and is a file in the work tree;
- the removed path was a blob at the base, and is gone from the work tree;
- either:
  1. both hold the same blob (pure `git mv`, content unchanged), or
  2. the file moved together with its crate (`<old_dir>/Cargo.toml` at base and
     `<new_dir>/Cargo.toml` in the work tree share the same `[package].name` at
     different directories under `crates/`), keeping the exact same relative path
     within the crate (content may change, matching an in-place edit).

Each removed path backs at most one added path, so a copy cannot claim it twice.
When zero crates moved between base and the work tree, only rule (1) applies.
"""

from __future__ import annotations

import os
import subprocess
import tomllib
from collections.abc import Iterable
from pathlib import Path


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=False)


def _base_entry(repo: Path, base: str, path: str) -> tuple[str, str] | None:
    """The (type, object id) of `path` at `base`, or None when the base has no such path."""
    listed = _git(repo, "ls-tree", "-z", base, "--", path)
    if listed.returncode != 0:
        raise ValueError(f"cannot list {path} at {base}: {listed.stderr.strip()}")
    for entry in listed.stdout.split("\0"):
        meta, _, name = entry.partition("\t")
        if name == path:
            _mode, kind, oid = meta.split()
            return kind, oid
    return None


def _parse_crate_manifests(manifests: Iterable[tuple[str, str]], side: str) -> dict[str, str]:
    """Parse `(manifest_rel_path, toml_text)` pairs into `{package_name: rel_dir}`."""
    by_name: dict[str, str] = {}
    by_dir: dict[str, str] = {}
    for manifest_path, toml_text in manifests:
        if manifest_path == "crates/Cargo.toml":
            raise ValueError(f"{side} crate manifest cannot live directly at crates/Cargo.toml")
        if not (manifest_path.startswith("crates/") and manifest_path.endswith("/Cargo.toml")):
            raise ValueError(f"invalid {side} crate manifest path: {manifest_path}")
        try:
            data = tomllib.loads(toml_text)
        except tomllib.TOMLDecodeError as exc:
            raise ValueError(f"invalid {side} manifest {manifest_path}: {exc}") from exc
        pkg = data.get("package")
        name = pkg.get("name").strip() if isinstance(pkg, dict) and isinstance(pkg.get("name"), str) else ""
        if not name:
            raise ValueError(f"{side} manifest {manifest_path} missing non-empty [package].name")
        rel_dir = manifest_path[: -len("/Cargo.toml")]
        if name in by_name:
            raise ValueError(f"duplicate {side} crate package name: {name}")
        if rel_dir in by_dir:
            raise ValueError(f"duplicate {side} crate directory: {rel_dir}")
        by_name[name] = rel_dir
        by_dir[rel_dir] = name
    return by_name


def _base_crate_manifests(repo: Path, base: str) -> list[tuple[str, str]]:
    listed = _git(repo, "ls-tree", "-r", "-z", base, "--", "crates")
    if listed.returncode != 0:
        raise ValueError(f"cannot list crates at {base}: {listed.stderr.strip()}")
    manifests: list[tuple[str, str]] = []
    for entry in listed.stdout.split("\0"):
        if not entry:
            continue
        meta, _, path = entry.partition("\t")
        parts = meta.split()
        if len(parts) != 3 or parts[1] != "blob":
            continue
        if path == "crates/Cargo.toml" or path.endswith("/Cargo.toml"):
            shown = _git(repo, "show", f"{base}:{path}")
            if shown.returncode != 0:
                raise ValueError(f"cannot read {base}:{path}: {shown.stderr.strip()}")
            manifests.append((path, shown.stdout))
    return manifests


def _worktree_crate_manifests(repo: Path) -> list[tuple[str, str]]:
    listed = _git(repo, "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "crates")
    if listed.returncode != 0:
        raise ValueError(f"cannot list crates in work tree: {listed.stderr.strip()}")
    manifests: list[tuple[str, str]] = []
    seen: set[str] = set()
    for path in listed.stdout.split("\0"):
        if not path or path in seen:
            continue
        if path != "crates/Cargo.toml" and not path.endswith("/Cargo.toml"):
            continue
        full = repo / path
        if not full.is_file():
            continue
        seen.add(path)
        manifests.append((path, full.read_text(encoding="utf-8")))
    return manifests


def _reject_nested_dirs(dirs: Iterable[str], label: str) -> None:
    dir_set = set(dirs)
    for rel_dir in sorted(dir_set):
        parent = rel_dir.rpartition("/")[0]
        while parent:
            if parent in dir_set:
                raise ValueError(f"ambiguous nested {label} crate directories: {parent} and {rel_dir}")
            parent = parent.rpartition("/")[0]


def compute_crate_moves(base_crates: dict[str, str], head_crates: dict[str, str]) -> dict[str, str]:
    """Compute strict 1:1 `{new_dir: old_dir}` moves for crates keeping `[package].name`."""
    base_by_dir = {rel_dir: name for name, rel_dir in base_crates.items()}
    head_by_dir = {rel_dir: name for name, rel_dir in head_crates.items()}
    new_to_old: dict[str, str] = {}
    for name, old_dir in sorted(base_crates.items()):
        new_dir = head_crates.get(name)
        if new_dir is None or new_dir == old_dir:
            continue
        if new_dir in base_by_dir and base_by_dir[new_dir] != name:
            raise ValueError(
                f"crate move destination {new_dir} for {name} collides with base crate {base_by_dir[new_dir]}"
            )
        if old_dir in head_by_dir and head_by_dir[old_dir] != name:
            raise ValueError(f"crate move source {old_dir} for {name} is occupied by head crate {head_by_dir[old_dir]}")
        new_to_old[new_dir] = old_dir
    _reject_nested_dirs(new_to_old.keys(), "destination")
    _reject_nested_dirs(new_to_old.values(), "source")
    return new_to_old


def crate_move_map(repo: Path, base: str) -> dict[str, str]:
    """Return `{new_dir: old_dir}` for crates under `crates/` moved since `base`."""
    base_manifests = _base_crate_manifests(repo, base)
    if not base_manifests:
        return {}
    base_crates = _parse_crate_manifests(base_manifests, f"base ({base})")
    head_crates = _parse_crate_manifests(_worktree_crate_manifests(repo), "work tree")
    return compute_crate_moves(base_crates, head_crates)


def moved_crate_source(new_path: str, new_to_old_dir: dict[str, str]) -> str | None:
    """Map `new_path` inside a moved crate back to its base path on `/` boundaries."""
    for new_dir, old_dir in new_to_old_dir.items():
        prefix = f"{new_dir}/"
        if new_path.startswith(prefix):
            return f"{old_dir}/{new_path[len(prefix) :]}"
    return None


def pure_renames(repo: Path, base: str, added: Iterable[str], removed: Iterable[str]) -> dict[str, str]:
    """Map each added path that is a pure move or same-crate directory move to its removed path."""
    added_list = sorted(added)
    removed_set = set(removed)
    moves: dict[str, str] = {}
    used_old: set[str] = set()

    new_to_old_dir = crate_move_map(repo, base)
    if new_to_old_dir:
        for new in added_list:
            if not (repo / new).is_file() or _base_entry(repo, base, new) is not None:
                continue
            old = moved_crate_source(new, new_to_old_dir)
            if old is None or old not in removed_set or old in used_old or os.path.lexists(repo / old):
                continue
            entry = _base_entry(repo, base, old)
            if entry is not None and entry[0] == "blob":
                moves[new] = old
                used_old.add(old)

    sources: dict[str, list[str]] = {}
    for old in sorted(removed_set - used_old):
        if os.path.lexists(repo / old):
            continue
        entry = _base_entry(repo, base, old)
        if entry is not None and entry[0] == "blob":
            sources.setdefault(entry[1], []).append(old)
    for new in added_list:
        if new in moves or not (repo / new).is_file() or _base_entry(repo, base, new) is not None:
            continue
        hashed = _git(repo, "hash-object", "--", new)
        if hashed.returncode != 0:
            continue
        candidates = sources.get(hashed.stdout.strip())
        if candidates:
            moves[new] = candidates.pop(0)
    return moves
