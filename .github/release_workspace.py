# SPDX-License-Identifier: Apache-2.0
"""Select all publishable crates from root workspace Cargo metadata, and read the files of a Git revision."""

import json
import subprocess
from pathlib import Path

LIBRARY_KINDS = {"lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro"}


def _git(error: type[Exception], *args: str, cwd: str | None = None) -> str:
    result = subprocess.run(["git", *args], cwd=cwd, capture_output=True, check=False)
    if result.returncode:
        raise error(f"git {args[0]} failed: {result.stderr.decode('utf-8', 'replace').strip()}")
    try:
        return result.stdout.decode("utf-8")
    except UnicodeDecodeError as err:
        raise error(f"git {args[0]} did not print UTF-8: {err}") from err


class Revision:
    """The tracked files of one commit in the repository at `root`, or at the current directory."""

    def __init__(self, rev: str, error: type[Exception] = ValueError, root: str | None = None) -> None:
        self._rev, self._error, self._root = rev, error, root
        listing = _git(error, "ls-tree", "-r", "-z", "--name-only", "--full-tree", "--end-of-options", rev, cwd=root)
        self.files = frozenset(name for name in listing.split("\0") if name)

    def read(self, path: str) -> str | None:
        return self.require(path) if path in self.files else None

    def require(self, path: str) -> str:
        return _git(self._error, "show", f"{self._rev}:{path}", cwd=self._root)


def worktree_file(path: str) -> str | None:
    return Path(path).read_bytes().decode("utf-8") if Path(path).is_file() else None


def worktree_changes(error: type[Exception] = ValueError) -> tuple[str, ...]:
    status = _git(error, "status", "--porcelain", "-z", "--no-renames", "--untracked-files=all")
    return tuple(entry[3:] for entry in status.split("\0") if entry)


def offline_metadata(root: Path) -> dict:
    result = subprocess.run(
        ["cargo", "metadata", "--offline", "--no-deps", "--format-version", "1"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode:
        raise ValueError(f"cargo metadata failed: {result.stderr.strip()}")
    return json.loads(result.stdout)


def library_packages(metadata: dict, error: type[Exception] = ValueError) -> dict[str, dict]:
    """Use location and target kind because publish is disabled until cutover and examples has a lib."""
    if not isinstance(metadata, dict) or not isinstance(metadata.get("packages"), list):
        raise error("cargo metadata must contain a 'packages' list")
    root = metadata.get("workspace_root")
    members = metadata.get("workspace_members")
    if (
        not isinstance(root, str)
        or not Path(root).is_absolute()
        or not isinstance(members, list)
        or not all(isinstance(m, str) for m in members)
    ):
        raise error("cargo metadata requires workspace_root and workspace_members")
    ids = set(members)
    if len(ids) != len(members):
        raise error("duplicate workspace member")
    seen = set()
    libraries = {}
    for pkg in metadata["packages"]:
        if not isinstance(pkg, dict) or not isinstance(pkg.get("id"), str):
            raise error("invalid package id in cargo metadata")
        if pkg["id"] not in ids:
            continue
        if pkg["id"] in seen:
            raise error(f"duplicate package id {pkg['id']!r}")
        seen.add(pkg["id"])
        name, manifest, targets = pkg.get("name"), pkg.get("manifest_path"), pkg.get("targets")
        if not isinstance(name, str) or not name or not isinstance(manifest, str) or not isinstance(targets, list):
            raise error("invalid workspace package metadata")
        path = Path(manifest)
        if not path.is_relative_to(root) or ".." in path.parts or path.name != "Cargo.toml":
            raise error(f"invalid workspace manifest path for {name}")
        if not path.is_relative_to(Path(root) / "crates"):
            continue
        if not targets or not all(
            isinstance(t, dict) and isinstance(t.get("kind"), list) and t["kind"] for t in targets
        ):
            raise error(f"invalid Cargo targets for {name}")
        if not any(kind in LIBRARY_KINDS for target in targets for kind in target["kind"]):
            continue
        if name in libraries:
            raise error(f"duplicate crate name {name!r}")
        libraries[name] = pkg
    if ids != seen:
        raise error("missing workspace member in cargo metadata")
    if not libraries:
        raise error("no workspace libraries under crates/")
    return libraries
