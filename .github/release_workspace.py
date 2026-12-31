# SPDX-License-Identifier: Apache-2.0
"""Select the library crates of the root workspace from Cargo metadata, and read Git revisions and pushes."""

import json
import os
import re
import subprocess
import tempfile
from pathlib import Path

VERSION_FILE = "Cargo.toml"
LIBRARY_KINDS = {"lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro"}
COMMIT_ID = re.compile(r"[0-9a-f]{40}")
NO_COMMIT = ("", "0" * 40)


class GateError(Exception):
    """Fail-closed release gate error."""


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


def pushed_commits_changing(path: str, before: str, sha: str, error: type[Exception] = ValueError) -> list[str]:
    """The commits of the push `before..sha` that change `path`, oldest first, each compared with its first parent."""
    created = before in NO_COMMIT
    if not all(COMMIT_ID.fullmatch(commit) for commit in ((sha,) if created else (before, sha))):
        raise error(f"a push needs full commit ids, not {before!r} and {sha!r}")
    span = ("-1", sha) if created else (f"{before}..{sha}",)
    history = _git(error, "rev-list", "--first-parent", "--reverse", "--parents", *span).splitlines()
    commits = [line.split() for line in history]
    # Only an unbroken chain up from `before` shows every commit of the push; a rewritten branch has none.
    if not created and (not commits or commits[0][1:2] != [before]):
        raise error(f"{before} is not on the first-parent history of {sha}")
    # A root commit has no previous version, so it can never be a release.
    return [
        commit
        for commit, *parents in commits
        if parents and _git(error, "diff-tree", "--no-commit-id", "--name-only", "-r", parents[0], commit, "--", path)
    ]


def worktree_file(path: str) -> str | None:
    return Path(path).read_bytes().decode("utf-8") if Path(path).is_file() else None


def worktree_changes(error: type[Exception] = ValueError) -> tuple[str, ...]:
    status = _git(error, "status", "--porcelain", "-z", "--no-renames", "--untracked-files=all")
    return tuple(entry[3:] for entry in status.split("\0") if entry)


def read_file(path: str) -> str:
    try:
        with open(path, "rb") as handle:
            return handle.read().decode("utf-8")
    except (OSError, UnicodeDecodeError) as err:
        raise GateError(f"could not read {path}: {err}") from err


def replace_file(target: Path, text: str) -> None:
    fd, tmp = tempfile.mkstemp(dir=str(target.parent), prefix=".cargo-")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(text.encode("utf-8"))
        os.replace(tmp, target)
    except Exception:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


def load_cargo_metadata(metadata_path: str | None, manifest_path: str = VERSION_FILE) -> dict:
    if metadata_path is not None:
        raw = read_file(metadata_path)
    else:
        cmd = ["cargo", "metadata", "--no-deps", "--format-version", "1", "--manifest-path", manifest_path]
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise GateError(f"cargo metadata failed: {proc.stderr.strip()}")
        raw = proc.stdout
    try:
        return json.loads(raw)
    except ValueError as err:
        raise GateError(f"cargo metadata is not valid JSON: {err}") from err


def load_verified_checkout_metadata(expected_sha: str, manifest_path: str = VERSION_FILE) -> dict:
    if not expected_sha or expected_sha.startswith("-"):
        raise GateError(f"invalid candidate commit SHA: {expected_sha!r}")
    rel_manifest = Path(manifest_path)
    if rel_manifest.is_absolute() or ".." in rel_manifest.parts:
        raise GateError(f"manifest path must stay within checkout: {manifest_path!r}")
    verify = subprocess.run(
        ["git", "rev-parse", "--verify", "--quiet", f"{expected_sha}^{{commit}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if verify.returncode != 0 or verify.stdout.strip() != expected_sha:
        raise GateError(f"candidate --sha {expected_sha} is not a local commit; pass --metadata from candidate commit")
    with tempfile.TemporaryDirectory(prefix="fraktor-meta-") as tmp_dir:
        tmp = Path(tmp_dir)
        checkout = tmp / "checkout"
        checkout.mkdir()
        env = {**os.environ, "GIT_INDEX_FILE": str(tmp / "index")}
        read_tree = subprocess.run(
            ["git", "read-tree", f"{expected_sha}^{{tree}}"], capture_output=True, text=True, check=False, env=env
        )
        if read_tree.returncode != 0:
            raise GateError(f"git read-tree failed for {expected_sha}: {read_tree.stderr.strip()}")
        checkout_idx = subprocess.run(
            ["git", "checkout-index", "-a", f"--prefix={checkout}{os.sep}"],
            capture_output=True,
            text=True,
            check=False,
            env=env,
        )
        if checkout_idx.returncode != 0:
            raise GateError(f"git checkout-index failed for {expected_sha}: {checkout_idx.stderr.strip()}")
        return load_cargo_metadata(None, str(checkout / rel_manifest))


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
    """Use location and target kind: version and packaging checks also cover `publish = false`, and examples has a lib."""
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
