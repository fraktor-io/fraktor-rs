#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Release gate for all publishable crates in the fraktor-rs workspace (stdlib-only)."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from release_gate_manifest import (
    LOCK_FILE,
    VERSION_FILE,
    GateError,
    Located,
    locate_version,
    parse,
    set_version,
    verify_lockfile_delta,
    verify_lockfile_versions,
    verify_workspace_metadata,
)

__all__ = [
    "LOCK_FILE",
    "VERSION_FILE",
    "Candidate",
    "GateError",
    "Located",
    "approved_release",
    "check_candidate",
    "check_next",
    "latest_tag",
    "locate_version",
    "parse",
    "remote_tags",
    "set_version",
    "verify_lockfile_delta",
    "verify_workspace_metadata",
]


@dataclass(frozen=True)
class Candidate:
    repository: str
    sha: str
    parent: str | None
    current: str | None
    changed_files: tuple[str, ...]
    pulls: tuple[dict, ...]
    tags: dict[str, str]
    on_main: bool
    parents: int = 1
    metadata: dict | None = None
    allow_lockfile: bool = False
    parent_lock: str | None = None
    current_lock: str | None = None


def stable_tags(names: list[str] | tuple[str, ...]) -> dict[str, tuple]:
    return {n: key for n in names if n.startswith("v") and (key := parse(n[1:])) is not None}


def latest_tag(names: list[str] | tuple[str, ...]) -> str | None:
    items = [(key, name) for name, key in stable_tags(names).items()]
    return max(items)[1] if items else None


def remote_tags(ls_remote: str) -> dict[str, str]:
    tags: dict[str, str] = {}
    for line in ls_remote.splitlines():
        if not line.strip():
            continue
        sha, ref = line.split("\t", 1)
        name = ref.removeprefix("refs/tags/")
        if name.endswith("^{}"):
            tags[name[:-3]] = sha
        else:
            tags.setdefault(name, sha)
    return tags


def merged_from(pull: dict, candidate: Candidate, branch: str) -> bool:
    head, base = pull.get("head"), pull.get("base")
    if not isinstance(head, dict) or not isinstance(base, dict):
        return False
    repo = head.get("repo")
    return (
        isinstance(repo, dict)
        and bool(pull.get("merged_at"))
        and pull.get("merge_commit_sha") == candidate.sha
        and base.get("ref") == "main"
        and head.get("ref") == branch
        and repo.get("full_name") == candidate.repository
    )


def _allowed_files(files: list[str] | tuple[str, ...], allow_lockfile: bool) -> bool:
    file_list = list(files)
    if file_list == [VERSION_FILE]:
        return True
    return bool(allow_lockfile and sorted(file_list) == [LOCK_FILE, VERSION_FILE])


def whole_pull_is_the_version(pull: dict, after: str, libraries: set[str], allow_lockfile: bool = False) -> bool:
    diff = pull.get("whole_diff")
    if not isinstance(diff, dict):
        return False
    files = diff.get("files")
    if not isinstance(files, list) or not _allowed_files(files, allow_lockfile):
        return False
    before_txt, after_txt = diff.get("before"), diff.get("after")
    if not isinstance(before_txt, str) or not isinstance(after_txt, str):
        return False
    try:
        before_ver = locate_version(before_txt).version
        ok = (
            locate_version(after_txt).version == after
            and before_ver != after
            and set_version(before_txt, after) == after_txt
        )
        if ok and LOCK_FILE in files:
            verify_lockfile_delta(diff.get("before_lock"), diff.get("after_lock"), before_ver, after, libraries)
        return ok
    except GateError:
        return False


def approved_release(candidate: Candidate, before: str, after: str) -> str:
    ver = parse(after)
    if ver is None:
        raise GateError(f"{after} is not a release version (X.Y.Z)")
    if not candidate.on_main:
        raise GateError(f"{candidate.sha} is not reachable from main")
    if candidate.parents != 1:
        raise GateError(f"{candidate.sha} has {candidate.parents} parents; squash only")
    if not _allowed_files(candidate.changed_files, candidate.allow_lockfile):
        raise GateError(f"commit must change only {VERSION_FILE}")
    if candidate.parent is None or set_version(candidate.parent, after) != candidate.current:
        raise GateError(f"commit must change only the version in {VERSION_FILE}")
    if candidate.metadata is None:
        raise GateError("workspace metadata is required to approve a release")
    libraries = set(verify_workspace_metadata(candidate.metadata, after))
    if LOCK_FILE in candidate.changed_files:
        verify_lockfile_delta(candidate.parent_lock, candidate.current_lock, before, after, libraries)
    if candidate.current_lock is not None:
        verify_lockfile_versions(candidate.current_lock, after, libraries)
    before_key = parse(before, release_only=False)
    if before_key is None or ver <= before_key:
        raise GateError(f"{after} must be greater than previous version {before}")
    branch = f"release/v{after}"
    if not candidate.pulls:
        raise GateError(f"no pull request is associated with {candidate.sha}")
    merged = [p for p in candidate.pulls if merged_from(p, candidate, branch)]
    if len(merged) != 1:
        raise GateError(f"{candidate.sha} is not a squash merge of {branch} into main")
    if not whole_pull_is_the_version(merged[0], after, libraries, candidate.allow_lockfile):
        raise GateError(f"PR #{merged[0].get('number')} diff must change only version")
    tag = f"v{after}"
    newest = latest_tag([n for n in candidate.tags if n != tag])
    if newest is not None and (nk := parse(newest[1:])) is not None and ver <= nk:
        raise GateError(f"{after} must be greater than latest tag {newest}")
    return tag


def check_candidate(
    mode: str, candidate: Candidate, requested_tag: str | None = None, metadata_loader: Callable[[], dict] | None = None
) -> str | None:
    if candidate.parent is None:
        if mode == "tag":
            print(f"no release: parent has no {VERSION_FILE}", file=sys.stderr)
            return None
        raise GateError(f"parent of {candidate.sha} has no {VERSION_FILE}")
    if candidate.current is None:
        raise GateError(f"{candidate.sha} has no {VERSION_FILE}")
    after = locate_version(candidate.current).version
    if mode == "tag" and parse(after) is None:
        print(f"no release: {after} is not a release version", file=sys.stderr)
        return None
    before = locate_version(candidate.parent).version
    if mode == "tag" and before == after:
        print(f"no release: version unchanged ({after})", file=sys.stderr)
        return None
    tag = f"v{after}"
    remote = candidate.tags.get(tag)
    if mode == "tag" and remote == candidate.sha:
        print(f"no release: tag {tag} already points at {candidate.sha}", file=sys.stderr)
        return None
    if candidate.metadata is None and metadata_loader is not None:
        candidate = Candidate(**{**candidate.__dict__, "metadata": metadata_loader()})
    approved_release(candidate, before, after)
    if mode in ("release", "publish"):
        if requested_tag != tag:
            raise GateError(f"tag {requested_tag} does not match version {after}")
        if remote != candidate.sha:
            raise GateError(f"tag {tag} does not point at {candidate.sha} on remote")
        return tag
    if remote is None:
        return tag
    raise GateError(f"tag {tag} already exists on another commit {remote}")


def check_next(text: str, version: str) -> str:
    next_key = parse(version)
    if next_key is None:
        raise GateError(f"{version!r} is not a release version (X.Y.Z)")
    current = locate_version(text).version
    cur_key = parse(current, release_only=False)
    if cur_key is None or next_key <= cur_key:
        raise GateError(f"{version} must be greater than {current} in {VERSION_FILE}")
    return version


def read_file(path: str) -> str:
    try:
        with open(path, "rb") as handle:
            return handle.read().decode("utf-8")
    except (OSError, UnicodeDecodeError) as err:
        raise GateError(f"could not read {path}: {err}") from err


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


def _cmd_set_version(args: argparse.Namespace) -> None:
    target = Path(args.file)
    data = set_version(read_file(args.file), args.version).encode("utf-8")
    fd, tmp = tempfile.mkstemp(dir=str(target.parent), prefix=".cargo-toml-")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
        os.replace(tmp, target)
    except Exception:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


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


def _cmd_select_push(args: argparse.Namespace) -> None:
    """Find the single version transition on the pushed first-parent chain."""
    def git(*argv: str) -> str:
        result = subprocess.run(["git", *argv], capture_output=True, text=True)
        if result.returncode:
            raise GateError(f"cannot inspect push history: {result.stderr.strip()}")
        return result.stdout

    before, after = args.before, args.after
    if not all(re.fullmatch(r"[0-9a-f]{40}", oid) and oid != "0" * 40 for oid in (before, after)):
        raise GateError("push requires two existing commit IDs")
    if git("rev-parse", "HEAD").strip() != after:
        raise GateError("checkout does not match the push tip")
    commits = git("rev-list", "--first-parent", "--reverse", f"{before}..{after}").splitlines()
    if not commits or git("rev-parse", f"{commits[0]}^").strip() != before:
        raise GateError("push is not a first-parent advance")

    previous = locate_version(git("show", f"{before}:{VERSION_FILE}")).version
    selected = None
    for sha in commits:
        version = locate_version(git("show", f"{sha}:{VERSION_FILE}")).version
        if version == previous:
            continue
        if selected is not None:
            raise GateError("multiple version changes in one push")
        selected, previous = sha, version
    if selected:
        print(selected)


def _cmd_check(args: argparse.Namespace) -> None:
    def opt(path: str | None) -> str | None:
        return read_file(path) if path and os.path.exists(path) else None

    cand = Candidate(
        repository=args.repository,
        sha=args.sha,
        parent=opt(args.parent_version),
        current=opt(args.version_file),
        changed_files=tuple(x for x in read_file(args.changed_files).splitlines() if x),
        pulls=tuple(json.loads(read_file(args.pulls))),
        tags=remote_tags(read_file(args.remote_tags)),
        on_main=args.on_main == "true",
        parents=int(read_file(args.parents)),
        metadata=load_cargo_metadata(args.metadata) if args.metadata else None,
        allow_lockfile=args.allow_cargo_lock,
        parent_lock=opt(args.parent_lock),
        current_lock=opt(args.lock_file),
    )
    tag = check_candidate(args.mode, cand, args.tag, lambda: load_verified_checkout_metadata(args.sha))
    if tag:
        print(tag)


COMMANDS = {
    "select-push": _cmd_select_push,
    "latest-tag": lambda _a: print(t) if (t := latest_tag([x.strip() for x in sys.stdin])) else None,
    "read-version": lambda a: print(locate_version(read_file(a.file)).version),
    "set-version": _cmd_set_version,
    "check-next": lambda a: check_next(read_file(a.file), a.version),
    "verify-workspace": lambda a: print(
        f"verified {len(verify_workspace_metadata(load_cargo_metadata(a.metadata, a.manifest_path), a.version))} "
        f"library crates at version {a.version}"
    ),
    "check": _cmd_check,
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="release-gate.py")
    sub = parser.add_subparsers(dest="command", required=True)
    push = sub.add_parser("select-push")
    push.add_argument("--before", required=True)
    push.add_argument("--after", required=True)
    sub.add_parser("latest-tag")
    for name in ("read-version", "set-version", "check-next"):
        p = sub.add_parser(name)
        if name != "read-version":
            p.add_argument("version")
        p.add_argument("--file", default=VERSION_FILE)
    vw = sub.add_parser("verify-workspace")
    vw.add_argument("--version", required=True)
    vw.add_argument("--metadata")
    vw.add_argument("--manifest-path", default=VERSION_FILE)
    gate = sub.add_parser("check")
    gate.add_argument("--mode", choices=("tag", "release", "publish"), required=True)
    gate.add_argument("--tag")
    for flag in (
        "repository",
        "sha",
        "parents",
        "parent-version",
        "version-file",
        "changed-files",
        "pulls",
        "remote-tags",
    ):
        gate.add_argument(f"--{flag}", required=True)
    gate.add_argument("--on-main", choices=("true", "false"), required=True)
    gate.add_argument("--metadata")
    gate.add_argument("--allow-cargo-lock", action="store_true")
    gate.add_argument("--parent-lock")
    gate.add_argument("--lock-file", default=LOCK_FILE)
    return parser


def main(argv: list[str]) -> int:
    args = build_parser().parse_args(argv[1:])
    try:
        COMMANDS[args.command](args)
    except GateError as err:
        print(f"::error::{err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
