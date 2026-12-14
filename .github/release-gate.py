#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Release gate for the fraktor-rs 21-crate lockstep workspace (stdlib-only)."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tomllib
from dataclasses import dataclass

NUMERIC = r"0|[1-9][0-9]*"
IDENT = r"0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*"
VERSION = re.compile(rf"({NUMERIC})\.({NUMERIC})\.({NUMERIC})(?:-((?:{IDENT})(?:\.(?:{IDENT}))*))?")
VERSION_FILE = "Cargo.toml"
LOCK_FILE = "Cargo.lock"
WORKSPACE_PACKAGE_HEADER = "[workspace.package]"
WORKSPACE_DEPS_HEADER = "[workspace.dependencies]"
EXPECTED_CRATE_COUNT = 21
EXCLUDED_CRATES = frozenset({"fraktor-examples"})

VERSION_LINE = re.compile(r'version = "([^"\\]*)"')
VERSION_KEY = re.compile(r'[ \t]*(?:version(?=[ \t=.])|"version"|\'version\')')
INTERNAL_DEP_VERSION = re.compile(
    r'^(?P<prefix>fraktor-[a-z0-9-]+[ \t]*=[ \t]*\{[^}\n]*\bversion[ \t]*=[ \t]*"=?)'
    r'(?P<ver>[^"\\]+)(?P<suffix>"[^}\n]*\bpath[ \t]*=[ \t]*"crates/[^"\\]+"[^}\n]*\})$'
)


class GateError(Exception):
    """Fail-closed release gate error."""


@dataclass(frozen=True)
class Located:
    version: str
    start: int
    end: int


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


def parse(version: str | None, release_only: bool = True) -> tuple | None:
    """Return a semver sort key, or None if invalid or disallowed prerelease."""
    match = VERSION.fullmatch(version or "")
    if not match or (release_only and match.group(4)):
        return None
    core = tuple(int(part) for part in match.groups()[:3])
    if match.group(4) is None:
        return (*core, 1, ())
    ids = tuple((0, int(p)) if p.isdigit() else (1, p) for p in match.group(4).split("."))
    return (*core, 0, ids)


def _find_headers(lines: list[str], header: str) -> list[int]:
    return [idx for idx, line in enumerate(lines) if line == header]


def locate_version(text: str) -> Located:
    """Locate [workspace.package].version in root Cargo.toml; fail closed on anomalies."""
    if text.startswith("\ufeff"):
        raise GateError(f"{VERSION_FILE} must not start with a UTF-8 BOM")
    if "\r" in text:
        raise GateError(f"{VERSION_FILE} must use LF line endings, not CRLF")
    lines = text.split("\n")
    offsets, pos = [], 0
    for line in lines:
        offsets.append(pos)
        pos += len(line) + 1
    headers = _find_headers(lines, WORKSPACE_PACKAGE_HEADER)
    if len(headers) != 1:
        raise GateError(f"{VERSION_FILE} needs one {WORKSPACE_PACKAGE_HEADER} table")
    found: Located | None = None
    for num in range(headers[0] + 1, len(lines)):
        line = lines[num]
        if line.lstrip(" \t").startswith("["):
            break
        if not VERSION_KEY.match(line):
            continue
        match = VERSION_LINE.fullmatch(line)
        if found is not None or not match:
            raise GateError(f"{VERSION_FILE} invalid version line: {line!r}")
        if parse(match.group(1), release_only=False) is None:
            raise GateError(f"{VERSION_FILE} invalid semver: {match.group(1)!r}")
        start = offsets[num] + len('version = "')
        found = Located(match.group(1), start, start + len(match.group(1)))
    if found is None:
        raise GateError(f"{VERSION_FILE} missing version in {WORKSPACE_PACKAGE_HEADER}")
    try:
        parsed = tomllib.loads(text)
    except tomllib.TOMLDecodeError as err:
        raise GateError(f"{VERSION_FILE} invalid TOML: {err}") from err
    ws = parsed.get("workspace")
    pkg = ws.get("package") if isinstance(ws, dict) else None
    toml_ver = pkg.get("version") if isinstance(pkg, dict) else None
    if toml_ver != found.version:
        raise GateError(f"{VERSION_FILE} TOML version mismatch ({toml_ver!r})")
    return found


def _update_workspace_deps(text: str, old_ver: str, new_ver: str) -> str:
    lines = text.split("\n")
    headers = _find_headers(lines, WORKSPACE_DEPS_HEADER)
    if not headers:
        return text
    if len(headers) > 1:
        raise GateError(f"{VERSION_FILE} has duplicate {WORKSPACE_DEPS_HEADER}")
    for idx in range(headers[0] + 1, len(lines)):
        line = lines[idx]
        if line.lstrip(" \t").startswith("["):
            break
        match = INTERNAL_DEP_VERSION.fullmatch(line)
        if match and match.group("ver") == old_ver:
            lines[idx] = f"{match.group('prefix')}{new_ver}{match.group('suffix')}"
    return "\n".join(lines)


def set_version(text: str, version: str) -> str:
    """Return Cargo.toml with only the lockstep version updated."""
    if parse(version) is None:
        raise GateError(f"{version!r} is not a release version (X.Y.Z)")
    loc = locate_version(text)
    updated = _update_workspace_deps(text[: loc.start] + version + text[loc.end :], loc.version, version)
    if locate_version(updated).version != version:
        raise GateError(f"{VERSION_FILE}: version could not be written")
    return updated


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


def verify_workspace_metadata(
    metadata: dict,
    expected_version: str,
    expected_count: int = EXPECTED_CRATE_COUNT,
    excluded: frozenset[str] = EXCLUDED_CRATES,
) -> list[str]:
    """Verify all 21 library crates in cargo metadata match expected_version."""
    if not isinstance(metadata, dict) or not isinstance(metadata.get("packages"), list):
        raise GateError("cargo metadata must contain a 'packages' list")
    raw_members = metadata.get("workspace_members")
    members = set(raw_members) if isinstance(raw_members, list) else None
    libs = [
        pkg
        for pkg in metadata["packages"]
        if isinstance(pkg, dict)
        and (members is None or pkg.get("id") in members)
        and isinstance(pkg.get("name"), str)
        and pkg["name"] not in excluded
    ]
    if len(libs) != expected_count:
        raise GateError(f"expected {expected_count} library crates, found {len(libs)}")
    skewed = sorted(f"{p['name']}={p.get('version')!r}" for p in libs if p.get("version") != expected_version)
    if skewed:
        raise GateError(f"workspace version skew ({expected_version}): {', '.join(skewed)}")
    return sorted(p["name"] for p in libs)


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


def whole_pull_is_the_version(pull: dict, after: str, allow_lockfile: bool = False) -> bool:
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
        return (
            locate_version(after_txt).version == after
            and locate_version(before_txt).version != after
            and set_version(before_txt, after) == after_txt
        )
    except GateError:
        return False


def approved_release(candidate: Candidate, before: str, after: str) -> str:
    """Enforce all release invariants on candidate; return tag vX.Y.Z or raise."""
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
    before_key = parse(before, release_only=False)
    if before_key is None or ver <= before_key:
        raise GateError(f"{after} must be greater than previous version {before}")
    branch = f"release/v{after}"
    if not candidate.pulls:
        raise GateError(f"no pull request is associated with {candidate.sha}")
    merged = [p for p in candidate.pulls if merged_from(p, candidate, branch)]
    if len(merged) != 1:
        raise GateError(f"{candidate.sha} is not a squash merge of {branch} into main")
    if not whole_pull_is_the_version(merged[0], after, candidate.allow_lockfile):
        raise GateError(f"PR #{merged[0].get('number')} diff must change only version")
    tag = f"v{after}"
    newest = latest_tag([n for n in candidate.tags if n != tag])
    if newest is not None and (nk := parse(newest[1:])) is not None and ver <= nk:
        raise GateError(f"{after} must be greater than latest tag {newest}")
    if candidate.metadata is not None:
        verify_workspace_metadata(candidate.metadata, after)
    return tag


def check_candidate(mode: str, candidate: Candidate, requested_tag: str | None = None) -> str | None:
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


def _cmd_latest_tag(_args: argparse.Namespace) -> None:
    tag = latest_tag([line.strip() for line in sys.stdin])
    if tag:
        print(tag)


def _cmd_read_version(args: argparse.Namespace) -> None:
    print(locate_version(read_file(args.file)).version)


def _cmd_set_version(args: argparse.Namespace) -> None:
    text = set_version(read_file(args.file), args.version)
    with open(args.file, "wb") as handle:
        handle.write(text.encode("utf-8"))


def _cmd_check_next(args: argparse.Namespace) -> None:
    check_next(read_file(args.file), args.version)


def _cmd_verify_workspace(args: argparse.Namespace) -> None:
    crates = verify_workspace_metadata(load_cargo_metadata(args.metadata, args.manifest_path), args.version)
    print(f"verified {len(crates)} library crates at version {args.version}")


def _cmd_check(args: argparse.Namespace) -> None:
    opt = lambda p: read_file(p) if os.path.exists(p) else None
    candidate = Candidate(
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
    )
    tag = check_candidate(args.mode, candidate, args.tag)
    if tag:
        print(tag)


COMMANDS = {
    "latest-tag": _cmd_latest_tag,
    "read-version": _cmd_read_version,
    "set-version": _cmd_set_version,
    "check-next": _cmd_check_next,
    "verify-workspace": _cmd_verify_workspace,
    "check": _cmd_check,
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="release-gate.py")
    sub = parser.add_subparsers(dest="command", required=True)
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
    req = ("repository", "sha", "parents", "parent-version", "version-file", "changed-files", "pulls", "remote-tags")
    for flag in req:
        gate.add_argument(f"--{flag}", required=True)
    gate.add_argument("--on-main", choices=("true", "false"), required=True)
    gate.add_argument("--metadata")
    gate.add_argument("--allow-cargo-lock", action="store_true")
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
