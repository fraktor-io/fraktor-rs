# SPDX-License-Identifier: Apache-2.0
"""Manifest, lockfile delta, and workspace metadata checks for release-gate.py."""

from __future__ import annotations

import posixpath
import re
import tomllib
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace

from release_workspace import VERSION_FILE, GateError, Revision, library_packages

NUMERIC = r"0|[1-9][0-9]*"
IDENT = r"0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*"
VERSION = re.compile(rf"({NUMERIC})\.({NUMERIC})\.({NUMERIC})(?:-((?:{IDENT})(?:\.(?:{IDENT}))*))?")
LOCK_FILE = "Cargo.lock"
WORKSPACE_PACKAGE_HEADER = "[workspace.package]"
WORKSPACE_DEPS_HEADER = "[workspace.dependencies]"

Reader = Callable[[str], str | None]
Stubs = frozenset[tuple[str, str]]

VERSION_LINE = re.compile(r'version = "([^"\\]*)"')
VERSION_KEY = re.compile(r'[ \t]*(?:version(?=[ \t=.])|"version"|\'version\')')
INLINE_VER = re.compile(r'(\bversion[ \t]*=[ \t]*"=?)([^"\\]+)(")')


class MissingVersionError(GateError):
    """The root manifest is well formed but declares no lockstep workspace version."""


@dataclass(frozen=True)
class Located:
    version: str
    start: int
    end: int


@dataclass(frozen=True)
class StandaloneLock:
    """A tracked lockfile outside the root workspace that records released crates.

    `stubs` are packages of its own that share a name with a released crate and keep their own version.
    """

    path: str
    stubs: Stubs
    before: str
    after: str | None


def parse(version: str | None, release_only: bool = True) -> tuple | None:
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
    try:
        parsed = tomllib.loads(text)
    except tomllib.TOMLDecodeError as err:
        raise GateError(f"{VERSION_FILE} invalid TOML: {err}") from err
    ws = parsed.get("workspace")
    pkg = ws.get("package") if isinstance(ws, dict) else None
    toml_ver = pkg.get("version") if isinstance(pkg, dict) else None
    if found is None and toml_ver is None:
        raise MissingVersionError(f"{VERSION_FILE} missing version in {WORKSPACE_PACKAGE_HEADER}")
    if found is None or toml_ver != found.version:
        raise GateError(f"{VERSION_FILE} TOML version mismatch ({toml_ver!r})")
    return found


def _is_internal_crate_path(raw: str) -> bool:
    return posixpath.normpath(raw.replace("\\", "/")).startswith("crates/")


def _internal_lockstep_deps(parsed: dict) -> dict[str, str]:
    ws = parsed.get("workspace")
    deps = ws.get("dependencies") if isinstance(ws, dict) else None
    if not isinstance(deps, dict):
        return {}
    result: dict[str, str] = {}
    for name, spec in deps.items():
        if (
            isinstance(spec, dict)
            and isinstance(spec.get("path"), str)
            and _is_internal_crate_path(spec["path"])
            and isinstance(spec.get("version"), str)
        ):
            result[name] = spec["version"]
    return result


def _update_workspace_deps(text: str, old_ver: str, new_ver: str) -> str:
    parsed = tomllib.loads(text)
    targets = _internal_lockstep_deps(parsed)
    if not targets:
        return text
    lines = text.split("\n")
    headers = _find_headers(lines, WORKSPACE_DEPS_HEADER)
    if len(headers) != 1:
        raise GateError(f"{VERSION_FILE} must have one {WORKSPACE_DEPS_HEADER} table")
    for idx in range(headers[0] + 1, len(lines)):
        line = lines[idx]
        if line.lstrip(" \t").startswith("["):
            break
        key = line.split("=", 1)[0].strip() if "=" in line else ""
        if key not in targets:
            continue
        updated_line, count = INLINE_VER.subn(
            lambda m: f"{m.group(1)}{new_ver}{m.group(3)}" if m.group(2) == old_ver else m.group(0), line, count=1
        )
        if count != 1 or updated_line == line:
            raise GateError(f"{VERSION_FILE}: could not safely rewrite lockstep dep {key!r}")
        lines[idx] = updated_line
    result = "\n".join(lines)
    after_deps = _internal_lockstep_deps(tomllib.loads(result))
    stale = sorted(f"{k}={v!r}" for k, v in after_deps.items() if v not in (new_ver, f"={new_ver}"))
    if stale or set(after_deps) != set(targets):
        raise GateError(f"{VERSION_FILE}: stale internal workspace deps: {', '.join(stale)}")
    return result


def set_version(text: str, version: str) -> str:
    if parse(version) is None:
        raise GateError(f"{version!r} is not a release version (X.Y.Z)")
    loc = locate_version(text)
    updated = _update_workspace_deps(text[: loc.start] + version + text[loc.end :], loc.version, version)
    if locate_version(updated).version != version:
        raise GateError(f"{VERSION_FILE}: version could not be written")
    return updated


def _load_lock(text: str) -> dict:
    try:
        doc = tomllib.loads(text)
    except tomllib.TOMLDecodeError as err:
        raise GateError(f"{LOCK_FILE} invalid TOML: {err}") from err
    # Exact type check: 4.0 == 4 and isinstance(True, int) would both slip past a looser comparison.
    if type(doc.get("version")) is not int:
        raise GateError(f"{LOCK_FILE} format version must be an integer, got {doc.get('version')!r}")
    return doc


def _packages(doc: dict) -> list[dict]:
    pkgs = doc.get("package")
    if not isinstance(pkgs, list) or not all(isinstance(p, dict) for p in pkgs):
        raise GateError(f"{LOCK_FILE} has no package list")
    return pkgs


def _is_lockstep(pkg: dict, libraries: set[str], stubs: Stubs) -> bool:
    name = pkg.get("name")
    return pkg.get("source") is None and name in libraries and (name, pkg.get("version")) not in stubs


def _refuse_stale(local: list[dict], version: str) -> None:
    stale = sorted(f"{p.get('name')}={p.get('version')!r}" for p in local if p.get("version") != version)
    if stale:
        raise GateError(f"{LOCK_FILE} is stale for release {version}: {', '.join(stale)}")


def verify_lockfile_versions(lock_text: str, version: str, libraries: set[str]) -> None:
    """Require every local workspace package in the lockfile to be locked at the release version."""
    local = [p for p in _packages(_load_lock(lock_text)) if _is_lockstep(p, libraries, frozenset())]
    if {p["name"] for p in local} != libraries:
        raise GateError(f"{LOCK_FILE} is missing workspace libraries")
    _refuse_stale(local, version)


def verify_lockfile_delta(
    before_lock: str | None,
    after_lock: str | None,
    before_ver: str,
    after_ver: str,
    libraries: set[str],
    stubs: Stubs = frozenset(),
) -> None:
    """Permit only lockstep version updates on local workspace packages (no source)."""
    if before_lock is None or after_lock is None:
        raise GateError(f"{LOCK_FILE} changed but lockfile contents were not supplied")
    b_doc, a_doc = _load_lock(before_lock), _load_lock(after_lock)
    if b_doc["version"] != a_doc["version"]:
        raise GateError(f"{LOCK_FILE} format version changed")
    b_pkgs = _packages(b_doc)
    if len(b_pkgs) != len(_packages(a_doc)):
        raise GateError(f"{LOCK_FILE} package set changed")
    moving = {p["name"] for p in b_pkgs if _is_lockstep(p, libraries, stubs) and p.get("version") == before_ver}

    def _norm(pkg: dict) -> dict:
        out = dict(pkg)
        if _is_lockstep(out, libraries, stubs) and out.get("version") == before_ver:
            out["version"] = after_ver
        if isinstance(out.get("dependencies"), list):
            out["dependencies"] = [
                f"{parts[0]} {after_ver}"
                if len(parts := d.split(" ")) == 2 and parts[0] in moving and parts[1] == before_ver
                else d
                for d in out["dependencies"]
            ]
        return out

    expected_doc = dict(b_doc)
    expected_doc["package"] = [_norm(p) for p in b_pkgs]
    if expected_doc != a_doc:
        raise GateError(f"{LOCK_FILE} contains non-lockstep dependency or checksum changes")


def bump_lockfile(text: str, before_ver: str, after_ver: str, libraries: set[str], stubs: Stubs = frozenset()) -> str:
    """Write the lockstep version without Cargo, which needs every registry crate in its cache to do so offline."""
    header = "[[package]]\n"
    head, *blocks = text.split(header)
    pkgs = _packages(_load_lock(text))
    if len(blocks) != len(pkgs):
        raise GateError(f"{LOCK_FILE} is not in the form that Cargo writes")
    moving = {p["name"] for p in pkgs if _is_lockstep(p, libraries, stubs) and p.get("version") == before_ver}
    for idx, pkg in enumerate(pkgs):
        if pkg.get("name") in moving and pkg.get("version") == before_ver and pkg.get("source") is None:
            blocks[idx] = blocks[idx].replace(f'\nversion = "{before_ver}"\n', f'\nversion = "{after_ver}"\n', 1)
        for name in moving.intersection(d.split(" ")[0] for d in pkg.get("dependencies", ())):
            blocks[idx] = blocks[idx].replace(f'"{name} {before_ver}"', f'"{name} {after_ver}"')
    updated = header.join([head, *blocks])
    verify_lockfile_delta(text, updated, before_ver, after_ver, libraries, stubs)
    return updated


def _path_dependencies(table: dict) -> list[str]:
    found: list[str] = []
    for key, value in table.items():
        if key.endswith("dependencies") and isinstance(value, dict):
            found += [spec["path"] for spec in value.values() if isinstance(spec, dict) and "path" in spec]
        elif key == "workspace":
            found += _path_dependencies(value)
        elif key == "target":
            for platform in value.values():
                found += _path_dependencies(platform)
    return found


def _stub_packages(manifest: str, read: Reader, libraries: set[str]) -> Stubs:
    """Follow members and path dependencies, up to the released crates, to packages that borrow a released name."""
    stubs: set[tuple[str, str]] = set()
    seen: set[str] = set()
    pending = [manifest]
    while pending:
        path = pending.pop()
        if path in seen or _is_internal_crate_path(path):
            continue
        seen.add(path)
        text = read(path)
        if text is None:
            raise GateError(f"{path} is needed to read a standalone {LOCK_FILE} but is missing")
        try:
            doc = tomllib.loads(text)
        except tomllib.TOMLDecodeError as err:
            raise GateError(f"{path} invalid TOML: {err}") from err
        pkg = doc.get("package", {})
        if pkg.get("name") in libraries:
            if not isinstance(pkg.get("version"), str):
                raise GateError(f"{path} borrows the name {pkg['name']!r} and must state its own version")
            stubs.add((pkg["name"], pkg["version"]))
        workspace = doc.get("workspace", {})
        near = [*workspace.get("members", ()), *_path_dependencies(doc)]
        pending += [posixpath.normpath(posixpath.join(posixpath.dirname(path), d, VERSION_FILE)) for d in near]
    return frozenset(stubs)


def standalone_locks(paths: Iterable[str], before: Reader, after: Reader, libraries: set[str]) -> list[StandaloneLock]:
    """Select the lockfiles outside the root workspace that record at least one released crate."""
    found = []
    for path in sorted(paths):
        if path == LOCK_FILE or posixpath.basename(path) != LOCK_FILE:
            continue
        text = before(path)
        if text is None:
            raise GateError(f"{path} could not be read")
        with _named(path):
            pkgs = _packages(_load_lock(text))
        if not any(_is_lockstep(p, libraries, frozenset()) for p in pkgs):
            continue
        stubs = _stub_packages(posixpath.join(posixpath.dirname(path), VERSION_FILE), before, libraries)
        if any(_is_lockstep(p, libraries, stubs) for p in pkgs):
            found.append(StandaloneLock(path, stubs, text, after(path)))
    return found


def committed_standalone_locks(sha: str, libraries: set[str], root: str | None = None) -> list[StandaloneLock]:
    """Read both sides from the commit, in the repository that `--metadata` names or in the current one."""
    parent = Revision(f"{sha}^1", GateError, root)
    return standalone_locks(parent.files, parent.read, Revision(sha, GateError, root).read, libraries)


@contextmanager
def _named(path: str) -> Iterator[None]:
    try:
        yield
    except GateError as err:
        raise GateError(f"{path}: {err}") from err


def bump_standalone_lock(lock: StandaloneLock, before_ver: str, after_ver: str, libraries: set[str]) -> str:
    with _named(lock.path):
        updated = bump_lockfile(lock.before, before_ver, after_ver, libraries, lock.stubs)
    verify_standalone_lock(replace(lock, after=updated), before_ver, after_ver, libraries)
    return updated


def verify_standalone_lock(lock: StandaloneLock, before_ver: str, after_ver: str, libraries: set[str]) -> None:
    """Refuse a lock left behind by the bump as well as one that changes anything else."""
    with _named(lock.path):
        verify_lockfile_delta(lock.before, lock.after, before_ver, after_ver, libraries, lock.stubs)
        _refuse_stale(
            [p for p in _packages(_load_lock(lock.after)) if _is_lockstep(p, libraries, lock.stubs)], after_ver
        )


def allowed_bump_files(files: Iterable[str], locks: Iterable[str]) -> bool:
    """A bump changes the root manifest and, at most once each, the given lockfiles."""
    changed = sorted(files)
    return VERSION_FILE in changed and len(set(changed)) == len(changed) and {VERSION_FILE, *locks}.issuperset(changed)


def require_bump_files(files: tuple[str, ...], locks: tuple[str, ...]) -> None:
    if not allowed_bump_files(files, locks):
        extra = sorted(set(files) - {VERSION_FILE, *locks})
        raise GateError(f"a version bump must change {VERSION_FILE} and only released-crate lockfiles; got {extra}")


def verify_workspace_metadata(metadata: dict, expected_version: str) -> list[str]:
    libs = library_packages(metadata, GateError).values()
    skewed = sorted(f"{p['name']}={p.get('version')!r}" for p in libs if p.get("version") != expected_version)
    if skewed:
        raise GateError(f"workspace version skew ({expected_version}): {', '.join(skewed)}")
    return sorted(p["name"] for p in libs)
