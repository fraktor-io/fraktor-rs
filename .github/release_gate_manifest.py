# SPDX-License-Identifier: Apache-2.0
"""Manifest, lockfile delta, and workspace metadata checks for release-gate.py."""

from __future__ import annotations

import posixpath
import re
import tomllib
from dataclasses import dataclass
from pathlib import Path

from release_workspace import library_packages, workspace_libraries

NUMERIC = r"0|[1-9][0-9]*"
IDENT = r"0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*"
VERSION = re.compile(rf"({NUMERIC})\.({NUMERIC})\.({NUMERIC})(?:-((?:{IDENT})(?:\.(?:{IDENT}))*))?")
VERSION_FILE = "Cargo.toml"
LOCK_FILE = "Cargo.lock"
WORKSPACE_PACKAGE_HEADER = "[workspace.package]"
WORKSPACE_DEPS_HEADER = "[workspace.dependencies]"

VERSION_LINE = re.compile(r'version = "([^"\\]*)"')
VERSION_KEY = re.compile(r'[ \t]*(?:version(?=[ \t=.])|"version"|\'version\')')
INLINE_VER = re.compile(r'(\bversion[ \t]*=[ \t]*"=?)([^"\\]+)(")')


class GateError(Exception):
    """Fail-closed release gate error."""


@dataclass(frozen=True)
class Located:
    version: str
    start: int
    end: int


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


def _is_internal_crate_path(raw: str) -> bool:
    return posixpath.normpath(raw.replace("\\", "/")).startswith("crates/")


def capture_version_sources(metadata: dict, *, verify_claims: bool = False) -> dict:
    """Read declarations before the verified checkout is removed. Cargo resolves inherited versions."""
    for name, pkg in workspace_libraries(metadata, GateError).items():
        path = Path(pkg["manifest_path"])
        try:
            package = tomllib.loads(path.read_text(encoding="utf-8"))["package"]
            version = package["version"]
        except (OSError, KeyError, TypeError, ValueError) as err:
            raise GateError(f"cannot read version declaration for {name}") from err
        inherited = isinstance(version, dict) and version.get("workspace") is True
        if package.get("name") != name or not (inherited or isinstance(version, str)):
            raise GateError(f"invalid version declaration for {name}")
        if verify_claims and pkg.get("inherits_version") is not inherited:
            raise GateError(f"missing or inconsistent inherits_version for {name}")
        pkg["inherits_version"] = inherited
    return metadata


def version_members(metadata: dict, expected_version: str) -> set[str]:
    """Validate the publish graph separately from lockstep membership."""
    public = set(verify_workspace_metadata(metadata, expected_version))
    libraries = workspace_libraries(metadata, GateError)
    if any("inherits_version" not in pkg for pkg in libraries.values()):
        # Raw --metadata input must still point to readable member manifests.
        capture_version_sources(metadata)
    members = set()
    for name, pkg in libraries.items():
        inherits = pkg.get("inherits_version")
        if type(inherits) is not bool:
            raise GateError(f"missing version declaration for {name}")
        if not inherits:
            if name in public:
                raise GateError(f"release library {name} must inherit workspace.package.version")
            continue
        if pkg.get("version") != expected_version:
            raise GateError(f"workspace version skew for {name}")
        members.add(name)
    return members


def _internal_lockstep_deps(parsed: dict, members: set[str]) -> dict[str, str]:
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
            and spec.get("package", name) in members
        ):
            result[name] = spec["version"]
    return result


def _update_workspace_deps(text: str, old_ver: str, new_ver: str, members: set[str]) -> str:
    parsed = tomllib.loads(text)
    targets = _internal_lockstep_deps(parsed, members)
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
    after_deps = _internal_lockstep_deps(tomllib.loads(result), members)
    stale = sorted(f"{k}={v!r}" for k, v in after_deps.items() if v not in (new_ver, f"={new_ver}"))
    if stale or set(after_deps) != set(targets):
        raise GateError(f"{VERSION_FILE}: stale internal workspace deps: {', '.join(stale)}")
    return result


def set_version(text: str, version: str, members: set[str]) -> str:
    if parse(version) is None:
        raise GateError(f"{version!r} is not a release version (X.Y.Z)")
    loc = locate_version(text)
    updated = _update_workspace_deps(text[: loc.start] + version + text[loc.end :], loc.version, version, members)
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


def verify_lockfile_versions(lock_text: str, version: str, libraries: set[str]) -> None:
    """Require every local workspace package in the lockfile to be locked at the release version."""
    pkgs = _load_lock(lock_text).get("package")
    if not isinstance(pkgs, list):
        raise GateError(f"{LOCK_FILE} has no package list")
    local = [p for p in pkgs if isinstance(p, dict) and p.get("source") is None and p.get("name") in libraries]
    if len(local) != len(libraries) or {p["name"] for p in local} != libraries:
        raise GateError(f"{LOCK_FILE} is missing workspace libraries")
    stale = sorted(f"{p.get('name')}={p.get('version')!r}" for p in local if p.get("version") != version)
    if stale:
        raise GateError(f"{LOCK_FILE} is stale for release {version}: {', '.join(stale)}")


def verify_lockfile_delta(
    before_lock: str | None, after_lock: str | None, before_ver: str, after_ver: str, libraries: set[str]
) -> None:
    """Permit only lockstep version updates on local workspace packages (no source)."""
    if before_lock is None or after_lock is None:
        raise GateError(f"{LOCK_FILE} changed but lockfile contents were not supplied")
    verify_lockfile_versions(before_lock, before_ver, libraries)
    verify_lockfile_versions(after_lock, after_ver, libraries)
    b_doc, a_doc = _load_lock(before_lock), _load_lock(after_lock)
    if b_doc["version"] != a_doc["version"]:
        raise GateError(f"{LOCK_FILE} format version changed")
    b_pkgs, a_pkgs = b_doc.get("package"), a_doc.get("package")
    if not isinstance(b_pkgs, list) or not isinstance(a_pkgs, list) or len(b_pkgs) != len(a_pkgs):
        raise GateError(f"{LOCK_FILE} package set changed")
    local_names = {
        p.get("name") for p in b_pkgs if isinstance(p, dict) and p.get("source") is None and p.get("name") in libraries
    }

    def _norm(pkg: dict) -> dict:
        out = dict(pkg)
        if out.get("source") is None and out.get("name") in local_names and out.get("version") == before_ver:
            out["version"] = after_ver
        if isinstance(out.get("dependencies"), list):
            out["dependencies"] = [
                f"{parts[0]} {after_ver}"
                if len(parts := d.split(" ")) == 2 and parts[0] in local_names and parts[1] == before_ver
                else d
                for d in out["dependencies"]
            ]
        return out

    expected_doc = dict(b_doc)
    expected_doc["package"] = [_norm(p) for p in b_pkgs]
    if expected_doc != a_doc:
        raise GateError(f"{LOCK_FILE} contains non-lockstep dependency or checksum changes")


def verify_workspace_metadata(metadata: dict, expected_version: str) -> list[str]:
    libs = library_packages(metadata, GateError).values()
    skewed = sorted(f"{p['name']}={p.get('version')!r}" for p in libs if p.get("version") != expected_version)
    if skewed:
        raise GateError(f"workspace version skew ({expected_version}): {', '.join(skewed)}")
    return sorted(p["name"] for p in libs)
