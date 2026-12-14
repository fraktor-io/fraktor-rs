# SPDX-License-Identifier: Apache-2.0
"""Pure domain logic for fraktor-rs 21-crate topological planning and crates.io checks.

Python standard library only (zero third-party imports).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path

EXPECTED_CRATE_COUNT = 21
EXPECTED_LAYER_COUNT = 5
EXCLUDED_CRATES = frozenset({"fraktor-examples"})

RELEASE = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
SEMVER = re.compile(
    r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
    r"(?:-((?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
    r"(?:\.(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?"
    r"(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
)
SHA256 = re.compile(r"[0-9a-f]{64}")
CRATE_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_-]*")


class Stop(Exception):
    """Fail-closed stop error; printed as ::error:: with exit code 1."""


@dataclass(frozen=True)
class Response:
    code: int | None
    body: bytes = b""
    retry_after: float | None = None


@dataclass(frozen=True)
class PublishPlan:
    layers: tuple[tuple[str, ...], ...]

    @property
    def ordered(self) -> list[str]:
        return [name for layer in self.layers for name in layer]


@dataclass(frozen=True)
class Manifest:
    version: str
    cargo_lock_sha256: str
    layers: tuple[tuple[str, ...], ...]
    crates: dict[str, str]

    @property
    def ordered(self) -> list[str]:
        return [name for layer in self.layers for name in layer]


def validate_sha256(value: object, label: str) -> str:
    if not isinstance(value, str) or not SHA256.fullmatch(value):
        raise Stop(f"{label} must be 64 lowercase hex digits, got {value!r}")
    return value


def version_key(version: str | None) -> tuple | None:
    match = SEMVER.fullmatch(version or "")
    if not match:
        return None
    core = tuple(int(part) for part in match.groups()[:3])
    if match.group(4) is None:
        return (*core, 1, ())
    ids = tuple((0, int(part)) if part.isdigit() else (1, part) for part in match.group(4).split("."))
    return (*core, 0, ids)


def latest_release_tag(ls_remote: str) -> str | None:
    best: tuple[tuple, str] | None = None
    for line in ls_remote.splitlines():
        if "\t" not in line:
            continue
        name = line.split("\t", 1)[1].removeprefix("refs/tags/").removesuffix("^{}")
        if name.startswith("v") and RELEASE.fullmatch(name[1:]):
            key = version_key(name[1:])
            if key is not None and (best is None or key > best[0]):
                best = (key, name)
    return best[1] if best else None


def compute_publish_order(
    metadata: dict,
    expected_count: int = EXPECTED_CRATE_COUNT,
    expected_layers: int | None = EXPECTED_LAYER_COUNT,
    excluded: frozenset[str] = EXCLUDED_CRATES,
) -> PublishPlan:
    """Compute layered topological order (normal + build deps; alphabetical ties)."""
    if not isinstance(metadata, dict) or not isinstance(metadata.get("packages"), list):
        raise Stop("cargo metadata must contain a 'packages' list")
    raw_members = metadata.get("workspace_members")
    members = set(raw_members) if isinstance(raw_members, list) else None
    pkgs: dict[str, dict] = {}
    for pkg in metadata["packages"]:
        if not isinstance(pkg, dict) or (members is not None and pkg.get("id") not in members):
            continue
        name = pkg.get("name")
        if not isinstance(name, str) or name in excluded:
            continue
        if name in pkgs:
            raise Stop(f"duplicate workspace package {name!r}")
        pkgs[name] = pkg
    if len(pkgs) != expected_count:
        raise Stop(f"expected {expected_count} library crates, found {len(pkgs)}")

    deps: dict[str, set[str]] = {}
    for name, pkg in pkgs.items():
        pkg_deps: set[str] = set()
        for dep in pkg.get("dependencies") or ():
            dep_name, dep_kind = dep.get("name"), dep.get("kind")
            if dep_name in pkgs and dep_kind in (None, "build"):
                if dep_name == name:
                    raise Stop(f"dependency cycle: self-dependency on {name}")
                pkg_deps.add(dep_name)
        deps[name] = pkg_deps

    layers, placed, remaining = [], set(), set(pkgs)
    while remaining:
        ready = sorted(name for name in remaining if deps[name].issubset(placed))
        if not ready:
            raise Stop(f"dependency cycle among: {', '.join(sorted(remaining))}")
        layers.append(tuple(ready))
        placed.update(ready)
        remaining.difference_update(ready)
    if expected_layers is not None and len(layers) != expected_layers:
        raise Stop(f"expected {expected_layers} topological layers, found {len(layers)}")
    return PublishPlan(tuple(layers))


def parse_manifest(raw: object) -> Manifest:
    if not isinstance(raw, dict):
        raise Stop("manifest must be a JSON object")
    version = raw.get("version")
    if not isinstance(version, str) or not RELEASE.fullmatch(version):
        raise Stop(f"manifest version must be X.Y.Z, got {version!r}")
    lock_sha = validate_sha256(raw.get("cargo_lock_sha256"), "cargo_lock_sha256")
    raw_layers, raw_crates = raw.get("layers"), raw.get("crates")
    if not isinstance(raw_layers, list) or not raw_layers or not isinstance(raw_crates, dict):
        raise Stop("manifest requires non-empty 'layers' and 'crates'")
    layers, ordered = [], []
    for layer in raw_layers:
        if not isinstance(layer, list) or not layer:
            raise Stop("each manifest layer must be non-empty")
        for crate in layer:
            if not isinstance(crate, str) or not CRATE_NAME.fullmatch(crate):
                raise Stop(f"unsafe crate name {crate!r}")
            ordered.append(crate)
        layers.append(tuple(layer))
    if len(ordered) != len(set(ordered)) or set(raw_crates) != set(ordered):
        raise Stop("manifest crates do not match unique layer entries")
    hashes = {name: validate_sha256(raw_crates[name], name) for name in ordered}
    return Manifest(version, lock_sha, tuple(layers), hashes)


def _read_api_json(resp: Response, what: str) -> dict | None:
    if resp.code == 404:
        return None
    if resp.code != 200:
        raise Stop(f"crates.io {what} lookup failed (status {resp.code})")
    try:
        body = json.loads(resp.body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as err:
        raise Stop(f"invalid JSON from crates.io {what}: {err}") from err
    if not isinstance(body, dict):
        raise Stop(f"crates.io {what} response must be a JSON object")
    return body


def read_version(resp: Response) -> dict | None:
    body = _read_api_json(resp, "version")
    if body is None:
        return None
    ver = body.get("version")
    if not isinstance(ver, dict) or not isinstance(ver.get("num"), str):
        raise Stop("crates.io version response missing 'version.num'")
    return ver


def read_max_version(resp: Response) -> str | None:
    body = _read_api_json(resp, "versions")
    if body is None:
        return None
    versions = body.get("versions")
    if not isinstance(versions, list):
        raise Stop("crates.io versions response missing 'versions'")
    if not versions:
        return None
    num = versions[0].get("num") if isinstance(versions[0], dict) else None
    if version_key(num) is None:
        raise Stop(f"invalid crates.io version {num!r}")
    return num


def parse_index_versions(resp: Response) -> dict[str, str | None] | None:
    if resp.code != 200:
        return None
    found: dict[str, str | None] = {}
    for line in resp.body.decode("utf-8", errors="replace").splitlines():
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        if isinstance(entry, dict) and isinstance(entry.get("vers"), str):
            found[entry["vers"]] = entry.get("cksum")
    return found


def index_path(crate: str) -> str:
    low = crate.lower()
    if len(low) <= 2:
        return f"{len(low)}/{low}"
    if len(low) == 3:
        return f"3/{low[0]}/{low}"
    return f"{low[0:2]}/{low[2:4]}/{low}"


def read_regular(path: Path, label: str) -> bytes:
    if os.path.islink(path):
        raise Stop(f"{label} ({path}) is a symbolic link; only regular files allowed")
    try:
        fd = os.open(str(path), os.O_RDONLY | os.O_NOFOLLOW)
    except OSError as err:
        raise Stop(f"could not open regular {label} at {path}: {err}") from err
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise Stop(f"{label} ({path}) is not a regular file")
    with os.fdopen(fd, "rb") as handle:
        return handle.read()


def load_manifest(path: Path) -> Manifest:
    try:
        raw = json.loads(read_regular(path, "manifest").decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as err:
        raise Stop(f"invalid manifest JSON at {path}: {err}") from err
    return parse_manifest(raw)


def record_manifest(version: str, lockfile: Path, crates_dir: Path, output_path: Path, metadata: dict) -> Manifest:
    if not RELEASE.fullmatch(version):
        raise Stop(f"{version!r} is not a release version (X.Y.Z)")
    plan = compute_publish_order(metadata)
    lock_sha = hashlib.sha256(read_regular(lockfile, "Cargo.lock")).hexdigest()
    if os.path.islink(crates_dir) or not crates_dir.is_dir():
        raise Stop(f"crates dir {crates_dir} is missing or a symbolic link")
    hashes = {c: hashlib.sha256(read_regular(crates_dir / f"{c}-{version}.crate", c)).hexdigest() for c in plan.ordered}
    payload = {
        "version": version,
        "cargo_lock_sha256": lock_sha,
        "layers": [list(x) for x in plan.layers],
        "crates": hashes,
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(output_path.parent), prefix=".manifest-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2)
            handle.write("\n")
        os.replace(tmp, output_path)
    except Exception:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise
    return Manifest(version, lock_sha, plan.layers, hashes)


def copy_lock(source_dir: str, destination: str, expected_sha256: str) -> None:
    validate_sha256(expected_sha256, "--sha256")
    if ".." in Path(source_dir).parts or ".." in Path(destination).parts:
        raise Stop("path traversal ('..') is not allowed in copy-lock paths")
    source = os.path.join(source_dir, "Cargo.lock")
    if os.path.islink(source_dir) or os.path.islink(source):
        raise Stop("symbolic link rejected in copy-lock source")
    data = read_regular(Path(source), "Cargo.lock")
    digest = hashlib.sha256(data).hexdigest()
    if digest != expected_sha256:
        raise Stop(f"{source} SHA-256 {digest} != pre-build {expected_sha256}")
    if os.path.lexists(destination):
        if os.path.islink(destination) or not os.path.isfile(destination):
            raise Stop(f"{destination} exists and is not a regular file")
        os.remove(destination)
    with open(destination, "xb") as handle:
        handle.write(data)
    print(f"copied Cargo.lock ({digest}) to {destination}")


def verify_crates(manifest: Manifest, crates_dir: Path) -> None:
    if os.path.islink(crates_dir) or not crates_dir.is_dir():
        raise Stop(f"crates dir {crates_dir} is missing or a symbolic link")
    for crate in manifest.ordered:
        archive = crates_dir / f"{crate}-{manifest.version}.crate"
        digest = hashlib.sha256(read_regular(archive, f"{crate} archive")).hexdigest()
        if digest != manifest.crates[crate]:
            raise Stop(f"{archive} SHA-256 {digest} != {manifest.crates[crate]}")
    print(f"verified {len(manifest.ordered)} .crate archives against manifest")


def load_cargo_metadata(metadata_path: str | None, manifest_path: str = "Cargo.toml") -> dict:
    if metadata_path is not None:
        raw = read_regular(Path(metadata_path), "metadata").decode("utf-8")
    else:
        cmd = ["cargo", "metadata", "--no-deps", "--format-version", "1", "--manifest-path", manifest_path]
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise Stop(f"cargo metadata failed: {proc.stderr.strip()}")
        raw = proc.stdout
    try:
        return json.loads(raw)
    except ValueError as err:
        raise Stop(f"cargo metadata invalid JSON: {err}") from err
