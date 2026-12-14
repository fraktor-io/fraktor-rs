# SPDX-License-Identifier: Apache-2.0
"""Pure domain logic, manifest verification, and safe file I/O for crates-io.py."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import subprocess
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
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
    ids = tuple((0, int(p)) if p.isdigit() else (1, p) for p in match.group(4).split("."))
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


def _parse_http_date(text: str, now: datetime | None) -> float | None:
    try:
        target = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return None
    if target.tzinfo is None:
        target = target.replace(tzinfo=UTC)
    ref = now if now is not None else datetime.now(UTC)
    return max(0.0, (target - ref).total_seconds())


def parse_retry_after(headers: object, now: datetime | None = None) -> float | None:
    raw = headers.get("Retry-After") if headers and hasattr(headers, "get") else None
    if raw is None:
        return None
    text = str(raw).strip()
    try:
        val = float(text)
    except ValueError:
        return _parse_http_date(text, now)
    return val if val >= 0 else None


def _workspace_packages(metadata: dict, excluded: frozenset[str]) -> dict[str, dict]:
    if not isinstance(metadata, dict) or not isinstance(metadata.get("packages"), list):
        raise Stop("cargo metadata must contain a 'packages' list")
    raw_m = metadata.get("workspace_members")
    members = set(raw_m) if isinstance(raw_m, list) else None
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
    return pkgs


def compute_publish_order(
    metadata: dict,
    expected_count: int = EXPECTED_CRATE_COUNT,
    expected_layers: int | None = EXPECTED_LAYER_COUNT,
    excluded: frozenset[str] = EXCLUDED_CRATES,
) -> PublishPlan:
    """Compute layered topological order (normal + build deps; alphabetical ties)."""
    pkgs = _workspace_packages(metadata, excluded)
    if len(pkgs) != expected_count:
        raise Stop(f"expected {expected_count} library crates, found {len(pkgs)}")
    deps: dict[str, set[str]] = {}
    for name, pkg in pkgs.items():
        pkg_deps: set[str] = set()
        for dep in pkg.get("dependencies") or ():
            dn, dk = dep.get("name"), dep.get("kind")
            if dn in pkgs and dk in (None, "build"):
                if dn == name:
                    raise Stop(f"dependency cycle: self-dependency on {name}")
                pkg_deps.add(dn)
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


def verify_metadata_versions(metadata: dict, version: str, plan: PublishPlan) -> None:
    pkgs = _workspace_packages(metadata, EXCLUDED_CRATES)
    skewed = sorted(
        f"{name}={pkgs[name].get('version')!r}"
        for name in plan.ordered
        if name not in pkgs or pkgs[name].get("version") != version
    )
    if skewed:
        raise Stop(f"workspace version skew (expected {version}): {', '.join(skewed)}")


def validate_manifest_against_workspace(manifest: Manifest, metadata: dict, lockfile: Path | None = None) -> None:
    plan = compute_publish_order(metadata)
    if manifest.layers != plan.layers or set(manifest.crates) != set(plan.ordered):
        raise Stop("manifest layers or crates do not match independently computed workspace plan")
    verify_metadata_versions(metadata, manifest.version, plan)
    if lockfile is not None:
        digest = hashlib.sha256(read_regular(lockfile, "Cargo.lock")).hexdigest()
        if digest != manifest.cargo_lock_sha256:
            raise Stop(f"worktree {lockfile} SHA-256 {digest} != manifest {manifest.cargo_lock_sha256}")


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
    return f"3/{low[0]}/{low}" if len(low) == 3 else f"{low[0:2]}/{low[2:4]}/{low}"


def read_regular(path: Path, label: str) -> bytes:
    if os.path.islink(path):
        raise Stop(f"{label} ({path}) is a symbolic link; only regular files allowed")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(str(path), flags)
    except OSError as err:
        raise Stop(f"could not open regular {label} at {path}: {err}") from err
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise Stop(f"{label} ({path}) is not a regular file")
    with os.fdopen(fd, "rb") as handle:
        return handle.read()


def atomic_write_bytes(destination: Path, data: bytes, prefix: str = ".tmp-") -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(destination.parent), prefix=prefix)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
        os.replace(tmp, destination)
    except Exception:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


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
    verify_metadata_versions(metadata, version, plan)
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
    atomic_write_bytes(output_path, (json.dumps(payload, indent=2) + "\n").encode("utf-8"), ".manifest-")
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
    if os.path.lexists(destination) and (os.path.islink(destination) or not os.path.isfile(destination)):
        raise Stop(f"{destination} exists and is not a regular file")
    atomic_write_bytes(Path(destination), data, ".cargo-lock-")
    print(f"copied Cargo.lock ({digest}) to {destination}")


def verify_crates(manifest: Manifest, crates_dir: Path, metadata: dict | None = None) -> None:
    if metadata is not None:
        validate_manifest_against_workspace(manifest, metadata)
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


def ls_remote_tags(remote: str, deadline: object) -> str:
    left = deadline.remaining()  # type: ignore[attr-defined]
    if left <= 0:
        raise Stop("deadline passed before reading remote tags")
    try:
        proc = subprocess.run(
            ["git", "ls-remote", "--tags", remote], capture_output=True, text=True, timeout=left, check=False
        )
    except subprocess.TimeoutExpired as err:
        raise Stop("reading remote tags timed out") from err
    if proc.returncode != 0:
        raise Stop(f"git ls-remote failed: {proc.stderr.strip()}")
    return proc.stdout


def cargo_publish(
    crate: str, version: str, expected_sha256: str, deadline: object, target_dir: Path | None = None
) -> None:
    validate_sha256(expected_sha256, "expected_sha256")
    left = deadline.remaining()  # type: ignore[attr-defined]
    if left <= 0:
        raise Stop(f"deadline passed before packaging {crate}")
    pkg_cmd = ["cargo", "package", "--no-verify", "--locked", "-p", crate]
    try:
        pkg = subprocess.run(pkg_cmd, capture_output=True, text=True, timeout=left, check=False)
    except subprocess.TimeoutExpired as err:
        raise Stop(f"cargo package timed out for {crate}") from err
    if pkg.returncode != 0:
        raise Stop(f"cargo package failed for {crate}: {pkg.stderr.strip() or pkg.stdout.strip()}")
    base = target_dir if target_dir is not None else Path(os.environ.get("CARGO_TARGET_DIR", "target"))
    archive = base / "package" / f"{crate}-{version}.crate"
    digest = hashlib.sha256(read_regular(archive, f"{crate} archive")).hexdigest()
    if digest != expected_sha256:
        raise Stop(f"{archive} SHA-256 {digest} != manifest {expected_sha256}; aborting before upload")
    left = deadline.remaining()  # type: ignore[attr-defined]
    if left <= 0:
        raise Stop(f"deadline passed before publishing {crate}")
    cmd = ["cargo", "publish", "--no-verify", "--locked", "--registry", "crates-io", "-p", crate]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=left, check=False)
    except subprocess.TimeoutExpired as err:
        raise Stop(
            f"cargo publish timed out for {crate}; upload may have succeeded, "
            "re-run for fresh precheck and checksum confirmation"
        ) from err
    if proc.returncode != 0:
        raise Stop(f"cargo publish failed for {crate}: {proc.stderr.strip() or proc.stdout.strip()}")
