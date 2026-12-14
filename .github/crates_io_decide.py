# SPDX-License-Identifier: Apache-2.0
"""Pure domain logic, manifest verification, and safe file I/O for crates-io.py."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

EXPECTED_CRATE_COUNT = 21
EXPECTED_LAYER_COUNT = 5
EXCLUDED_CRATES = frozenset({"fraktor-examples"})
RETRYABLE = frozenset({429, 500, 502, 503, 504})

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


def latest_release_tag_with_sha(ls_remote: str) -> tuple[str, str] | None:
    resolved: dict[str, str] = {}
    for line in ls_remote.splitlines():
        if "\t" not in line:
            continue
        sha, ref = line.split("\t", 1)
        name = ref.removeprefix("refs/tags/")
        if name.endswith("^{}"):
            resolved[name[:-3]] = sha
        else:
            resolved.setdefault(name, sha)
    best: tuple[tuple, str, str] | None = None
    for name, sha in resolved.items():
        if (
            name.startswith("v")
            and RELEASE.fullmatch(name[1:])
            and (key := version_key(name[1:])) is not None
            and (best is None or key > best[0])
        ):
            best = (key, name, sha)
    return (best[1], best[2]) if best else None


def verify_published_record(crate: str, version: str, sha: str, repo: str, record: dict | None) -> None:
    if not isinstance(record, dict):
        raise Stop(f"{crate} {version} missing version record on crates.io")
    t = record.get("trustpub_data")
    ok = isinstance(t, dict) and (t.get("provider"), t.get("repository"), t.get("sha")) == ("github", repo, sha)
    if record.get("num") != version or record.get("yanked") is not False or not ok:
        raise Stop(f"{crate} {version} on crates.io failed trust/yank check")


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


def registry_ok(resp: Response, what: str) -> bool:
    """True on 200; False on 404, retryable codes, and transport errors; Stop on any other (terminal) status."""
    if resp.code is not None and resp.code not in (200, 404) and resp.code not in RETRYABLE:
        raise Stop(f"{what} failed with terminal status {resp.code}")
    return resp.code == 200


def read_version(resp: Response) -> dict | None:
    if (body := _read_api_json(resp, "version")) is None:
        return None
    if not isinstance((ver := body.get("version")), dict) or not isinstance(ver.get("num"), str):
        raise Stop("crates.io version response missing 'version.num'")
    return ver


def read_max_version(resp: Response) -> str | None:
    if (body := _read_api_json(resp, "versions")) is None:
        return None
    if not isinstance((versions := body.get("versions")), list):
        raise Stop("crates.io versions response missing 'versions'")
    if not versions:
        return None
    num = versions[0].get("num") if isinstance(versions[0], dict) else None
    if version_key(num) is None:
        raise Stop(f"invalid crates.io version {num!r}")
    return num


def parse_index_versions(resp: Response) -> dict[str, str | None] | None:
    if not registry_ok(resp, "sparse index lookup"):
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
    return (
        f"{len(low)}/{low}"
        if len(low) <= 2
        else (f"3/{low[0]}/{low}" if len(low) == 3 else f"{low[:2]}/{low[2:4]}/{low}")
    )
