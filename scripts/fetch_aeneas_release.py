#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Download, verify, and unpack the pinned Aeneas release for the Lean workflows (#3401).

`x86_64` runners fetch both archives from the public OCI package on GHCR, through the manifest digest
that lean-verify.yml pins. `aarch64` runners fetch them from the upstream GitHub release. Both paths
check the SHA-256 of each archive before anything is unpacked. An archive that is already in
`--download-dir` with the pinned SHA-256 is not downloaded again.

The pins come from the environment (the top-level `env` of lean-verify.yml). Only the Python standard
library and `tar` are needed, so the script runs on hosted and self-hosted runners alike.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

REGISTRY = "https://ghcr.io"
UPSTREAM = "https://github.com/AeneasVerif/aeneas/releases/download"
MANIFEST_TYPE = "application/vnd.oci.image.manifest.v1+json"
TITLE = "org.opencontainers.image.title"
TIMEOUT_SEC = 60
CHUNK_BYTES = 1 << 20
SHA256_RE = re.compile(r"[0-9a-f]{64}")
LEAN_BUILD_DIR = Path("backends/lean/.lake/build")


class FetchError(Exception):
    """The pinned release could not be fetched or does not match its pins."""


@dataclass(frozen=True)
class Archive:
    name: str
    sha256: str
    unpack_to: Path


@dataclass(frozen=True)
class Release:
    archives: tuple[Archive, Archive]
    from_ghcr: bool


def pin(env: Mapping[str, str], key: str) -> str:
    value = env.get(key, "").strip()
    if not value:
        raise FetchError(f"missing or empty environment variable {key}")
    return value


def sha256_pin(env: Mapping[str, str], key: str) -> str:
    value = pin(env, key)
    if SHA256_RE.fullmatch(value) is None:
        raise FetchError(f"{key} is not a SHA-256 in lowercase hex: {value!r}")
    return value


def select_release(machine: str, env: Mapping[str, str]) -> Release:
    """Choose the archives, their SHA-256 pins, and their source for a machine architecture."""
    if machine == "x86_64":
        arch, suffix = "x86_64", ""
    elif machine in ("aarch64", "arm64"):
        arch, suffix = "aarch64", "_ARM64"
    else:
        raise FetchError(f"unsupported architecture for the Aeneas release: {machine}")
    archives = (
        Archive(f"aeneas-linux-{arch}.tar.gz", sha256_pin(env, f"AENEAS_SHA256{suffix}"), Path()),
        Archive(
            f"lean-build-aeneas-{arch}-unknown-linux-gnu.tar.gz",
            sha256_pin(env, f"AENEAS_LEAN_BUILD_SHA256{suffix}"),
            LEAN_BUILD_DIR,
        ),
    )
    return Release(archives, from_ghcr=arch == "x86_64")


def request(url: str, token: str | None = None, accept: str | None = None) -> urllib.request.Request:
    """Build a GET request whose bearer token stays with the first host.

    GHCR answers a blob request with a redirect to a signed storage URL, and that storage rejects a
    request that also carries `Authorization`. urllib copies ordinary headers to the redirected
    request, so the token must be an unredirected header.
    """
    built = urllib.request.Request(url)
    if accept is not None:
        built.add_header("Accept", accept)
    if token is not None:
        built.add_unredirected_header("Authorization", f"Bearer {token}")
    return built


def read(req: urllib.request.Request) -> bytes:
    with urllib.request.urlopen(req, timeout=TIMEOUT_SEC) as response:
        return response.read()


def pull_token(registry: str, repo: str) -> str:
    query = urllib.parse.urlencode({"service": "ghcr.io", "scope": f"repository:{repo}:pull"})
    body = json.loads(read(request(f"{registry}/token?{query}")))
    token = body.get("token") if isinstance(body, dict) else None
    if not isinstance(token, str) or not token:
        raise FetchError(f"{registry} returned no anonymous pull token for {repo}")
    return token


def check_manifest(raw: bytes, expected_digest: str, archives: tuple[Archive, ...]) -> None:
    """Require the pinned manifest, and in it one layer with the pinned digest for each archive name."""
    actual = f"sha256:{hashlib.sha256(raw).hexdigest()}"
    if actual != expected_digest:
        raise FetchError(f"manifest digest mismatch: expected {expected_digest}, got {actual}")
    layers = json.loads(raw).get("layers", [])
    digests = {(layer.get("annotations") or {}).get(TITLE): layer.get("digest") for layer in layers}
    for archive in archives:
        if digests.get(archive.name) != f"sha256:{archive.sha256}":
            raise FetchError(
                f"manifest layer mismatch for {archive.name}: "
                f"expected sha256:{archive.sha256}, got {digests.get(archive.name)}"
            )


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(CHUNK_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def download(req: urllib.request.Request, archive: Archive, download_dir: Path) -> None:
    """Stream one archive to disk; it gets its final name only after its SHA-256 matches."""
    partial = download_dir / f"{archive.name}.part"
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT_SEC) as response, partial.open("wb") as handle:
            shutil.copyfileobj(response, handle, CHUNK_BYTES)
        actual = file_sha256(partial)
        if actual != archive.sha256:
            raise FetchError(f"SHA-256 mismatch for {archive.name}: expected {archive.sha256}, got {actual}")
        partial.replace(download_dir / archive.name)
    finally:
        partial.unlink(missing_ok=True)


def fetch(
    release: Release, env: Mapping[str, str], download_dir: Path, registry: str = REGISTRY, upstream: str = UPSTREAM
) -> None:
    """Make every archive of the release present in download_dir with its pinned SHA-256."""
    download_dir.mkdir(parents=True, exist_ok=True)
    missing = [
        archive
        for archive in release.archives
        if not (download_dir / archive.name).is_file() or file_sha256(download_dir / archive.name) != archive.sha256
    ]
    if not missing:
        return
    if release.from_ghcr:
        repo = pin(env, "AENEAS_GHCR_REPO")
        digest = pin(env, "AENEAS_GHCR_MANIFEST_DIGEST")
        token = pull_token(registry, repo)
        manifest = read(request(f"{registry}/v2/{repo}/manifests/{digest}", token, MANIFEST_TYPE))
        check_manifest(manifest, digest, release.archives)
        for archive in missing:
            download(request(f"{registry}/v2/{repo}/blobs/sha256:{archive.sha256}", token), archive, download_dir)
    else:
        tag = pin(env, "AENEAS_RELEASE_TAG")
        for archive in missing:
            download(request(f"{upstream}/{tag}/{archive.name}"), archive, download_dir)


def unpack(release: Release, download_dir: Path, aeneas_dir: Path) -> None:
    for archive in release.archives:
        target = aeneas_dir / archive.unpack_to
        target.mkdir(parents=True, exist_ok=True)
        subprocess.run(["tar", "xzf", str(download_dir / archive.name), "-C", str(target)], check=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/fetch_aeneas_release.py", allow_abbrev=False)
    parser.add_argument("--download-dir", type=Path, required=True)
    parser.add_argument("--aeneas-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        release = select_release(platform.machine(), os.environ)
        fetch(release, os.environ, args.download_dir)
        unpack(release, args.download_dir, args.aeneas_dir)
    except (FetchError, OSError, ValueError, subprocess.CalledProcessError) as exc:
        sys.stderr.write(f"::error::{exc}\n")
        return 1
    for archive in release.archives:
        print(f"{archive.name}: sha256:{archive.sha256} OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
