# SPDX-License-Identifier: Apache-2.0
"""Safe file I/O, manifest recording, and Cargo/Git subprocess helpers for crates-io.py."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import subprocess
import tempfile
from pathlib import Path

from crates_io_decide import (
    RELEASE,
    Manifest,
    Stop,
    compute_publish_order,
    parse_manifest,
    validate_sha256,
    verify_metadata_versions,
)

LOCKFILE_PATH_ENV = "CARGO_RESOLVER_LOCKFILE_PATH"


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


def validate_manifest_against_workspace(manifest: Manifest, metadata: dict, lockfile: Path | None = None) -> None:
    plan = compute_publish_order(metadata)
    if manifest.layers != plan.layers or set(manifest.crates) != set(plan.ordered):
        raise Stop("manifest layers or crates do not match independently computed workspace plan")
    verify_metadata_versions(metadata, manifest.version, plan)
    if lockfile is not None:
        digest = hashlib.sha256(read_regular(lockfile, "Cargo.lock")).hexdigest()
        if digest != manifest.cargo_lock_sha256:
            raise Stop(f"worktree {lockfile} SHA-256 {digest} != manifest {manifest.cargo_lock_sha256}")


def load_manifest(path: Path) -> Manifest:
    return manifest_and_digest(path)[0]


def manifest_and_digest(path: Path) -> tuple[Manifest, str]:
    data = read_regular(path, "manifest")
    try:
        raw = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as err:
        raise Stop(f"invalid manifest JSON at {path}: {err}") from err
    return parse_manifest(raw), hashlib.sha256(data).hexdigest()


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


def load_cargo_metadata(
    metadata_path: str | None, manifest_path: str = "Cargo.toml", *, timeout: float | None = None
) -> dict:
    if metadata_path is not None:
        raw = read_regular(Path(metadata_path), "metadata").decode("utf-8")
    else:
        if timeout is not None and timeout <= 0:
            raise Stop("deadline passed before cargo metadata")
        try:
            proc = subprocess.run(
                ["cargo", "metadata", "--no-deps", "--format-version", "1", "--manifest-path", manifest_path],
                capture_output=True,
                text=True,
                check=False,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired as err:
            raise Stop("cargo metadata timed out before publication") from err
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


def resolve_lockfile(manifest_path: Path | None, lockfile: Path | str | None) -> Path:
    if lockfile:
        return Path(lockfile)
    return (manifest_path.resolve().parent if manifest_path is not None else Path.cwd()) / "Cargo.lock"


def _pinned_lockfile_args(manifest_path: Path | None, lockfile: Path | None) -> list[str]:
    """Bind Cargo to the Cargo.lock that publish-loop hashed, overriding any inherited lockfile path."""
    resolved = resolve_lockfile(manifest_path, lockfile).resolve()
    return ["--config", f"resolver.lockfile-path={json.dumps(str(resolved))}"]


def cargo_publish(
    crate: str,
    version: str,
    expected_sha256: str,
    deadline: object,
    target_dir: Path | None = None,
    manifest_path: Path | None = None,
    lockfile: Path | None = None,
) -> None:
    validate_sha256(expected_sha256, "expected_sha256")
    m_args = ["--manifest-path", str(manifest_path)] if manifest_path is not None else []
    m_args += _pinned_lockfile_args(manifest_path, lockfile)
    env = {k: v for k, v in os.environ.items() if k != LOCKFILE_PATH_ENV}
    with tempfile.TemporaryDirectory(prefix="fraktor-pkg-") as tmp_dir:
        out_dir = target_dir if target_dir is not None else Path(tmp_dir)
        left = deadline.remaining()  # type: ignore[attr-defined]
        if left <= 0:
            raise Stop(f"deadline passed before packaging {crate}")
        pkg_cmd = [
            "cargo",
            "package",
            "--no-verify",
            "--locked",
            "--registry",
            "crates-io",
            "--target-dir",
            str(out_dir),
            *m_args,
            "-p",
            crate,
        ]
        try:
            pkg = subprocess.run(pkg_cmd, capture_output=True, text=True, timeout=left, check=False, env=env)
        except subprocess.TimeoutExpired as err:
            raise Stop(f"cargo package timed out for {crate}") from err
        if pkg.returncode != 0:
            raise Stop(f"cargo package failed for {crate}: {pkg.stderr.strip() or pkg.stdout.strip()}")
        archive = out_dir / "package" / f"{crate}-{version}.crate"
        digest = hashlib.sha256(read_regular(archive, f"{crate} archive")).hexdigest()
        if digest != expected_sha256:
            raise Stop(f"{archive} SHA-256 {digest} != manifest {expected_sha256}; aborting before upload")
    left = deadline.remaining()  # type: ignore[attr-defined]
    if left <= 0:
        raise Stop(f"deadline passed before publishing {crate}")
    cmd = ["cargo", "publish", "--no-verify", "--locked", "--registry", "crates-io", *m_args, "-p", crate]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=left, check=False, env=env)
    except subprocess.TimeoutExpired as err:
        raise Stop(
            f"cargo publish timed out for {crate}; upload may have succeeded, reconcile only and do not resend"
        ) from err
    if proc.returncode != 0:
        raise Stop(
            f"cargo publish failed for {crate}, reconcile before any further action: {proc.stderr.strip() or proc.stdout.strip()}"
        )
