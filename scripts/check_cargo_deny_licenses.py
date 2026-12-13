#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run `cargo deny check licenses` against every tracked Cargo.lock (#2675)."""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG = "deny.toml"


def tracked_lockfiles(root: Path) -> list[Path]:
    """Return every tracked `*Cargo.lock` path relative to `root`, sorted."""
    output = subprocess.run(
        ["git", "-C", str(root), "ls-files", "-z", "--", "*Cargo.lock"], check=True, capture_output=True, text=True
    ).stdout
    return [Path(path) for path in sorted(p for p in output.split("\0") if p)]


def check_manifest(root: Path, config: Path, lockfile: Path) -> tuple[bool, str]:
    """Run `cargo deny check licenses` for the manifest beside `lockfile`."""
    manifest = root / lockfile.with_name("Cargo.toml")
    if not manifest.is_file():
        return False, f"missing manifest beside {lockfile}: {manifest}"
    result = subprocess.run(
        [
            "cargo",
            "deny",
            "--config",
            str(config),
            "--workspace",
            "--locked",
            "--manifest-path",
            str(manifest),
            "check",
            "licenses",
        ],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    output = "\n".join(part for part in (result.stdout.strip(), result.stderr.strip()) if part)
    return result.returncode == 0, output


def run_checks(root: Path, config: Path) -> int:
    """Check all tracked Cargo.lock files under `root` with `config`."""
    if shutil.which("cargo-deny") is None:
        sys.stderr.write(
            "error: 'cargo-deny' is not on PATH. Install cargo-deny 0.20.2 "
            "(e.g. `cargo install --locked cargo-deny@0.20.2`) and rerun.\n"
        )
        return 2
    if not config.is_file():
        sys.stderr.write(f"error: cargo-deny config not found: {config}\n")
        return 2

    lockfiles = tracked_lockfiles(root)
    if not lockfiles:
        sys.stderr.write(f"error: no tracked Cargo.lock files found under {root}\n")
        return 2

    failures = 0
    for lockfile in lockfiles:
        ok, output = check_manifest(root, config, lockfile)
        if ok:
            print(f"[OK] {lockfile.as_posix()}")
        else:
            failures += 1
            print(f"[FAIL] {lockfile.as_posix()}", file=sys.stderr)
            if output:
                print(output, file=sys.stderr)

    passed = len(lockfiles) - failures
    print(f"cargo-deny licenses: {passed}/{len(lockfiles)} Cargo.lock files ok")
    return 1 if failures else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT, help="repository root")
    parser.add_argument("--config", type=Path, default=None, help="path to deny.toml (default: <root>/deny.toml)")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    config = (args.config if args.config is not None else root / DEFAULT_CONFIG).resolve()
    return run_checks(root, config)


if __name__ == "__main__":
    sys.exit(main())
