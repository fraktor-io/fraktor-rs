#!/usr/bin/env python3
"""Checks that tools/kernel-source-tests builds the kernel crate as the workspace does.

`tools/kernel-source-tests` builds the kernel crate's source (crates/fraktor-actor-kernel/src/kernel)
as a library of its own, in a workspace of its own, so its unit tests link the test
host (#1021, #964, #931 S10). Its manifest copies the kernel crate's dependencies and
features; if the two drift, the tests build the kernel with other dependencies than
the product. This script compares the two manifests and lists every difference.

Allowed differences:
- the copy's `default` feature, which is empty;
- the copy's dev-dependency `kernel-test-host`, the host its tests link.

Path dependencies are compared by the directory they resolve to.

Usage:
    python3 scripts/check_kernel_source_tests_manifest.py [--repo <root>]
"""

from __future__ import annotations

import argparse
import sys
import tomllib
from pathlib import Path

KERNEL = Path("crates/fraktor-actor-kernel/Cargo.toml")
COPY = Path("tools/kernel-source-tests/Cargo.toml")

KERNEL_ONLY_DEPENDENCIES: set[str] = set()
KERNEL_ONLY_FEATURES: set[str] = set()
COPY_ONLY_FEATURES = {"default"}
KERNEL_ONLY_DEV_DEPENDENCIES: set[str] = set()
COPY_ONLY_DEV_DEPENDENCIES = {"kernel-test-host"}


def normalized(table: dict, manifest: Path, dropped: set[str]) -> dict:
    """The dependency table without `dropped`, with each path made absolute."""
    result = {}
    for name, spec in table.items():
        if name in dropped:
            continue
        if isinstance(spec, dict) and "path" in spec:
            spec = dict(spec)
            spec["path"] = str((manifest.parent / spec["path"]).resolve())
        result[name] = spec
    return result


def differences(bundle: dict, copy: dict, bundle_path: Path, copy_path: Path) -> list[str]:
    found = []

    def compare(label: str, left: dict, right: dict) -> None:
        for name in sorted(set(left) | set(right)):
            if name not in right:
                found.append(f"{label}: {name} is in the kernel crate but not in the copy")
            elif name not in left:
                found.append(f"{label}: {name} is in the copy but not in the kernel crate")
            elif left[name] != right[name]:
                found.append(f"{label}: {name} differs: kernel crate {left[name]!r}, copy {right[name]!r}")

    compare(
        "[dependencies]",
        normalized(bundle.get("dependencies", {}), bundle_path, KERNEL_ONLY_DEPENDENCIES),
        normalized(copy.get("dependencies", {}), copy_path, set()),
    )
    bundle_targets = bundle.get("target", {})
    copy_targets = copy.get("target", {})
    for target in sorted(set(bundle_targets) | set(copy_targets)):
        if target not in copy_targets:
            found.append(f"[target.{target!r}]: the table is in the kernel crate but not in the copy")
            continue
        if target not in bundle_targets:
            found.append(f"[target.{target!r}]: the table is in the copy but not in the kernel crate")
            continue
        for kind in ("dependencies", "dev-dependencies", "build-dependencies"):
            compare(
                f"[target.{target!r}.{kind}]",
                normalized(bundle_targets[target].get(kind, {}), bundle_path, set()),
                normalized(copy_targets[target].get(kind, {}), copy_path, set()),
            )
    compare(
        "[features]",
        {name: value for name, value in bundle.get("features", {}).items() if name not in KERNEL_ONLY_FEATURES},
        {name: value for name, value in copy.get("features", {}).items() if name not in COPY_ONLY_FEATURES},
    )
    compare(
        "[dev-dependencies]",
        normalized(bundle.get("dev-dependencies", {}), bundle_path, KERNEL_ONLY_DEV_DEPENDENCIES),
        normalized(copy.get("dev-dependencies", {}), copy_path, COPY_ONLY_DEV_DEPENDENCIES),
    )
    return found


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[1])
    args = parser.parse_args(argv)
    bundle_path = args.repo / KERNEL
    copy_path = args.repo / COPY
    found = differences(
        tomllib.loads(bundle_path.read_text(encoding="utf-8")),
        tomllib.loads(copy_path.read_text(encoding="utf-8")),
        bundle_path,
        copy_path,
    )
    for line in found:
        print(line)
    print(f"kernel source tests manifest: {len(found)} difference(s)")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
