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

Path dependencies are compared by the directory they resolve to. Member features add to
inherited workspace features, as Cargo does; feature lists compare as sets.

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


def _resolve_workspace_dep(name: str, spec: dict, workspace_deps: dict, repo_root: Path | None) -> dict:
    ws_spec = workspace_deps.get(name)
    if isinstance(ws_spec, str):
        merged: dict = {"version": ws_spec}
    elif isinstance(ws_spec, dict):
        merged = dict(ws_spec)
        if "path" in merged and repo_root is not None:
            merged["path"] = str((repo_root / merged["path"]).resolve())
    else:
        return dict(spec)
    for key, value in spec.items():
        if key == "features":
            merged["features"] = [*merged.get("features", []), *value]
        elif key != "workspace":
            merged[key] = value
    return merged


def normalized(
    table: dict, manifest: Path, dropped: set[str], workspace_deps: dict | None = None, repo_root: Path | None = None
) -> dict:
    """The dependency table without `dropped`, with workspace deps resolved and each path made absolute."""
    result = {}
    ws_deps = workspace_deps or {}
    for name, spec in table.items():
        if name in dropped:
            continue
        if isinstance(spec, dict) and spec.get("workspace") is True:
            spec = _resolve_workspace_dep(name, spec, ws_deps, repo_root)
        elif isinstance(spec, dict) and "path" in spec:
            spec = dict(spec)
            spec["path"] = str((manifest.parent / spec["path"]).resolve())
        if isinstance(spec, dict) and "path" in spec:
            # Local path deps carry a crates.io version in the product workspace,
            # while the standalone kernel-source-tests workspace is unpublished.
            spec = {k: v for k, v in spec.items() if k != "version"}
        if isinstance(spec, dict) and "features" in spec:
            spec = {**spec, "features": sorted(set(spec["features"]))}
        result[name] = spec
    return result


def differences(
    bundle: dict,
    copy: dict,
    bundle_path: Path,
    copy_path: Path,
    workspace_deps: dict | None = None,
    repo_root: Path | None = None,
) -> list[str]:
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
        normalized(bundle.get("dependencies", {}), bundle_path, KERNEL_ONLY_DEPENDENCIES, workspace_deps, repo_root),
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
                normalized(bundle_targets[target].get(kind, {}), bundle_path, set(), workspace_deps, repo_root),
                normalized(copy_targets[target].get(kind, {}), copy_path, set()),
            )
    compare(
        "[features]",
        {name: value for name, value in bundle.get("features", {}).items() if name not in KERNEL_ONLY_FEATURES},
        {name: value for name, value in copy.get("features", {}).items() if name not in COPY_ONLY_FEATURES},
    )
    compare(
        "[dev-dependencies]",
        normalized(
            bundle.get("dev-dependencies", {}), bundle_path, KERNEL_ONLY_DEV_DEPENDENCIES, workspace_deps, repo_root
        ),
        normalized(copy.get("dev-dependencies", {}), copy_path, COPY_ONLY_DEV_DEPENDENCIES),
    )
    return found


def _load_workspace_deps(repo_root: Path) -> dict:
    root_manifest = repo_root / "Cargo.toml"
    if not root_manifest.is_file():
        return {}
    parsed = tomllib.loads(root_manifest.read_text(encoding="utf-8"))
    workspace = parsed.get("workspace")
    deps = workspace.get("dependencies") if isinstance(workspace, dict) else None
    return deps if isinstance(deps, dict) else {}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[1])
    args = parser.parse_args(argv)
    bundle_path = args.repo / KERNEL
    copy_path = args.repo / COPY
    workspace_deps = _load_workspace_deps(args.repo)
    found = differences(
        tomllib.loads(bundle_path.read_text(encoding="utf-8")),
        tomllib.loads(copy_path.read_text(encoding="utf-8")),
        bundle_path,
        copy_path,
        workspace_deps=workspace_deps,
        repo_root=args.repo,
    )
    for line in found:
        print(line)
    print(f"kernel source tests manifest: {len(found)} difference(s)")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
