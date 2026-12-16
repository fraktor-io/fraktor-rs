# SPDX-License-Identifier: Apache-2.0
"""Select all publishable crates from root workspace Cargo metadata."""

import json
import subprocess
from pathlib import Path

LIBRARY_KINDS = {"lib", "rlib", "dylib", "cdylib", "staticlib", "proc-macro"}


def offline_metadata(root: Path) -> dict:
    result = subprocess.run(
        ["cargo", "metadata", "--offline", "--no-deps", "--format-version", "1"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode:
        raise ValueError(f"cargo metadata failed: {result.stderr.strip()}")
    return json.loads(result.stdout)


def workspace_libraries(metadata: dict, error: type[Exception] = ValueError) -> dict[str, dict]:
    """Use location and target kind because publish is disabled until cutover and examples has a lib."""
    if not isinstance(metadata, dict) or not isinstance(metadata.get("packages"), list):
        raise error("cargo metadata must contain a 'packages' list")
    root = metadata.get("workspace_root")
    members = metadata.get("workspace_members")
    if (
        not isinstance(root, str)
        or not Path(root).is_absolute()
        or not isinstance(members, list)
        or not all(isinstance(m, str) for m in members)
    ):
        raise error("cargo metadata requires workspace_root and workspace_members")
    ids = set(members)
    if len(ids) != len(members):
        raise error("duplicate workspace member")
    seen = set()
    libraries = {}
    for pkg in metadata["packages"]:
        if not isinstance(pkg, dict) or not isinstance(pkg.get("id"), str):
            raise error("invalid package id in cargo metadata")
        if pkg["id"] not in ids:
            continue
        if pkg["id"] in seen:
            raise error(f"duplicate package id {pkg['id']!r}")
        seen.add(pkg["id"])
        name, manifest, targets = pkg.get("name"), pkg.get("manifest_path"), pkg.get("targets")
        if not isinstance(name, str) or not name or not isinstance(manifest, str) or not isinstance(targets, list):
            raise error("invalid workspace package metadata")
        path = Path(manifest)
        if not path.is_relative_to(root) or ".." in path.parts or path.name != "Cargo.toml":
            raise error(f"invalid workspace manifest path for {name}")
        if not path.is_relative_to(Path(root) / "crates"):
            continue
        if not targets or not all(
            isinstance(t, dict) and isinstance(t.get("kind"), list) and t["kind"] for t in targets
        ):
            raise error(f"invalid Cargo targets for {name}")
        if not any(kind in LIBRARY_KINDS for target in targets for kind in target["kind"]):
            continue
        if name in libraries:
            raise error(f"duplicate crate name {name!r}")
        libraries[name] = pkg
    if ids != seen:
        raise error("missing workspace member in cargo metadata")
    if not libraries:
        raise error("no workspace libraries under crates/")
    return libraries


def library_packages(metadata: dict, error: type[Exception] = ValueError) -> dict[str, dict]:
    """Require a nonempty crates.io plan closed over normal and build dependencies."""
    libraries = workspace_libraries(metadata, error)
    selected = {}
    for name, pkg in libraries.items():
        registries = pkg.get("publish", False)
        if registries is not None:
            if not isinstance(registries, list) or not all(isinstance(r, str) for r in registries):
                raise error(f"invalid or missing publish setting for {name}")
            if "crates-io" not in registries:
                continue
        selected[name] = pkg
    if not selected:
        raise error("no crates.io libraries selected")
    members = {p["name"] for p in metadata["packages"] if p["id"] in metadata["workspace_members"]}
    for name, pkg in selected.items():
        for dep in pkg.get("dependencies", []):
            if dep.get("kind") == "dev":
                continue
            target = dep["name"]
            if target not in selected and (target in members or dep.get("path")):
                raise error(f"{name} depends on private or excluded library {target}")
    return selected
