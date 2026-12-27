#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks that every fraktor crate that defines the execution host carries `links` (#999).

The kernel reaches the execution host, and under blocking-api the deadline
timer, through `extern "Rust"` symbols that exactly one crate of the final
binary defines (#931, design §2.8). When two crates define them, the linker
can keep one and drop the other without an error (#999), and the marker of
`define_execution_host!` (A2) compares only the host with the deadline timer,
so two hosts alone stay unseen. The repository keeps a second definer out by
structure: each crate that defines the symbols declares
`links = "fraktor_actor_execution_host"`, and Cargo refuses a graph with two
of them. This check keeps that structure:

- a crate whose sources define the symbols outside test code must declare
  `links`;
- a definition in test code links next to the crate's dependencies, so none
  of them, and not the crate itself, may declare `links` or define the
  symbols;
- the port declares and defines each symbol under one ABI tag, `abi_v<number>`,
  and never under the version of its crate, which may come up again and bring
  back the name of an incompatible ABI (#2882, #3295).

Every `.rs` file under the package's directory is read, whether a target
compiles it or not, and the modules are not resolved, so a file no build
reads still counts. Test code is a file under `tests/`, `benches/` or
`examples/`, or an item, inline module or file that a `cfg` in the same file
gates to tests; a `#[cfg(test)] mod tests;` in another file does not make the
file it names test code (execution_host_source.py).

A definition is an invocation of `define_execution_host!`, an `export_name`
naming either symbol, or a function so named with a body. The body of a
`macro_rules!` is not a definition: the crate that invokes the macro is.
Every package whose manifest is the root's or sits right under `crates/` or
`tools/` is checked; tools/execution-host-link-check builds the forbidden
shapes on purpose in workspaces below that.

What it cannot see: two definitions in one crate under cfgs that are not
exclusive, a macro of another crate that wraps `define_execution_host!`, and
definitions in crates outside the repository (#953).

Usage: python3 scripts/check_execution_host_definers.py [--root <dir>]
"""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from collections.abc import Sequence
from pathlib import Path

from execution_host_source import PREFIXES, definitions_in_package, linked_names
from workspace_crates import WorkspaceCrate, WorkspaceCratesError, load_workspace_crates

LINKS = "fraktor_actor_execution_host"

PORT = "fraktor-actor-port"

# Where the port declares the symbols and `define_execution_host!` names them.
PORT_SOURCE = "src/execution_host.rs"

# What follows the prefix of a symbol: the ABI tag, and an optional ending.
ABI_TAG = re.compile(r"(abi_v[1-9][0-9]*)(?:_[a-z][a-z_]*)?")

ROOT = Path(__file__).resolve().parent.parent


def manifests(root: Path, product_crates: Sequence[WorkspaceCrate] | None = None) -> list[Path]:
    """The package manifests the check covers."""
    resolved_root = root.resolve()
    crates = load_workspace_crates(resolved_root) if product_crates is None else product_crates
    listed: list[Path] = []
    seen: set[Path] = set()

    def add(path: Path) -> None:
        resolved = path.resolve()
        if resolved in seen or not resolved.is_file():
            return
        if "package" in tomllib.loads(resolved.read_text(encoding="utf-8")):
            seen.add(resolved)
            listed.append(resolved)

    add(resolved_root / "Cargo.toml")
    for crate in crates:
        add(crate.manifest_path)
    tools_dir = resolved_root / "tools"
    if tools_dir.is_dir():
        for path in sorted(tools_dir.glob("*/Cargo.toml")):
            add(path)
    return listed


def workspace_root(manifest: Path, data: dict) -> tuple[Path, dict] | None:
    """The manifest of the workspace the package belongs to, and its data."""
    if "workspace" in data:
        return manifest, data
    for directory in manifest.resolve().parent.parents:
        candidate = directory / "Cargo.toml"
        if candidate.exists():
            parsed = tomllib.loads(candidate.read_text(encoding="utf-8"))
            if "workspace" in parsed:
                return candidate, parsed
    return None


def path_dependencies(manifest: Path, data: dict, kinds: tuple[str, ...]) -> list[Path]:
    """The manifests of the path dependencies of the given kinds, targets
    included, and those inherited with `workspace = true`."""
    tables = [data]
    tables += list(data.get("target", {}).values())
    found = []
    for table in tables:
        for kind in kinds:
            for name, spec in table.get(kind, {}).items():
                if not isinstance(spec, dict):
                    continue
                if "path" in spec:
                    found.append((manifest.parent / spec["path"] / "Cargo.toml").resolve())
                elif spec.get("workspace") is True and (root := workspace_root(manifest, data)) is not None:
                    shared = root[1]["workspace"].get("dependencies", {})
                    inherited = shared.get(name)
                    if isinstance(inherited, dict) and "path" in inherited:
                        found.append((root[0].parent / inherited["path"] / "Cargo.toml").resolve())
    return found


class Package:
    """A package's manifest, its `links`, and where its sources define the host."""

    def __init__(self, manifest: Path, root: Path) -> None:
        self.manifest = manifest.resolve()
        self.data = tomllib.loads(manifest.read_text(encoding="utf-8"))
        self.name = self.data["package"]["name"]
        self.links = self.data["package"].get("links")
        self.where = self.manifest.parent.relative_to(root.resolve()).as_posix() or "."
        self.product, self.test = definitions_in_package(manifest.parent)


def closure(start: list[Path]) -> list[Path]:
    """The manifests the starting ones reach through normal and build path dependencies."""
    seen: list[Path] = []
    pending = list(start)
    while pending:
        manifest = pending.pop()
        if manifest in seen or not manifest.exists():
            continue
        seen.append(manifest)
        data = tomllib.loads(manifest.read_text(encoding="utf-8"))
        pending += path_dependencies(manifest, data, ("dependencies", "build-dependencies"))
    return seen


def abi_tag_violations(source: str) -> list[str]:
    """What is wrong with the names that the port's source gives the symbols."""
    found, tags = [], set()
    names = linked_names(source)
    for prefix in PREFIXES:
        declared = [name for attribute, name in names if attribute == "link_name" and name.startswith(prefix)]
        defined = [name for attribute, name in names if attribute == "export_name" and name.startswith(prefix)]
        if len(declared) != 1 or declared != defined:
            found.append(f"declares {declared} and defines {defined}, not one name for {prefix}*")
        for name in sorted({*declared, *defined}):
            tag = ABI_TAG.fullmatch(name.removeprefix(prefix))
            if tag is None:
                found.append(f"names {name}, which carries no ABI tag abi_v<number>")
            else:
                tags.add(tag[1])
    if len(tags) > 1:
        found.append(f"gives the symbols different ABI tags: {', '.join(sorted(tags))}")
    return found


def violations(root: Path) -> tuple[int, list[str]]:
    """The number of packages checked, and one line for each violation."""
    found = []
    product_crates = load_workspace_crates(root)
    packages = [Package(manifest, root) for manifest in manifests(root, product_crates)]
    for package in packages:
        if package.name == PORT:
            source = (package.manifest.parent / PORT_SOURCE).read_text(encoding="utf-8")
            found += [f"{package.where}/{PORT_SOURCE} ({PORT}) {line}" for line in abi_tag_violations(source)]
        if package.product and package.links != LINKS:
            found.append(
                f"{package.where} ({package.name}) defines the execution host at {', '.join(package.product)}"
                f' without links = "{LINKS}" in its Cargo.toml'
            )
        if not package.test:
            continue
        clashing = []
        if package.links == LINKS or package.product:
            clashing.append(package.name)
        kinds = ("dependencies", "dev-dependencies", "build-dependencies")
        for dependency in closure(path_dependencies(package.manifest, package.data, kinds)):
            other = Package(dependency, dependency.parent)
            if other.links == LINKS or other.product:
                clashing.append(other.name)
        if clashing:
            found.append(
                f"{package.where} ({package.name}) defines the execution host in a test at {', '.join(package.test)},"
                f" which links next to {', '.join(sorted(set(clashing)))} that defines it too"
            )
    return len(packages), found


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT, help="the repository root")
    arguments = parser.parse_args(argv)
    try:
        checked, found = violations(arguments.root.resolve())
    except WorkspaceCratesError as exc:
        print(f"ERROR {exc}", file=sys.stderr)
        return 1
    for line in found:
        print(f"ERROR {line}", file=sys.stderr)
    print(f"execution host definers: {checked} package(s) checked, {len(found)} violation(s)")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
