#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks declared crate dependencies in the product and kernel test workspaces (#930).

The kernel's domain crate declares no dependency of any kind on any crate (#1760): the whole crate is translated to Lean
with Charon and Aeneas. The stream, typed actor, persistence, and reserved remote domain crates do the same.

The classic actor crates never use the typed ones (#3425): `fraktor-actor-typed-kernel` is built on the kernel, never
the other way round. Only that crate may use `fraktor-actor-typed-domain` of the group `crates/actor-typed`.

The classic persistence crates never use the typed ones (#3410): an `EventSourcedBehavior` is built on the classic
journal and snapshot store, never the other way round. Only `fraktor-persistence-typed-kernel` may use
`fraktor-persistence-typed-domain`. The test kit may use the typed kernel.
Likewise, no crate of `crates/stream/` uses one of `crates/stream-typed/` (#3426).

The stream kernel and its std adaptor take no new external crate, the compression codecs live in their own adaptor
crates with only their approved codec crate (#1900, owner approval), and no stream crate uses `parking_lot`. The
bundle's integration tests may declare the codecs as reference implementations.

The port, the kernel and the kernel's test packages also declare no logging facade (#1219): the kernel only publishes
log events, and the logger that hands them to `tracing` lives in the bundle. The reserved remote kernel follows the same
rule, and the remote port has no dependencies.

The cluster crates are registered before they exist (#884). `crate-boundary-domain` decides on their
registration and their dependency directions, `tools/lean/tooling/CrateBoundary/ClusterFamily.lean` proves
the decisions, and this script asks them through `xtask cluster-boundary`.

Cargo reports declarations even when their feature or target is inactive and when no Rust source uses them. The kernel
test workspace resolves dependencies so the same check can examine its separate execution host package.

Usage:
    python3 scripts/check_crate_dependencies.py                    # both workspaces
    python3 scripts/check_crate_dependencies.py --metadata <file>  # saved root workspace metadata
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

if __package__:
    from .check_crate_dependencies_rules import ALLOWED, KERNEL_TEST_ALLOWED, violations
else:
    from check_crate_dependencies_rules import ALLOWED, KERNEL_TEST_ALLOWED, violations

ROOT = Path(__file__).resolve().parents[1]
# The findings of `xtask cluster-boundary`, with the text of each.
CLUSTER_REASONS = {
    "wrong-direction": "depends on",
    "logging-facade": "depends on the logging facade",
    "external-crate": "depends on the external crate",
}


class ClusterVerdictError(Exception):
    """`xtask cluster-boundary` gave no verdict."""


def judge_cluster(packages: list[dict]) -> list[dict]:
    """Ask the proved verdicts of `crate-boundary-domain` for each package, in one call."""
    command = ["cargo", "run", "--quiet", "--locked", "--manifest-path", str(ROOT / "tools/xtask/Cargo.toml")]
    command += ["-p", "xtask", "--", "cluster-boundary"]
    completed = subprocess.run(command, input=json.dumps(packages), capture_output=True, text=True, check=False)
    if completed.returncode != 0:
        raise ClusterVerdictError(completed.stderr.strip() or f"xtask exited {completed.returncode}")
    try:
        judged = json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        raise ClusterVerdictError(f"xtask printed no JSON: {exc}") from exc
    if not isinstance(judged, list) or len(judged) != len(packages):
        raise ClusterVerdictError(f"xtask must print {len(packages)} verdicts")
    return judged


def cluster_violations(metadata: dict) -> tuple[list[str], set[str]]:
    """Returns the lines of the cluster family, and its registered names, which only its verdicts judge."""
    found = []
    registered = set()
    for package, judged in zip(metadata["packages"], judge_cluster(metadata["packages"]), strict=True):
        name = package["name"]
        if judged["family"] == "registered":
            registered.add(name)
        elif judged["family"] == "unregistered":
            found.append(f"{name} is not a registered crate of the cluster family")
        for finding in judged["findings"]:
            dependency = package["dependencies"][finding["dependency"]]
            kind = dependency.get("kind") or "normal"
            suffix = f" for {dependency['target']}" if dependency.get("target") else ""
            found.append(f"{name} {CLUSTER_REASONS[finding['reason']]} {dependency['name']} ({kind}){suffix}")
    return found, registered


def all_violations(metadata: dict, allowed: dict[str, set[str]] = ALLOWED) -> tuple[list[str], int]:
    """Returns the lines of the tables and of the cluster family, sorted, and how many crates they judged."""
    found, registered = cluster_violations(metadata)
    checked = sum(package["name"] in allowed or package["name"] in registered for package in metadata["packages"])
    return sorted({*found, *violations(metadata, allowed, registered)}), checked


def cargo_metadata(*flags: str) -> dict:
    result = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", *flags],
        cwd=Path(__file__).resolve().parents[1],
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    )
    return json.loads(result.stdout)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--metadata", type=Path, help="check saved root workspace metadata only")
    args = parser.parse_args(argv)
    if args.metadata is None:
        metadata = cargo_metadata("--no-deps")
    else:
        metadata = json.loads(args.metadata.read_text(encoding="utf-8"))
    try:
        found, checked = all_violations(metadata)
        if args.metadata is None and not found:
            test_metadata = cargo_metadata(
                "--locked", "--all-features", "--manifest-path", "tools/kernel-source-tests/Cargo.toml"
            )
            found, checked_tests = all_violations(test_metadata, KERNEL_TEST_ALLOWED)
            checked += checked_tests
    except ClusterVerdictError as exc:
        print(f"ERROR no verdict on the cluster family: {exc}", file=sys.stderr)
        return 1
    for line in found:
        print(f"ERROR {line}", file=sys.stderr)
    print(f"crate dependencies: {checked} crate(s) checked, {len(found)} violation(s)")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
