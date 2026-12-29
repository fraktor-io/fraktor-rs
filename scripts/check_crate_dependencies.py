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
from collections.abc import Collection
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PORT = "fraktor-actor-port"
ADAPTOR_EMBASSY = "fraktor-actor-adaptor-embassy"
ADAPTOR_STD = "fraktor-actor-adaptor-std"
ADAPTOR_TOKIO = "fraktor-actor-adaptor-tokio"
ADAPTOR_WASM = "fraktor-actor-adaptor-wasm"
KERNEL = "fraktor-actor-kernel"
KERNEL_DOMAIN = "fraktor-actor-domain"
CONFIG_KERNEL = "fraktor-config-kernel"
BUNDLE = "fraktor-actor"
TYPED_BUNDLE = "fraktor-actor-typed"
TYPED = "fraktor-actor-typed-kernel"
TYPED_DOMAIN = "fraktor-actor-typed-domain"
EDGE_DOMAIN = "fraktor-edge-domain"
EDGE_PORT = "fraktor-edge-port"
EDGE_KERNEL = "fraktor-edge-kernel"
EDGE_ADAPTOR_TOKIO = "fraktor-edge-adaptor-tokio"
EDGE_BUNDLE = "fraktor-edge"
STREAM_DOMAIN = "fraktor-stream-domain"
STREAM_KERNEL = "fraktor-stream-kernel"
STREAM_TESTKIT = "fraktor-stream-testkit"
STREAM_TYPED = "fraktor-stream-typed-kernel"
STREAM_TYPED_BUNDLE = "fraktor-stream-typed"
REMOTE_PORT = "fraktor-remote-port"
REMOTE_ADAPTOR_STD = "fraktor-remote-adaptor-std"
REMOTE_ADAPTOR_TOKIO = "fraktor-remote-adaptor-tokio"
REMOTE_DOMAIN = "fraktor-remote-domain"
REMOTE_KERNEL = "fraktor-remote-kernel"
REMOTE_BUNDLE = "fraktor-remote"
REMOTE_TESTKIT = "fraktor-remote-testkit"
STREAM_PORT = "fraktor-stream-port"
STREAM_ADAPTOR_STD = "fraktor-stream-adaptor-std"
STREAM_ADAPTOR_TOKIO = "fraktor-stream-adaptor-tokio"
STREAM_ADAPTOR_DEFLATE = "fraktor-stream-adaptor-deflate"
STREAM_ADAPTOR_ZSTD = "fraktor-stream-adaptor-zstd"
STREAM_BUNDLE = "fraktor-stream"
PERSISTENCE_PORT = "fraktor-persistence-port"
PERSISTENCE_DOMAIN = "fraktor-persistence-domain"
PERSISTENCE_KERNEL = "fraktor-persistence-kernel"
PERSISTENCE_QUERY = "fraktor-persistence-query"
PERSISTENCE_ADAPTOR_STD = "fraktor-persistence-adaptor-std"
PERSISTENCE_TCK = "fraktor-persistence-tck"
PERSISTENCE_TESTKIT = "fraktor-persistence-testkit"
PERSISTENCE_BUNDLE = "fraktor-persistence"
PERSISTENCE_TYPED_DOMAIN = "fraktor-persistence-typed-domain"
PERSISTENCE_TYPED = "fraktor-persistence-typed-kernel"
PERSISTENCE_TYPED_BUNDLE = "fraktor-persistence-typed"
TESTKIT = "fraktor-testkit"
TESTKIT_ITF = "fraktor-testkit-itf"
TESTKIT_PBT = "fraktor-testkit-pbt"
TESTKIT_TYPED = "fraktor-testkit-typed"
KERNEL_TESTS = "kernel-source-tests"
KERNEL_TEST_HOST = "kernel-test-host"

# The remote crates enter the workspace in stages (docs/design/remote-port-plan.md:27).
REMOTE_ALLOWED = {
    REMOTE_PORT: set(),
    # The settings of the TLS engines are judged in the domain (#457).
    REMOTE_ADAPTOR_STD: {REMOTE_PORT, REMOTE_DOMAIN},
    REMOTE_ADAPTOR_TOKIO: {REMOTE_PORT},
    REMOTE_DOMAIN: set(),
    # The parser reads a `Config` that arrives in a message (`WireConfig.scala`).
    REMOTE_KERNEL: {REMOTE_PORT, REMOTE_DOMAIN, PORT, KERNEL, KERNEL_DOMAIN, STREAM_KERNEL, STREAM_PORT, CONFIG_KERNEL},
    REMOTE_BUNDLE: {
        REMOTE_PORT,
        REMOTE_KERNEL,
        REMOTE_ADAPTOR_STD,
        REMOTE_ADAPTOR_TOKIO,
        BUNDLE,
        CONFIG_KERNEL,
        "fraktor-stream",
    },
    # The controller and the barriers of a multi-node test are actors (`Conductor.scala:436-692`, #459).
    REMOTE_TESTKIT: {REMOTE_PORT, REMOTE_KERNEL, KERNEL, KERNEL_DOMAIN, BUNDLE, "fraktor-testkit"},
}
REMOTE_PREREQUISITES = set().union(*REMOTE_ALLOWED.values()).difference(REMOTE_ALLOWED)
ALLOWED = {
    PORT: set(),
    ADAPTOR_EMBASSY: {PORT, KERNEL},
    # The workers ask the kernel domain which queue is next (#101) and when to yield (#2298).
    ADAPTOR_STD: {PORT, KERNEL_DOMAIN},
    ADAPTOR_TOKIO: {PORT, KERNEL_DOMAIN},
    ADAPTOR_WASM: {PORT, KERNEL},
    KERNEL_DOMAIN: set(),
    KERNEL: {PORT, KERNEL_DOMAIN},
    BUNDLE: {PORT, KERNEL, ADAPTOR_EMBASSY, ADAPTOR_STD, ADAPTOR_TOKIO, ADAPTOR_WASM},
    # The bundle starts typed systems on the runtimes of the actor bundle, and names the setups of the kernel (#3425).
    TYPED_BUNDLE: {BUNDLE, KERNEL, TYPED},
    TYPED: {PORT, KERNEL, KERNEL_DOMAIN, TYPED_DOMAIN},
    TYPED_DOMAIN: set(),
    EDGE_DOMAIN: set(),
    EDGE_PORT: set(),
    EDGE_KERNEL: {EDGE_DOMAIN, EDGE_PORT, KERNEL_DOMAIN},
    # The gateway is an actor that hosts the edge kernel (#2068).
    EDGE_ADAPTOR_TOKIO: {EDGE_DOMAIN, EDGE_PORT, EDGE_KERNEL, KERNEL},
    # The bundle wires the Tokio gateway adaptor under features `gateway,tokio` (#2068).
    EDGE_BUNDLE: {EDGE_DOMAIN, EDGE_PORT, EDGE_KERNEL, EDGE_ADAPTOR_TOKIO, KERNEL},
    STREAM_DOMAIN: set(),
    STREAM_PORT: set(),
    STREAM_KERNEL: {PORT, KERNEL, STREAM_DOMAIN, STREAM_PORT},
    STREAM_ADAPTOR_STD: {STREAM_PORT},
    STREAM_ADAPTOR_TOKIO: {STREAM_PORT},
    STREAM_ADAPTOR_DEFLATE: {STREAM_PORT},
    STREAM_ADAPTOR_ZSTD: {STREAM_PORT},
    # The bundle wires the adaptors into the kernel stages and names `ByteString` from the actor kernel and the
    # zstd limits from the stream domain (#1900).
    STREAM_BUNDLE: {
        KERNEL,
        CONFIG_KERNEL,
        STREAM_KERNEL,
        STREAM_DOMAIN,
        STREAM_PORT,
        STREAM_ADAPTOR_STD,
        STREAM_ADAPTOR_DEFLATE,
        STREAM_ADAPTOR_ZSTD,
    },
    STREAM_TESTKIT: {STREAM_KERNEL, BUNDLE},
    # The typed and classic actor sinks share TerminalSignal from the stream domain.
    STREAM_TYPED: {KERNEL, TYPED, STREAM_KERNEL, STREAM_DOMAIN},
    # The bundle puts the settings that `fraktor-stream` reads under the typed materializers (#3426).
    STREAM_TYPED_BUNDLE: {KERNEL, TYPED, CONFIG_KERNEL, STREAM_KERNEL, STREAM_BUNDLE, STREAM_TYPED},
    TESTKIT: {PORT, KERNEL, KERNEL_DOMAIN, ADAPTOR_STD, BUNDLE},
    # As actor-testkit-typed depends on testkit in Pekko's build.sbt (owner, 2026-12-07, #1728).
    TESTKIT_ITF: set(),
    TESTKIT_PBT: set(),
    TESTKIT_TYPED: {PORT, KERNEL, KERNEL_DOMAIN, TYPED, BUNDLE, TESTKIT},
    PERSISTENCE_DOMAIN: set(),
    PERSISTENCE_KERNEL: {PORT, KERNEL, PERSISTENCE_PORT, PERSISTENCE_DOMAIN},
    PERSISTENCE_QUERY: {KERNEL, STREAM_KERNEL, PERSISTENCE_PORT, PERSISTENCE_DOMAIN},
    # Both crates implement `TaskExecutor`, whose `execute` returns the `ExecutionFailure` of the port (#3040).
    PERSISTENCE_ADAPTOR_STD: {PORT, KERNEL, PERSISTENCE_PORT, PERSISTENCE_KERNEL, PERSISTENCE_DOMAIN},
    # The conformance suites of the plugins start an actor system (`JournalSpec.scala:60`). They never use the test kit,
    # which runs them on its own plugins in its tests (`build.sbt:340-353`, #3684).
    PERSISTENCE_TCK: {PORT, KERNEL, ADAPTOR_STD, BUNDLE, PERSISTENCE_PORT, PERSISTENCE_KERNEL},
    # `persistence-testkit` depends on `persistenceTyped`, `testkit` and `actorTestkitTyped` (`build.sbt:348-353`).
    PERSISTENCE_TESTKIT: {KERNEL, BUNDLE, TYPED, TESTKIT_TYPED}
    | {PERSISTENCE_PORT, PERSISTENCE_KERNEL, PERSISTENCE_DOMAIN, PERSISTENCE_TYPED},
    PERSISTENCE_TYPED_DOMAIN: set(),
    PERSISTENCE_TYPED: {PORT, KERNEL, TYPED, PERSISTENCE_PORT, PERSISTENCE_KERNEL, PERSISTENCE_DOMAIN}
    | {PERSISTENCE_TYPED_DOMAIN},
    # The bundle takes the storage plugins from the classic bundle and never names a domain crate (#3427).
    PERSISTENCE_TYPED_BUNDLE: {PERSISTENCE_BUNDLE, PERSISTENCE_PORT, PERSISTENCE_KERNEL, PERSISTENCE_TYPED},
    **REMOTE_ALLOWED,
}
KERNEL_TEST_ALLOWED = {KERNEL_TESTS: {PORT, KERNEL_DOMAIN}, KERNEL_TEST_HOST: {PORT}}
DEV_ONLY = {
    ADAPTOR_EMBASSY: {TESTKIT_ITF},
    ADAPTOR_STD: {TESTKIT_ITF},
    ADAPTOR_TOKIO: {TESTKIT_ITF},
    BUNDLE: {"fraktor-testkit", TESTKIT_ITF, TESTKIT_PBT},
    KERNEL: {TESTKIT_ITF, TESTKIT_PBT},
    # The test of the caller's prerequisites counts the locks that the std adaptor makes.
    TYPED_BUNDLE: {ADAPTOR_STD, PORT, TESTKIT},
    TYPED: {TESTKIT_ITF},
    TESTKIT: {TESTKIT_ITF},
    TESTKIT_TYPED: {TESTKIT_ITF},
    EDGE_KERNEL: {TESTKIT_ITF},
    # The replay of the hub runs its actors on an executor of its own, whose trait is in the port.
    EDGE_ADAPTOR_TOKIO: {BUNDLE, PORT, TESTKIT_ITF},
    EDGE_BUNDLE: {BUNDLE},
    STREAM_KERNEL: {BUNDLE, TESTKIT_ITF},
    # A test hands a connection to the stage of the kernel, which needs the locks of the actor bundle.
    STREAM_ADAPTOR_TOKIO: {BUNDLE, STREAM_KERNEL, TESTKIT_ITF},
    # The multi-thread hub contract replay runs its actors on a counting executor and a mailbox of its own, whose
    # traits (`DispatcherExecutor`, `LockFactory`) are in the port (#2792).
    STREAM_BUNDLE: {BUNDLE, PORT, STREAM_TESTKIT, TESTKIT_ITF, TESTKIT_PBT},
    # The specs start the actor system that hosts their streams (`StreamSpec.scala:30-44`).
    # The probe replay reads cached Quint traces through the ITF testkit.
    STREAM_TESTKIT: {KERNEL, TESTKIT_ITF},
    # The typed source and sink tests replay cached Quint traces through the ITF testkit.
    STREAM_TYPED: {BUNDLE, STREAM_TESTKIT, "fraktor-testkit", TESTKIT_TYPED, TESTKIT_ITF},
    STREAM_TYPED_BUNDLE: {BUNDLE, STREAM_TESTKIT, TESTKIT_TYPED},
    # The codec-only port of CompressionWithoutZstdSpec runs the kernel stages on the deflate adaptor alone.
    STREAM_ADAPTOR_DEFLATE: {KERNEL, STREAM_KERNEL, BUNDLE, STREAM_TESTKIT},
    KERNEL_TESTS: {KERNEL_TEST_HOST, TESTKIT_ITF, TESTKIT_PBT},
    REMOTE_KERNEL: {REMOTE_TESTKIT, TESTKIT_ITF},
    REMOTE_TESTKIT: {TESTKIT_ITF},
    # The test of the configured allow list starts an actor system with the serializers of remoting.
    # The replay of the TLS contract runs on both adaptors, which only the bundle sees.
    # The replay of a connection runs its flow on both adaptors as well.
    # The test of the outbound streams names them by the `StreamId` of the remote domain (#2802).
    REMOTE_BUNDLE: {KERNEL, REMOTE_DOMAIN, STREAM_KERNEL, TESTKIT_ITF},
    PERSISTENCE_KERNEL: {BUNDLE, ADAPTOR_STD, TESTKIT, TESTKIT_ITF},
    PERSISTENCE_QUERY: {BUNDLE, PERSISTENCE_TCK, PERSISTENCE_TESTKIT, TESTKIT, TESTKIT_ITF}
    | {STREAM_BUNDLE, STREAM_TESTKIT},
    # The projection tests of the file and in-memory read journals run the public queries as streams (#952).
    PERSISTENCE_ADAPTOR_STD: {BUNDLE, ADAPTOR_STD, PERSISTENCE_TCK, PERSISTENCE_TESTKIT, TESTKIT, TESTKIT_ITF}
    | {PERSISTENCE_QUERY, STREAM_KERNEL, STREAM_TESTKIT},
    PERSISTENCE_TESTKIT: {ADAPTOR_STD, PERSISTENCE_QUERY, PERSISTENCE_TCK, STREAM_KERNEL, STREAM_TESTKIT, TESTKIT},
    PERSISTENCE_TYPED: {BUNDLE, PERSISTENCE_TESTKIT, TESTKIT_TYPED, TESTKIT_ITF},
    PERSISTENCE_TYPED_BUNDLE: {BUNDLE, ADAPTOR_STD, KERNEL, TYPED, PERSISTENCE_TESTKIT, TESTKIT_TYPED},
}
# The only external crates these packages may take outside their tests (#1900).
EXTERNAL_ALLOWED = {
    ADAPTOR_EMBASSY: {"critical-section", "embassy-time", "portable-atomic"},
    ADAPTOR_WASM: set(),
    EDGE_KERNEL: set(),
    # `tokio-tungstenite` speaks WebSocket through the `Sink` and `Stream` traits of `futures-util` (#2068).
    EDGE_ADAPTOR_TOKIO: {"futures-util", "rustls", "tokio", "tokio-rustls", "tokio-tungstenite"},
    EDGE_BUNDLE: {"tokio"},
    STREAM_KERNEL: {"portable-atomic", "portable-atomic-util", "spin"},
    STREAM_ADAPTOR_STD: set(),
    STREAM_ADAPTOR_TOKIO: {"tokio"},
    STREAM_ADAPTOR_DEFLATE: {"miniz_oxide"},
    STREAM_ADAPTOR_ZSTD: {"zstd"},
    STREAM_TYPED: set(),
    STREAM_TYPED_BUNDLE: set(),
}
STREAM_CODECS = {"miniz_oxide", "zstd"}
STREAM_PACKAGES = {
    STREAM_DOMAIN,
    STREAM_KERNEL,
    STREAM_PORT,
    STREAM_ADAPTOR_STD,
    STREAM_ADAPTOR_TOKIO,
    STREAM_ADAPTOR_DEFLATE,
    STREAM_ADAPTOR_ZSTD,
    STREAM_BUNDLE,
    STREAM_TESTKIT,
    STREAM_TYPED,
    STREAM_TYPED_BUNDLE,
}
# The findings of `xtask cluster-boundary`, with the text of each.
CLUSTER_REASONS = {
    "wrong-direction": "depends on",
    "logging-facade": "depends on the logging facade",
    "external-crate": "depends on the external crate",
}
LOGGING_FACADES = {"log", "tracing", "tracing-core", "tracing-log", "tracing-subscriber"}
FACADE_FREE = {
    PORT,
    KERNEL,
    EDGE_DOMAIN,
    EDGE_PORT,
    EDGE_KERNEL,
    STREAM_KERNEL,
    STREAM_PORT,
    STREAM_TYPED,
    REMOTE_KERNEL,
    KERNEL_TESTS,
    KERNEL_TEST_HOST,
}
DEPENDENCY_FREE = {
    KERNEL_DOMAIN,
    EDGE_DOMAIN,
    EDGE_PORT,
    STREAM_DOMAIN,
    STREAM_PORT,
    TYPED_DOMAIN,
    REMOTE_DOMAIN,
    REMOTE_PORT,
    TESTKIT_PBT,
    PERSISTENCE_DOMAIN,
    PERSISTENCE_TYPED_DOMAIN,
}
# Enforce the actor, edge, remote, and persistence domain boundaries for packages without an allowlist.
DOMAIN_USERS = {
    KERNEL_DOMAIN: {KERNEL, KERNEL_TESTS, EDGE_KERNEL},
    TYPED_DOMAIN: {TYPED},
    EDGE_DOMAIN: {EDGE_KERNEL, EDGE_ADAPTOR_TOKIO, EDGE_BUNDLE},
    REMOTE_DOMAIN: {REMOTE_KERNEL, REMOTE_ADAPTOR_STD},
    PERSISTENCE_DOMAIN: {PERSISTENCE_KERNEL},
    PERSISTENCE_TYPED_DOMAIN: {PERSISTENCE_TYPED},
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


def violations(
    metadata: dict, allowed: dict[str, set[str]] = ALLOWED, judged_elsewhere: Collection[str] = ()
) -> list[str]:
    """Returns one line for each dependency that the tables forbid, sorted."""
    found = []
    for package in metadata["packages"]:
        name = package["name"]
        if name in judged_elsewhere:
            continue
        if name not in allowed:
            forbidden = {domain for domain, users in DOMAIN_USERS.items() if name not in users}
            if name in REMOTE_PREREQUISITES:
                forbidden.update(REMOTE_ALLOWED)
            found.extend(
                f"{name} depends on {dependency['name']} ({dependency.get('kind') or 'normal'})"
                for dependency in package["dependencies"]
                if dependency["name"] in forbidden
            )
            continue
        for dependency in package["dependencies"]:
            target = dependency["name"]
            kind = dependency.get("kind") or "normal"
            local = dependency.get("path") is not None or target.startswith("fraktor-") or target in KERNEL_TEST_ALLOWED
            platform = dependency.get("target")
            suffix = f" for {platform}" if platform else ""
            if name in DEPENDENCY_FREE or (name in REMOTE_ALLOWED and target == "parking_lot"):
                found.append(f"{name} depends on {target} ({kind}){suffix}")
                continue
            if not local:
                restrict_external = name in EXTERNAL_ALLOWED and kind != "dev"
                restrict_codec = (
                    name in STREAM_PACKAGES and target in STREAM_CODECS and (name, kind) != (STREAM_BUNDLE, "dev")
                )
                if name in FACADE_FREE and target in LOGGING_FACADES:
                    found.append(f"{name} depends on the logging facade {target} ({kind}){suffix}")
                elif name in STREAM_PACKAGES and target == "parking_lot":
                    found.append(f"{name} depends on {target} ({kind}){suffix}")
                elif (restrict_external or restrict_codec) and target not in EXTERNAL_ALLOWED.get(name, ()):
                    found.append(f"{name} depends on the external crate {target} ({kind}){suffix}")
                continue
            if target in allowed[name] or (kind == "dev" and target in DEV_ONLY.get(name, ())):
                continue
            found.append(f"{name} depends on {target} ({kind}){suffix}")
    missing = set(allowed) - REMOTE_ALLOWED.keys() - {package["name"] for package in metadata["packages"]}
    found.extend(f"{name} is missing from Cargo metadata" for name in missing)
    return sorted(found)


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
