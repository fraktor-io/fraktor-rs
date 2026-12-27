#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks declared crate dependencies in the product and kernel test workspaces (#930).

The kernel's domain crate declares no dependency at all, of any kind and on
any crate (#1760): the whole crate is translated to Lean with Charon and Aeneas.
The stream, typed actor, and reserved remote domain crates do the same.

The stream kernel and its std adaptor take no new external crate, the compression codecs
live in their own adaptor crates with only their approved codec crate (#1900, owner approval
owner approval), and no stream crate uses `parking_lot`. The bundle's integration tests
may declare the codecs as reference implementations.

The port, the kernel and the kernel's test packages also declare no logging
facade (#1219): the kernel only publishes log events, and the logger that
hands them to `tracing` lives in the bundle.
The reserved remote kernel follows the same rule, and the remote port has no dependencies.

The cluster crates are registered before they exist (#884). Each one is checked from the pull request
that adds it, and a crate with a name of the family that is not registered fails.

Cargo reports declarations even when their feature or target is inactive and
when no Rust source uses them. The kernel test workspace resolves dependencies
so the same check can examine its separate execution host package.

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

PORT = "fraktor-actor-port"
ADAPTOR_EMBASSY = "fraktor-actor-adaptor-embassy"
ADAPTOR_STD = "fraktor-actor-adaptor-std"
ADAPTOR_TOKIO = "fraktor-actor-adaptor-tokio"
ADAPTOR_WASM = "fraktor-actor-adaptor-wasm"
KERNEL = "fraktor-actor-kernel"
KERNEL_DOMAIN = "fraktor-actor-kernel-domain"
CONFIG_KERNEL = "fraktor-config-kernel"
BUNDLE = "fraktor-actor"
TYPED = "fraktor-actor-typed"
TYPED_DOMAIN = "fraktor-actor-typed-domain"
EDGE_DOMAIN = "fraktor-edge-domain"
EDGE_PORT = "fraktor-edge-port"
EDGE_KERNEL = "fraktor-edge-kernel"
EDGE_ADAPTOR_TOKIO = "fraktor-edge-adaptor-tokio"
EDGE_BUNDLE = "fraktor-edge"
STREAM_KERNEL_DOMAIN = "fraktor-stream-kernel-domain"
STREAM_KERNEL = "fraktor-stream-kernel"
STREAM_TESTKIT = "fraktor-stream-testkit"
STREAM_TYPED = "fraktor-stream-typed"
REMOTE_PORT = "fraktor-remote-port"
REMOTE_ADAPTOR_STD = "fraktor-remote-adaptor-std"
REMOTE_ADAPTOR_TOKIO = "fraktor-remote-adaptor-tokio"
REMOTE_KERNEL_DOMAIN = "fraktor-remote-kernel-domain"
REMOTE_KERNEL = "fraktor-remote-kernel"
REMOTE_BUNDLE = "fraktor-remote"
REMOTE_TESTKIT = "fraktor-remote-testkit"
COORDINATION = "fraktor-coordination"
CLUSTER_DOMAIN = "fraktor-cluster-domain"
CLUSTER_KERNEL = "fraktor-cluster-kernel"
CLUSTER_BUNDLE = "fraktor-cluster"
CLUSTER_TOOLS = "fraktor-cluster-tools"
CLUSTER_TYPED = "fraktor-cluster-typed"
DDATA_DOMAIN = "fraktor-distributed-data-domain"
DDATA_PORT = "fraktor-distributed-data-port"
DDATA_KERNEL = "fraktor-distributed-data-kernel"
DDATA_ADAPTOR_LMDB = "fraktor-distributed-data-adaptor-lmdb"
DDATA_BUNDLE = "fraktor-distributed-data"
SHARDING_DOMAIN = "fraktor-cluster-sharding-domain"
SHARDING_KERNEL = "fraktor-cluster-sharding-kernel"
SHARDING_BUNDLE = "fraktor-cluster-sharding"
SHARDING_TYPED = "fraktor-cluster-sharding-typed"
STREAM_PORT = "fraktor-stream-port"
STREAM_ADAPTOR_STD = "fraktor-stream-adaptor-std"
STREAM_ADAPTOR_DEFLATE = "fraktor-stream-adaptor-deflate"
STREAM_ADAPTOR_ZSTD = "fraktor-stream-adaptor-zstd"
STREAM_BUNDLE = "fraktor-stream"
TESTKIT = "fraktor-testkit"
TESTKIT_ITF = "fraktor-testkit-itf"
TESTKIT_PBT = "fraktor-testkit-pbt"
TESTKIT_TYPED = "fraktor-testkit-typed"
KERNEL_TESTS = "kernel-source-tests"
KERNEL_TEST_HOST = "kernel-test-host"

# The remote crates enter the workspace in stages (docs/design/remote-port-plan.md:27).
REMOTE_ALLOWED = {
    REMOTE_PORT: set(),
    REMOTE_ADAPTOR_STD: {REMOTE_PORT},
    REMOTE_ADAPTOR_TOKIO: {REMOTE_PORT},
    REMOTE_KERNEL_DOMAIN: set(),
    # The parser reads a `Config` that arrives in a message (`WireConfig.scala`).
    REMOTE_KERNEL: {
        REMOTE_PORT,
        REMOTE_KERNEL_DOMAIN,
        PORT,
        KERNEL,
        KERNEL_DOMAIN,
        STREAM_KERNEL,
        STREAM_PORT,
        CONFIG_KERNEL,
    },
    REMOTE_BUNDLE: {
        REMOTE_PORT,
        REMOTE_KERNEL,
        REMOTE_ADAPTOR_STD,
        REMOTE_ADAPTOR_TOKIO,
        BUNDLE,
        CONFIG_KERNEL,
        "fraktor-stream",
    },
    REMOTE_TESTKIT: {REMOTE_PORT, REMOTE_KERNEL, "fraktor-testkit"},
}
ACTOR_KERNEL_LAYER = {PORT, KERNEL, KERNEL_DOMAIN}
# The cluster crates enter the workspace one by one (docs/design/cluster-port-plan.md section 2).
CLUSTER_ALLOWED = {
    COORDINATION: ACTOR_KERNEL_LAYER,
    CLUSTER_DOMAIN: set(),
    # The join check sends, parses and compares a `Config` (`JoinConfigCompatChecker.scala:40`, #884).
    CLUSTER_KERNEL: {*ACTOR_KERNEL_LAYER, CLUSTER_DOMAIN, COORDINATION, REMOTE_KERNEL, CONFIG_KERNEL},
    CLUSTER_BUNDLE: {CLUSTER_KERNEL, COORDINATION, KERNEL, BUNDLE, REMOTE_KERNEL, REMOTE_BUNDLE, CONFIG_KERNEL},
    CLUSTER_TOOLS: {*ACTOR_KERNEL_LAYER, CLUSTER_DOMAIN, CLUSTER_KERNEL, COORDINATION, REMOTE_KERNEL},
    DDATA_DOMAIN: set(),
    DDATA_PORT: set(),
    DDATA_KERNEL: {*ACTOR_KERNEL_LAYER, CLUSTER_DOMAIN, CLUSTER_KERNEL, REMOTE_KERNEL, DDATA_DOMAIN, DDATA_PORT},
    DDATA_ADAPTOR_LMDB: {DDATA_PORT},
    DDATA_BUNDLE: {DDATA_KERNEL, DDATA_PORT, DDATA_ADAPTOR_LMDB, CLUSTER_KERNEL, CLUSTER_BUNDLE, KERNEL, CONFIG_KERNEL},
    CLUSTER_TYPED: {
        *ACTOR_KERNEL_LAYER,
        TYPED,
        CLUSTER_DOMAIN,
        CLUSTER_KERNEL,
        CLUSTER_TOOLS,
        COORDINATION,
        REMOTE_KERNEL,
        DDATA_DOMAIN,
        DDATA_KERNEL,
    },
    SHARDING_DOMAIN: set(),
    # The edge to the persistence kernel comes with `state-store-mode = persistence`.
    SHARDING_KERNEL: {
        *ACTOR_KERNEL_LAYER,
        CLUSTER_DOMAIN,
        CLUSTER_KERNEL,
        CLUSTER_TOOLS,
        COORDINATION,
        REMOTE_KERNEL,
        DDATA_DOMAIN,
        DDATA_KERNEL,
        SHARDING_DOMAIN,
    },
    SHARDING_BUNDLE: {
        SHARDING_KERNEL,
        CLUSTER_TOOLS,
        CLUSTER_KERNEL,
        CLUSTER_BUNDLE,
        DDATA_KERNEL,
        DDATA_BUNDLE,
        KERNEL,
        CONFIG_KERNEL,
    },
    SHARDING_TYPED: {
        *ACTOR_KERNEL_LAYER,
        TYPED,
        CLUSTER_DOMAIN,
        CLUSTER_KERNEL,
        CLUSTER_TOOLS,
        CLUSTER_TYPED,
        DDATA_DOMAIN,
        DDATA_KERNEL,
        SHARDING_DOMAIN,
        SHARDING_KERNEL,
    },
}
CLUSTER_FAMILY_PREFIXES = ("fraktor-coordination", "fraktor-cluster", "fraktor-distributed-data")
# Registered crates that need not exist yet.
STAGED = REMOTE_ALLOWED.keys() | CLUSTER_ALLOWED.keys()
REMOTE_PREREQUISITES = set().union(*REMOTE_ALLOWED.values()).difference(REMOTE_ALLOWED)
ALLOWED = {
    PORT: set(),
    ADAPTOR_EMBASSY: {PORT, KERNEL},
    ADAPTOR_STD: {PORT},
    # The worker asks the kernel domain when it yields (#2298).
    ADAPTOR_TOKIO: {PORT, KERNEL_DOMAIN},
    ADAPTOR_WASM: {PORT, KERNEL},
    KERNEL_DOMAIN: set(),
    KERNEL: {PORT, KERNEL_DOMAIN},
    BUNDLE: {PORT, KERNEL, ADAPTOR_EMBASSY, ADAPTOR_STD, ADAPTOR_TOKIO, ADAPTOR_WASM},
    TYPED: {PORT, KERNEL, KERNEL_DOMAIN, TYPED_DOMAIN},
    TYPED_DOMAIN: set(),
    EDGE_DOMAIN: set(),
    EDGE_PORT: set(),
    EDGE_KERNEL: {EDGE_DOMAIN, EDGE_PORT, KERNEL_DOMAIN},
    # The gateway is an actor that hosts the edge kernel (#2068).
    EDGE_ADAPTOR_TOKIO: {EDGE_DOMAIN, EDGE_PORT, EDGE_KERNEL, KERNEL},
    # The bundle wires the Tokio gateway adaptor under features `gateway,tokio` (#2068).
    EDGE_BUNDLE: {EDGE_DOMAIN, EDGE_PORT, EDGE_KERNEL, EDGE_ADAPTOR_TOKIO, KERNEL},
    STREAM_KERNEL_DOMAIN: set(),
    STREAM_PORT: set(),
    STREAM_KERNEL: {PORT, KERNEL, STREAM_KERNEL_DOMAIN, STREAM_PORT},
    STREAM_ADAPTOR_STD: {STREAM_PORT},
    STREAM_ADAPTOR_DEFLATE: {STREAM_PORT},
    STREAM_ADAPTOR_ZSTD: {STREAM_PORT},
    # The bundle wires the adaptors into the kernel stages and names `ByteString` from the actor kernel and the
    # zstd limits from the stream kernel domain (#1900).
    STREAM_BUNDLE: {
        KERNEL,
        CONFIG_KERNEL,
        STREAM_KERNEL,
        STREAM_KERNEL_DOMAIN,
        STREAM_PORT,
        STREAM_ADAPTOR_STD,
        STREAM_ADAPTOR_DEFLATE,
        STREAM_ADAPTOR_ZSTD,
    },
    STREAM_TESTKIT: {STREAM_KERNEL, BUNDLE},
    # The typed and classic actor sinks share TerminalSignal from the stream kernel domain.
    STREAM_TYPED: {KERNEL, TYPED, STREAM_KERNEL, STREAM_KERNEL_DOMAIN},
    TESTKIT: {PORT, KERNEL, KERNEL_DOMAIN, ADAPTOR_STD, BUNDLE},
    # As actor-testkit-typed depends on testkit in Pekko's build.sbt (owner, 2026-12-07, #1728).
    TESTKIT_ITF: set(),
    TESTKIT_PBT: set(),
    TESTKIT_TYPED: {PORT, KERNEL, KERNEL_DOMAIN, TYPED, BUNDLE, TESTKIT},
    **REMOTE_ALLOWED,
    **CLUSTER_ALLOWED,
}
KERNEL_TEST_ALLOWED = {KERNEL_TESTS: {PORT, KERNEL_DOMAIN}, KERNEL_TEST_HOST: {PORT}}
DEV_ONLY = {
    ADAPTOR_EMBASSY: {TESTKIT_ITF},
    ADAPTOR_STD: {TESTKIT_ITF},
    ADAPTOR_TOKIO: {TESTKIT_ITF},
    BUNDLE: {"fraktor-testkit", TESTKIT_ITF, TESTKIT_PBT},
    KERNEL: {TESTKIT_ITF, TESTKIT_PBT},
    TESTKIT: {TESTKIT_ITF},
    TESTKIT_TYPED: {TESTKIT_ITF},
    EDGE_KERNEL: {TESTKIT_ITF},
    # The replay of the hub runs its actors on an executor of its own, whose trait is in the port.
    EDGE_ADAPTOR_TOKIO: {BUNDLE, PORT, TESTKIT_ITF},
    EDGE_BUNDLE: {BUNDLE},
    STREAM_KERNEL: {BUNDLE, TESTKIT_ITF},
    # The multi-thread hub contract replay runs its actors on a counting executor and a mailbox of its own, whose
    # traits (`DispatcherExecutor`, `LockFactory`) are in the port (#2792).
    STREAM_BUNDLE: {BUNDLE, PORT, STREAM_TESTKIT, TESTKIT_ITF, TESTKIT_PBT},
    # The specs start the actor system that hosts their streams (`StreamSpec.scala:30-44`).
    STREAM_TESTKIT: {KERNEL},
    # The typed source and sink tests replay cached Quint traces through the ITF testkit.
    STREAM_TYPED: {BUNDLE, STREAM_TESTKIT, "fraktor-testkit", TESTKIT_TYPED, TESTKIT_ITF},
    # The codec-only port of CompressionWithoutZstdSpec runs the kernel stages on the deflate adaptor alone.
    STREAM_ADAPTOR_DEFLATE: {KERNEL, STREAM_KERNEL, BUNDLE, STREAM_TESTKIT},
    KERNEL_TESTS: {KERNEL_TEST_HOST, TESTKIT_ITF, TESTKIT_PBT},
    REMOTE_KERNEL: {REMOTE_TESTKIT, TESTKIT_ITF},
    # The test of the configured allow list starts an actor system with the serializers of remoting.
    # The replay of the TLS contract runs on both adaptors, which only the bundle sees.
    # The replay of a connection runs its flow on both adaptors as well.
    # The test of the outbound streams names them by the `StreamId` of the remote kernel domain (#2802).
    REMOTE_BUNDLE: {KERNEL, REMOTE_KERNEL_DOMAIN, STREAM_KERNEL, TESTKIT_ITF},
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
    STREAM_ADAPTOR_DEFLATE: {"miniz_oxide"},
    STREAM_ADAPTOR_ZSTD: {"zstd"},
    STREAM_TYPED: set(),
    # The LMDB crate of D8 is chosen by the pull request that adds this adaptor.
    DDATA_ADAPTOR_LMDB: set(),
}
STREAM_CODECS = {"miniz_oxide", "zstd"}
STREAM_PACKAGES = {
    STREAM_KERNEL_DOMAIN,
    STREAM_KERNEL,
    STREAM_PORT,
    STREAM_ADAPTOR_STD,
    STREAM_ADAPTOR_DEFLATE,
    STREAM_ADAPTOR_ZSTD,
    STREAM_BUNDLE,
    STREAM_TESTKIT,
    STREAM_TYPED,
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
    COORDINATION,
    CLUSTER_KERNEL,
    CLUSTER_TOOLS,
    CLUSTER_TYPED,
    DDATA_KERNEL,
    SHARDING_KERNEL,
    SHARDING_TYPED,
    KERNEL_TESTS,
    KERNEL_TEST_HOST,
}
DEPENDENCY_FREE = {
    KERNEL_DOMAIN,
    EDGE_DOMAIN,
    EDGE_PORT,
    STREAM_KERNEL_DOMAIN,
    STREAM_PORT,
    TYPED_DOMAIN,
    REMOTE_KERNEL_DOMAIN,
    REMOTE_PORT,
    CLUSTER_DOMAIN,
    DDATA_DOMAIN,
    DDATA_PORT,
    SHARDING_DOMAIN,
    TESTKIT_PBT,
}
# Enforce the actor, edge, remote, and cluster domain boundaries for packages without an allowlist.
DOMAIN_USERS = {
    KERNEL_DOMAIN: {KERNEL, KERNEL_TESTS, EDGE_KERNEL},
    EDGE_DOMAIN: {EDGE_KERNEL, EDGE_ADAPTOR_TOKIO, EDGE_BUNDLE},
    REMOTE_KERNEL_DOMAIN: {REMOTE_KERNEL},
    CLUSTER_DOMAIN: {name for name, allowed in CLUSTER_ALLOWED.items() if CLUSTER_DOMAIN in allowed},
    DDATA_DOMAIN: {name for name, allowed in CLUSTER_ALLOWED.items() if DDATA_DOMAIN in allowed},
    SHARDING_DOMAIN: {name for name, allowed in CLUSTER_ALLOWED.items() if SHARDING_DOMAIN in allowed},
}


def violations(metadata: dict, allowed: dict[str, set[str]] = ALLOWED) -> list[str]:
    """Returns one line for each forbidden dependency, sorted."""
    found = []
    for package in metadata["packages"]:
        name = package["name"]
        if name.startswith(CLUSTER_FAMILY_PREFIXES) and name not in CLUSTER_ALLOWED:
            found.append(f"{name} is not a registered crate of the cluster family")
        if name not in allowed:
            forbidden = {domain for domain, users in DOMAIN_USERS.items() if name not in users}
            if name in REMOTE_PREREQUISITES:
                forbidden.update(REMOTE_ALLOWED)
            if name.startswith("fraktor-persistence"):
                forbidden.update(CLUSTER_ALLOWED)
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
            if name in DEPENDENCY_FREE or (name in STAGED and target == "parking_lot"):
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
    missing = set(allowed) - STAGED - {package["name"] for package in metadata["packages"]}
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
    found = violations(metadata)
    checked = sum(package["name"] in ALLOWED for package in metadata["packages"])
    if args.metadata is None and not found:
        test_metadata = cargo_metadata(
            "--locked", "--all-features", "--manifest-path", "tools/kernel-source-tests/Cargo.toml"
        )
        found = violations(test_metadata, KERNEL_TEST_ALLOWED)
        checked += len(KERNEL_TEST_ALLOWED)
    for line in found:
        print(f"ERROR {line}", file=sys.stderr)
    print(f"crate dependencies: {checked} crate(s) checked, {len(found)} violation(s)")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
