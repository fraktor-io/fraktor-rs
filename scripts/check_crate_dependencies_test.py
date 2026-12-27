#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for check_crate_dependencies.py."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from check_crate_dependencies import CLUSTER_ALLOWED, KERNEL_TEST_ALLOWED, violations  # noqa: E402


def package(name: str, *dependencies: tuple[str, str | None]) -> dict:
    return {"name": name, "dependencies": [{"name": target, "kind": kind} for target, kind in dependencies]}


def workspace(adaptor: dict, port: dict | None = None, *, bundle: dict | None = None) -> dict:
    return {
        "packages": [
            port or package("fraktor-actor-port"),
            adaptor,
            package("fraktor-actor-adaptor-tokio", ("fraktor-actor-port", None), ("tokio", None)),
            package(
                "fraktor-actor-adaptor-embassy",
                ("fraktor-actor-port", None),
                ("fraktor-actor-kernel", None),
                ("critical-section", None),
                ("portable-atomic", None),
                ("critical-section", "dev"),
            ),
            package(
                "fraktor-actor-adaptor-wasm",
                ("fraktor-actor-port", None),
                ("fraktor-actor-kernel", None),
                ("serde_json", "dev"),
            ),
            package("fraktor-actor-kernel", ("fraktor-actor-port", None), ("fraktor-actor-kernel-domain", None)),
            package("fraktor-actor-kernel-domain"),
            bundle
            or package(
                "fraktor-actor",
                ("fraktor-actor-port", None),
                ("fraktor-actor-adaptor-embassy", None),
                ("fraktor-actor-adaptor-std", None),
                ("fraktor-actor-adaptor-tokio", None),
                ("fraktor-actor-adaptor-wasm", None),
                ("fraktor-actor-kernel", None),
                ("fraktor-testkit", "dev"),
            ),
            package("fraktor-testkit", ("fraktor-actor", None)),
            package("fraktor-actor-typed", ("fraktor-actor-kernel", None), ("fraktor-actor-typed-domain", None)),
            package("fraktor-actor-typed-domain"),
            package("fraktor-edge-domain"),
            package("fraktor-edge-port"),
            package(
                "fraktor-edge-kernel",
                ("fraktor-edge-domain", None),
                ("fraktor-edge-port", None),
                ("fraktor-actor-kernel-domain", None),
            ),
            package(
                "fraktor-edge-adaptor-tokio",
                ("fraktor-edge-domain", None),
                ("fraktor-edge-port", None),
                ("fraktor-edge-kernel", None),
                ("fraktor-actor-kernel", None),
                ("fraktor-actor", "dev"),
                ("futures-util", None),
                ("tokio", None),
                ("tokio-rustls", None),
                ("tokio-tungstenite", None),
                ("rustls", None),
            ),
            package(
                "fraktor-edge",
                ("fraktor-edge-domain", None),
                ("fraktor-edge-port", None),
                ("fraktor-edge-kernel", None),
                ("fraktor-edge-adaptor-tokio", None),
                ("fraktor-actor-kernel", None),
                ("fraktor-actor", "dev"),
                ("tokio", None),
            ),
            package("fraktor-stream-kernel-domain"),
            package("fraktor-stream-port"),
            package(
                "fraktor-stream-kernel",
                ("fraktor-actor-port", None),
                ("fraktor-actor-kernel", None),
                ("fraktor-stream-kernel-domain", None),
                ("fraktor-stream-port", None),
            ),
            package("fraktor-stream-adaptor-std", ("fraktor-stream-port", None)),
            package(
                "fraktor-stream-adaptor-deflate",
                ("fraktor-stream-port", None),
                ("miniz_oxide", None),
                ("fraktor-stream-kernel", "dev"),
                ("fraktor-stream-testkit", "dev"),
            ),
            package("fraktor-stream-adaptor-zstd", ("fraktor-stream-port", None), ("zstd", None)),
            package(
                "fraktor-stream",
                ("fraktor-actor-kernel", None),
                ("fraktor-stream-kernel", None),
                ("fraktor-stream-kernel-domain", None),
                ("fraktor-stream-port", None),
                ("fraktor-stream-adaptor-std", None),
                ("fraktor-stream-adaptor-deflate", None),
                ("fraktor-stream-adaptor-zstd", None),
                ("fraktor-actor", "dev"),
                ("fraktor-stream-testkit", "dev"),
                ("miniz_oxide", "dev"),
                ("zstd", "dev"),
            ),
            package("fraktor-stream-testkit", ("fraktor-stream-kernel", None), ("fraktor-actor", None)),
            package(
                "fraktor-stream-typed",
                ("fraktor-actor-kernel", None),
                ("fraktor-actor-typed", None),
                ("fraktor-stream-kernel", None),
                ("fraktor-actor", "dev"),
                ("fraktor-stream-testkit", "dev"),
                ("fraktor-testkit", "dev"),
                ("fraktor-testkit-typed", "dev"),
            ),
            package("fraktor-testkit-itf"),
            package("fraktor-testkit-pbt"),
            package("fraktor-testkit-typed", ("fraktor-actor-kernel", None), ("fraktor-actor-typed", None)),
        ]
    }


class CrateDependenciesTest(unittest.TestCase):
    def test_the_adaptor_on_the_port_and_external_crates_passes(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None), ("getrandom", None))
        self.assertEqual(violations(workspace(adaptor)), [])

    def test_the_adaptor_reaching_the_bundle_fails_in_every_kind(self) -> None:
        for kind in (None, "dev", "build"):
            adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None), ("fraktor-actor", kind))
            self.assertEqual(
                violations(workspace(adaptor)),
                [f"fraktor-actor-adaptor-std depends on fraktor-actor ({kind or 'normal'})"],
            )

    def test_the_adaptor_reaching_the_testkit_fails(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-testkit", "dev"))
        self.assertEqual(violations(workspace(adaptor)), ["fraktor-actor-adaptor-std depends on fraktor-testkit (dev)"])

    def test_both_adaptors_reaching_the_kernel_fail_in_every_kind(self) -> None:
        for name in ("fraktor-actor-adaptor-std", "fraktor-actor-adaptor-tokio"):
            for kind in (None, "dev", "build"):
                with self.subTest(name=name, kind=kind):
                    metadata = workspace(package("fraktor-actor-adaptor-std"))
                    adaptor = next(p for p in metadata["packages"] if p["name"] == name)
                    adaptor["dependencies"].append({"name": "fraktor-actor-kernel", "kind": kind})
                    self.assertEqual(
                        violations(metadata), [f"{name} depends on fraktor-actor-kernel ({kind or 'normal'})"]
                    )

    def test_only_the_tokio_adaptor_reaches_the_kernel_domain(self) -> None:
        for name, expected in (
            ("fraktor-actor-adaptor-tokio", []),
            ("fraktor-actor-adaptor-std", ["fraktor-actor-adaptor-std depends on fraktor-actor-kernel-domain (normal)"]),
        ):
            with self.subTest(name=name):
                metadata = workspace(package("fraktor-actor-adaptor-std"))
                adaptor = next(p for p in metadata["packages"] if p["name"] == name)
                adaptor["dependencies"].append({"name": "fraktor-actor-kernel-domain", "kind": None})
                self.assertEqual(violations(metadata), expected)

    def test_the_port_on_any_fraktor_crate_fails(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        port = package("fraktor-actor-port", ("fraktor-actor", "dev"))
        self.assertEqual(violations(workspace(adaptor, port)), ["fraktor-actor-port depends on fraktor-actor (dev)"])

    def test_a_fraktor_crate_outside_the_workspace_still_fails(self) -> None:
        port = package("fraktor-actor-port", ("fraktor-unlisted", None))
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        self.assertEqual(
            violations(workspace(adaptor, port)), ["fraktor-actor-port depends on fraktor-unlisted (normal)"]
        )

    def test_a_missing_crate_fails(self) -> None:
        metadata = {"packages": [package("fraktor-actor-port")]}
        self.assertEqual(
            violations(metadata),
            [
                "fraktor-actor is missing from Cargo metadata",
                "fraktor-actor-adaptor-embassy is missing from Cargo metadata",
                "fraktor-actor-adaptor-std is missing from Cargo metadata",
                "fraktor-actor-adaptor-tokio is missing from Cargo metadata",
                "fraktor-actor-adaptor-wasm is missing from Cargo metadata",
                "fraktor-actor-kernel is missing from Cargo metadata",
                "fraktor-actor-kernel-domain is missing from Cargo metadata",
                "fraktor-actor-typed is missing from Cargo metadata",
                "fraktor-actor-typed-domain is missing from Cargo metadata",
                "fraktor-edge is missing from Cargo metadata",
                "fraktor-edge-adaptor-tokio is missing from Cargo metadata",
                "fraktor-edge-domain is missing from Cargo metadata",
                "fraktor-edge-kernel is missing from Cargo metadata",
                "fraktor-edge-port is missing from Cargo metadata",
                "fraktor-stream is missing from Cargo metadata",
                "fraktor-stream-adaptor-deflate is missing from Cargo metadata",
                "fraktor-stream-adaptor-std is missing from Cargo metadata",
                "fraktor-stream-adaptor-zstd is missing from Cargo metadata",
                "fraktor-stream-kernel is missing from Cargo metadata",
                "fraktor-stream-kernel-domain is missing from Cargo metadata",
                "fraktor-stream-port is missing from Cargo metadata",
                "fraktor-stream-testkit is missing from Cargo metadata",
                "fraktor-stream-typed is missing from Cargo metadata",
                "fraktor-testkit is missing from Cargo metadata",
                "fraktor-testkit-itf is missing from Cargo metadata",
                "fraktor-testkit-pbt is missing from Cargo metadata",
                "fraktor-testkit-typed is missing from Cargo metadata",
            ],
        )

    def test_the_kernel_domain_without_dependencies_passes(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        self.assertEqual(violations(workspace(adaptor)), [])

    def test_a_domain_crate_on_any_crate_fails_in_every_kind(self) -> None:
        # Not even an external crate or a dev-dependency: Aeneas translates the whole crate (#1760).
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for name in (
            "fraktor-actor-kernel-domain",
            "fraktor-actor-typed-domain",
            "fraktor-stream-kernel-domain",
        ):
            for target in ("fraktor-actor-port", "fraktor-actor-kernel", "fraktor-testkit-pbt", "spin", "proptest"):
                for kind in (None, "dev", "build"):
                    with self.subTest(name=name, target=target, kind=kind):
                        metadata = workspace(adaptor)
                        domain = next(p for p in metadata["packages"] if p["name"] == name)
                        domain["dependencies"].append({"name": target, "kind": kind})
                        self.assertEqual(violations(metadata), [f"{name} depends on {target} ({kind or 'normal'})"])

    def test_an_adaptor_cannot_use_the_kernel_domain(self) -> None:
        adaptor = package(
            "fraktor-actor-adaptor-std", ("fraktor-actor-port", None), ("fraktor-actor-kernel-domain", None)
        )
        self.assertEqual(
            violations(workspace(adaptor)),
            ["fraktor-actor-adaptor-std depends on fraktor-actor-kernel-domain (normal)"],
        )

    def test_typed_crates_may_use_the_kernel_domain(self) -> None:
        metadata = workspace(package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None)))
        for entry in metadata["packages"]:
            if entry["name"] in {"fraktor-actor-typed", "fraktor-testkit", "fraktor-testkit-typed"}:
                entry["dependencies"].append({"name": "fraktor-actor-kernel-domain", "kind": None})
        self.assertEqual(violations(metadata), [])

    def test_the_bundle_cannot_use_the_kernel_domain_even_in_tests(self) -> None:
        metadata = workspace(package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None)))
        bundle = next(entry for entry in metadata["packages"] if entry["name"] == "fraktor-actor")
        bundle["dependencies"].append({"name": "fraktor-actor-kernel-domain", "kind": "dev"})
        self.assertEqual(violations(metadata), ["fraktor-actor depends on fraktor-actor-kernel-domain (dev)"])

    def test_a_package_the_tables_do_not_list_cannot_use_the_kernel_domain(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for kind in (None, "dev", "build"):
            with self.subTest(kind=kind):
                metadata = workspace(adaptor)
                metadata["packages"].append(package("unlisted-package", ("fraktor-actor-kernel-domain", kind)))
                self.assertEqual(
                    violations(metadata),
                    [f"unlisted-package depends on fraktor-actor-kernel-domain ({kind or 'normal'})"],
                )

    def test_the_kernel_source_copy_may_use_the_kernel_domain(self) -> None:
        metadata = {
            "packages": [
                package("kernel-source-tests", ("fraktor-actor-port", None), ("fraktor-actor-kernel-domain", None)),
                package("kernel-test-host", ("fraktor-actor-port", None)),
            ]
        }
        self.assertEqual(violations(metadata, KERNEL_TEST_ALLOWED), [])

    def test_remote_crates_can_arrive_in_stages(self) -> None:
        metadata = workspace(package("fraktor-actor-adaptor-std"))
        kernel = package(
            "fraktor-remote-kernel",
            ("fraktor-remote-kernel-domain", None),
            ("fraktor-remote-port", None),
            ("fraktor-actor-kernel-domain", None),
            ("fraktor-actor-kernel", None),
            ("fraktor-actor-port", None),
        )
        metadata["packages"].extend(
            [
                package("fraktor-remote-kernel-domain"),
                package("fraktor-remote-port"),
                kernel,
                package("fraktor-remote-testkit", ("fraktor-remote-kernel", None), ("fraktor-testkit", None)),
            ]
        )
        self.assertEqual(violations(metadata), [])
        kernel["dependencies"].extend(
            {"name": name, "kind": None}
            for name in ("fraktor-stream-kernel", "fraktor-stream-port", "fraktor-config-kernel")
        )
        metadata["packages"].extend(
            [
                package("fraktor-remote-adaptor-std", ("fraktor-remote-port", None), ("tracing", None)),
                package("fraktor-remote-adaptor-tokio", ("fraktor-remote-port", None), ("tokio", None)),
                package(
                    "fraktor-remote",
                    ("fraktor-remote-kernel", None),
                    ("fraktor-remote-port", None),
                    ("fraktor-remote-adaptor-std", None),
                    ("fraktor-remote-adaptor-tokio", None),
                    ("fraktor-actor", None),
                    ("fraktor-stream", None),
                    ("fraktor-testkit-itf", "dev"),
                ),
            ]
        )
        self.assertEqual(violations(metadata), [])
        metadata["packages"][-1]["dependencies"][-1]["kind"] = None
        self.assertEqual(violations(metadata), ["fraktor-remote depends on fraktor-testkit-itf (normal)"])

    def test_remote_forbidden_edges_fail_in_every_kind(self) -> None:
        edges = (
            ("fraktor-remote-kernel-domain", "spin"),
            ("fraktor-remote-port", "spin"),
            ("fraktor-remote-kernel", "fraktor-remote-adaptor-std"),
            ("fraktor-remote-kernel", "fraktor-actor"),
            ("fraktor-remote-kernel", "fraktor-stream"),
            ("fraktor-remote-adaptor-std", "fraktor-remote-kernel"),
            ("fraktor-remote-adaptor-tokio", "fraktor-remote-kernel"),
            ("fraktor-remote-adaptor-std", "parking_lot"),
            ("fraktor-remote", "fraktor-remote-testkit"),
            ("fraktor-remote-testkit", "fraktor-remote"),
            ("fraktor-stream", "fraktor-remote"),
            ("unlisted-tool", "fraktor-remote-kernel-domain"),
        )
        for source, target in edges:
            for kind in (None, "dev", "build"):
                with self.subTest(source=source, target=target, kind=kind):
                    metadata = workspace(package("fraktor-actor-adaptor-std"))
                    metadata["packages"].append(package(source, (target, kind)))
                    self.assertEqual(violations(metadata), [f"{source} depends on {target} ({kind or 'normal'})"])

    def test_cluster_crates_can_arrive_one_by_one(self) -> None:
        for name, dependencies in CLUSTER_ALLOWED.items():
            with self.subTest(name=name):
                metadata = workspace(package("fraktor-actor-adaptor-std"))
                metadata["packages"].append(package(name, *((target, None) for target in sorted(dependencies))))
                self.assertEqual(violations(metadata), [])

    def test_only_the_cluster_kernel_and_the_bundles_may_use_the_config_kernel(self) -> None:
        self.assertEqual(
            {name for name, dependencies in CLUSTER_ALLOWED.items() if "fraktor-config-kernel" in dependencies},
            {"fraktor-cluster-kernel", "fraktor-cluster", "fraktor-distributed-data", "fraktor-cluster-sharding"},
        )

    def test_cluster_forbidden_edges_fail_in_every_kind(self) -> None:
        cases = (
            ("fraktor-cluster-domain", "spin"),
            ("fraktor-cluster-domain", "fraktor-actor-kernel-domain"),
            ("fraktor-cluster-domain", "fraktor-config-kernel"),
            ("fraktor-distributed-data-domain", "spin"),
            ("fraktor-distributed-data-port", "fraktor-actor-port"),
            ("fraktor-cluster-sharding-domain", "fraktor-cluster-domain"),
            ("fraktor-coordination", "fraktor-cluster-kernel"),
            ("fraktor-cluster-kernel", "fraktor-cluster"),
            ("fraktor-cluster-kernel", "fraktor-config"),
            ("fraktor-cluster-kernel", "fraktor-remote"),
            ("fraktor-cluster-kernel", "fraktor-remote-kernel-domain"),
            ("fraktor-cluster-kernel", "fraktor-cluster-tools"),
            ("fraktor-cluster-kernel", "parking_lot"),
            ("fraktor-cluster-tools", "fraktor-distributed-data-kernel"),
            ("fraktor-distributed-data-kernel", "fraktor-cluster-tools"),
            ("fraktor-distributed-data-adaptor-lmdb", "fraktor-distributed-data-kernel"),
            ("fraktor-cluster-sharding-kernel", "fraktor-persistence-kernel"),
            ("fraktor-cluster-sharding-kernel", "fraktor-cluster-typed"),
            ("fraktor-remote-kernel", "fraktor-cluster-kernel"),
            ("fraktor-persistence-kernel", "fraktor-cluster-kernel"),
            ("unlisted-tool", "fraktor-cluster-domain"),
        )
        for name, target in cases:
            for kind in (None, "dev", "build"):
                with self.subTest(name=name, target=target, kind=kind):
                    metadata = workspace(package("fraktor-actor-adaptor-std"))
                    metadata["packages"].append(package(name, (target, kind)))
                    self.assertEqual(violations(metadata), [f"{name} depends on {target} ({kind or 'normal'})"])

    def test_a_cluster_crate_must_be_registered(self) -> None:
        for name in ("fraktor-cluster-port", "fraktor-distributed-data-typed", "fraktor-coordination-kernel"):
            with self.subTest(name=name):
                metadata = workspace(package("fraktor-actor-adaptor-std"))
                metadata["packages"].append(package(name))
                self.assertEqual(violations(metadata), [f"{name} is not a registered crate of the cluster family"])

    def test_the_cluster_kernels_cannot_use_a_logging_facade(self) -> None:
        for name in ("fraktor-coordination", "fraktor-cluster-kernel", "fraktor-cluster-sharding-kernel"):
            with self.subTest(name=name):
                metadata = workspace(package("fraktor-actor-adaptor-std"))
                metadata["packages"].append(package(name, ("tracing", None)))
                self.assertEqual(violations(metadata), [f"{name} depends on the logging facade tracing (normal)"])

    def test_remote_kernel_cannot_use_a_logging_facade(self) -> None:
        metadata = workspace(package("fraktor-actor-adaptor-std"))
        kernel = package("fraktor-remote-kernel", ("tracing", None))
        kernel["dependencies"][0].update(optional=True, rename="logger", target="cfg(unix)")
        metadata["packages"].append(kernel)
        self.assertEqual(
            violations(metadata), ["fraktor-remote-kernel depends on the logging facade tracing (normal) for cfg(unix)"]
        )

    def test_the_kernel_reaching_the_bundle_or_an_adaptor_fails_in_every_kind(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for target in ("fraktor-actor", "fraktor-actor-adaptor-std", "fraktor-actor-adaptor-tokio", "fraktor-testkit"):
            for kind in (None, "dev", "build"):
                kernel = package("fraktor-actor-kernel", ("fraktor-actor-port", None), (target, kind))
                metadata = workspace(adaptor)
                metadata["packages"] = [
                    kernel if p["name"] == "fraktor-actor-kernel" else p for p in metadata["packages"]
                ]
                self.assertEqual(
                    violations(metadata), [f"fraktor-actor-kernel depends on {target} ({kind or 'normal'})"]
                )

    def test_an_aliased_optional_target_dependency_still_reaches_the_kernel(self) -> None:
        adaptor = {
            "name": "fraktor-actor-adaptor-std",
            "dependencies": [
                {"name": "fraktor-actor-kernel", "rename": "platform", "optional": True, "target": "cfg(windows)"}
            ],
        }
        self.assertEqual(
            violations(workspace(adaptor)),
            ["fraktor-actor-adaptor-std depends on fraktor-actor-kernel (normal) for cfg(windows)"],
        )

    def test_a_local_test_bridge_needs_no_fraktor_prefix_to_be_rejected(self) -> None:
        adaptor = {
            "name": "fraktor-actor-adaptor-std",
            "dependencies": [{"name": "test-bridge", "kind": "dev", "path": "/repo/tools/test-bridge"}],
        }
        self.assertEqual(violations(workspace(adaptor)), ["fraktor-actor-adaptor-std depends on test-bridge (dev)"])

    def test_the_bundle_may_use_testkit_only_in_tests(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for target in ("fraktor-testkit", "fraktor-testkit-pbt"):
            for kind in (None, "build"):
                bundle = package("fraktor-actor", (target, kind))
                self.assertEqual(
                    violations(workspace(adaptor, bundle=bundle)),
                    [f"fraktor-actor depends on {target} ({kind or 'normal'})"],
                )

    def test_the_kernel_and_source_tests_may_use_pbt_testkit_only_in_tests(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        metadata = workspace(adaptor)
        kernel = next(p for p in metadata["packages"] if p["name"] == "fraktor-actor-kernel")
        kernel["dependencies"].append({"name": "fraktor-testkit-pbt", "kind": "dev"})
        self.assertEqual(violations(metadata), [])
        for kind in (None, "build"):
            with self.subTest(crate="fraktor-actor-kernel", kind=kind):
                bad = workspace(adaptor)
                bad_kernel = next(p for p in bad["packages"] if p["name"] == "fraktor-actor-kernel")
                bad_kernel["dependencies"].append({"name": "fraktor-testkit-pbt", "kind": kind})
                self.assertEqual(
                    violations(bad),
                    [f"fraktor-actor-kernel depends on fraktor-testkit-pbt ({kind or 'normal'})"],
                )
        kernel_tests = {
            "packages": [
                package(
                    "kernel-source-tests",
                    ("fraktor-actor-port", None),
                    ("fraktor-actor-kernel-domain", None),
                    ("kernel-test-host", "dev"),
                    ("fraktor-testkit-pbt", "dev"),
                ),
                package("kernel-test-host", ("fraktor-actor-port", None)),
            ]
        }
        self.assertEqual(violations(kernel_tests, KERNEL_TEST_ALLOWED), [])
        for kind in (None, "build"):
            with self.subTest(crate="kernel-source-tests", kind=kind):
                bad_tests = {
                    "packages": [
                        package(
                            "kernel-source-tests",
                            ("fraktor-actor-port", None),
                            ("fraktor-testkit-pbt", kind),
                        ),
                        package("kernel-test-host", ("fraktor-actor-port", None)),
                    ]
                }
                self.assertEqual(
                    violations(bad_tests, KERNEL_TEST_ALLOWED),
                    [f"kernel-source-tests depends on fraktor-testkit-pbt ({kind or 'normal'})"],
                )

    def test_pbt_testkit_takes_no_dependency_of_any_kind(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for target, kind in (("proptest", None), ("proptest", "dev"), ("fraktor-actor", "dev")):
            with self.subTest(target=target, kind=kind):
                metadata = workspace(adaptor)
                pbt = next(p for p in metadata["packages"] if p["name"] == "fraktor-testkit-pbt")
                pbt["dependencies"].append({"name": target, "kind": kind})
                self.assertEqual(
                    violations(metadata), [f"fraktor-testkit-pbt depends on {target} ({kind or 'normal'})"]
                )

    def test_the_typed_crates_on_the_kernel_and_the_port_pass(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        metadata = workspace(adaptor)
        for name, dependencies in (
            ("fraktor-actor-typed", ("fraktor-actor-kernel", "fraktor-actor-port")),
            (
                "fraktor-testkit-typed",
                (
                    "fraktor-actor-kernel",
                    "fraktor-actor-port",
                    "fraktor-actor-typed",
                    "fraktor-actor",
                    "fraktor-testkit",
                ),
            ),
        ):
            typed = next(p for p in metadata["packages"] if p["name"] == name)
            typed["dependencies"] = [
                {"name": target, "kind": kind} for target in dependencies for kind in (None, "dev")
            ]
        self.assertEqual(violations(metadata), [])

    def test_the_typed_crate_reaching_a_test_kit_the_bundle_or_an_adaptor_fails_in_every_kind(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        targets = (
            "fraktor-actor",
            "fraktor-actor-adaptor-std",
            "fraktor-actor-adaptor-tokio",
            "fraktor-testkit",
            "fraktor-testkit-typed",
        )
        for target in targets:
            for kind in (None, "dev", "build"):
                with self.subTest(target=target, kind=kind):
                    metadata = workspace(adaptor)
                    typed = next(p for p in metadata["packages"] if p["name"] == "fraktor-actor-typed")
                    typed["dependencies"].append({"name": target, "kind": kind})
                    self.assertEqual(
                        violations(metadata), [f"fraktor-actor-typed depends on {target} ({kind or 'normal'})"]
                    )

    def test_the_typed_test_kit_reaching_an_adaptor_fails(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for target in ("fraktor-actor-adaptor-std", "fraktor-actor-adaptor-tokio"):
            with self.subTest(target=target):
                metadata = workspace(adaptor)
                testkit = next(p for p in metadata["packages"] if p["name"] == "fraktor-testkit-typed")
                testkit["dependencies"].append({"name": target, "kind": None})
                self.assertEqual(violations(metadata), [f"fraktor-testkit-typed depends on {target} (normal)"])

    def test_the_kernel_source_copy_and_host_can_use_the_port(self) -> None:
        metadata = {
            "packages": [
                package("kernel-source-tests", ("fraktor-actor-port", None), ("kernel-test-host", "dev")),
                package("kernel-test-host", ("fraktor-actor-port", None)),
            ]
        }
        self.assertEqual(violations(metadata, KERNEL_TEST_ALLOWED), [])

    def test_neither_the_kernel_source_copy_nor_its_host_can_link_the_kernel(self) -> None:
        metadata = {
            "packages": [
                package("kernel-source-tests", ("fraktor-actor-kernel", "dev"), ("kernel-test-host", None)),
                package("kernel-test-host", ("fraktor-actor-kernel", "build")),
            ]
        }
        self.assertEqual(
            violations(metadata, KERNEL_TEST_ALLOWED),
            [
                "kernel-source-tests depends on fraktor-actor-kernel (dev)",
                "kernel-source-tests depends on kernel-test-host (normal)",
                "kernel-test-host depends on fraktor-actor-kernel (build)",
            ],
        )

    def test_the_stream_port_takes_no_dependency_of_any_kind(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for target, kind in (("fraktor-stream-kernel", None), ("parking_lot", None), ("spin", "dev")):
            with self.subTest(target=target, kind=kind):
                metadata = workspace(adaptor)
                port = next(p for p in metadata["packages"] if p["name"] == "fraktor-stream-port")
                port["dependencies"].append({"name": target, "kind": kind})
                self.assertEqual(
                    violations(metadata), [f"fraktor-stream-port depends on {target} ({kind or 'normal'})"]
                )

    def test_the_stream_adaptor_reaching_the_stream_kernel_fails(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for target in ("fraktor-stream-kernel", "fraktor-stream", "fraktor-actor-kernel"):
            with self.subTest(target=target):
                metadata = workspace(adaptor)
                std = next(p for p in metadata["packages"] if p["name"] == "fraktor-stream-adaptor-std")
                std["dependencies"].append({"name": target, "kind": None})
                self.assertEqual(violations(metadata), [f"fraktor-stream-adaptor-std depends on {target} (normal)"])

    def test_the_codec_adaptors_take_only_their_approved_codec_crate(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        self.assertEqual(violations(workspace(adaptor)), [])
        for name, target in (
            ("fraktor-stream-adaptor-deflate", "zstd"),
            ("fraktor-stream-adaptor-zstd", "miniz_oxide"),
            ("fraktor-stream-adaptor-std", "miniz_oxide"),
            ("fraktor-stream-adaptor-std", "zstd"),
            ("fraktor-stream-kernel", "zstd"),
            ("fraktor-stream-kernel", "miniz_oxide"),
            ("fraktor-stream", "miniz_oxide"),
            ("fraktor-stream", "zstd"),
            ("fraktor-stream-testkit", "zstd"),
        ):
            for kind in (None, "build", "dev") if name != "fraktor-stream" else (None, "build"):
                with self.subTest(name=name, target=target, kind=kind):
                    metadata = workspace(adaptor)
                    crate = next(p for p in metadata["packages"] if p["name"] == name)
                    crate["dependencies"].append({"name": target, "kind": kind})
                    self.assertEqual(
                        violations(metadata), [f"{name} depends on the external crate {target} ({kind or 'normal'})"]
                    )

    def test_no_stream_crate_takes_parking_lot_in_any_kind(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for name in (
            "fraktor-stream-adaptor-std",
            "fraktor-stream-adaptor-zstd",
            "fraktor-stream",
            "fraktor-stream-kernel",
        ):
            for kind in (None, "dev"):
                with self.subTest(name=name, kind=kind):
                    metadata = workspace(adaptor)
                    crate = next(p for p in metadata["packages"] if p["name"] == name)
                    crate["dependencies"].append({"name": "parking_lot", "kind": kind})
                    self.assertEqual(violations(metadata), [f"{name} depends on parking_lot ({kind or 'normal'})"])

    def test_the_deflate_adaptor_reaches_the_kernel_only_in_tests(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        metadata = workspace(adaptor)
        deflate = next(p for p in metadata["packages"] if p["name"] == "fraktor-stream-adaptor-deflate")
        deflate["dependencies"].append({"name": "fraktor-stream-kernel", "kind": None})
        self.assertEqual(
            violations(metadata), ["fraktor-stream-adaptor-deflate depends on fraktor-stream-kernel (normal)"]
        )

    def test_typed_streams_use_the_domain_and_replay_traces_only_in_tests(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        metadata = workspace(adaptor)
        typed = next(p for p in metadata["packages"] if p["name"] == "fraktor-stream-typed")
        typed["dependencies"].append({"name": "fraktor-stream-kernel-domain", "kind": None})
        replay = {"name": "fraktor-testkit-itf", "kind": "dev"}
        typed["dependencies"].append(replay)
        self.assertEqual(violations(metadata), [])
        for kind in (None, "build"):
            with self.subTest(kind=kind):
                replay["kind"] = kind
                self.assertEqual(
                    violations(metadata),
                    [f"fraktor-stream-typed depends on fraktor-testkit-itf ({kind or 'normal'})"],
                )

    def test_the_stream_bundle_takes_the_testkit_only_for_tests(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for target in ("fraktor-stream-testkit", "fraktor-testkit-pbt"):
            for kind in (None, "build"):
                with self.subTest(target=target, kind=kind):
                    metadata = workspace(adaptor)
                    bundle = next(p for p in metadata["packages"] if p["name"] == "fraktor-stream")
                    bundle["dependencies"].append({"name": target, "kind": kind})
                    self.assertEqual(
                        violations(metadata), [f"fraktor-stream depends on {target} ({kind or 'normal'})"]
                    )
        metadata = workspace(adaptor)
        bundle = next(p for p in metadata["packages"] if p["name"] == "fraktor-stream")
        bundle["dependencies"].append({"name": "fraktor-testkit-pbt", "kind": "dev"})
        self.assertEqual(violations(metadata), [])

    def test_the_bundle_and_the_adaptors_may_use_a_logging_facade(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None), ("log", None))
        bundle = package("fraktor-actor", ("fraktor-actor-kernel", None), ("tracing-core", None))
        self.assertEqual(violations(workspace(adaptor, bundle=bundle)), [])

    def test_the_port_and_the_kernel_reaching_a_logging_facade_fail_in_every_kind(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for name in ("fraktor-actor-port", "fraktor-actor-kernel"):
            for facade in ("log", "tracing", "tracing-core", "tracing-log", "tracing-subscriber"):
                for kind in (None, "dev", "build"):
                    with self.subTest(name=name, facade=facade, kind=kind):
                        metadata = workspace(adaptor)
                        crate = next(p for p in metadata["packages"] if p["name"] == name)
                        crate["dependencies"].append({"name": facade, "kind": kind})
                        self.assertEqual(
                            violations(metadata),
                            [f"{name} depends on the logging facade {facade} ({kind or 'normal'})"],
                        )

    def test_the_kernel_source_copy_and_its_host_reaching_a_logging_facade_fail(self) -> None:
        metadata = {
            "packages": [
                package("kernel-source-tests", ("fraktor-actor-port", None), ("tracing", "dev")),
                package("kernel-test-host", ("fraktor-actor-port", None), ("log", None)),
            ]
        }
        self.assertEqual(
            violations(metadata, KERNEL_TEST_ALLOWED),
            [
                "kernel-source-tests depends on the logging facade tracing (dev)",
                "kernel-test-host depends on the logging facade log (normal)",
            ],
        )

    def test_edge_domain_and_port_are_dependency_free(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for name in ("fraktor-edge-domain", "fraktor-edge-port"):
            for target in ("fraktor-actor-kernel-domain", "serde"):
                with self.subTest(name=name, target=target):
                    metadata = workspace(adaptor)
                    crate = next(p for p in metadata["packages"] if p["name"] == name)
                    crate["dependencies"].append({"name": target, "kind": None})
                    self.assertEqual(violations(metadata), [f"{name} depends on {target} (normal)"])

    def test_edge_gateway_forbids_the_actor_bundle_remote_and_other_external_crates(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for target, reason in (
            ("fraktor-actor", ""),
            ("fraktor-remote-kernel", ""),
            ("parking_lot", "the external crate "),
        ):
            with self.subTest(target=target):
                metadata = workspace(adaptor)
                crate = next(p for p in metadata["packages"] if p["name"] == "fraktor-edge-adaptor-tokio")
                crate["dependencies"].append({"name": target, "kind": None})
                self.assertEqual(
                    violations(metadata), [f"fraktor-edge-adaptor-tokio depends on {reason}{target} (normal)"]
                )

    def test_edge_kernel_and_bundle_forbid_remote_and_unexpected_dependencies(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for name, targets in (
            ("fraktor-edge-kernel", ("fraktor-remote", "fraktor-remote-kernel", "fraktor-actor-kernel")),
            ("fraktor-edge", ("fraktor-remote", "fraktor-remote-kernel", "fraktor-actor")),
        ):
            for target in targets:
                with self.subTest(name=name, target=target):
                    metadata = workspace(adaptor)
                    crate = next(p for p in metadata["packages"] if p["name"] == name)
                    crate["dependencies"].append({"name": target, "kind": None})
                    self.assertEqual(violations(metadata), [f"{name} depends on {target} (normal)"])


if __name__ == "__main__":
    unittest.main()
