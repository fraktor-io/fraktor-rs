#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Structural and invariant tests for the 22-crate lockstep release pipeline (Issue #280)."""

from __future__ import annotations

import hashlib
import random
import re
import tomllib
import unittest
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
QUINT_SPEC_PATH = ROOT / ".github" / "quint" / "release_path.qnt"
BUMP_WORKFLOW_PATH = ROOT / ".github" / "workflows" / "lib-bump-version.yml"
RELEASE_WORKFLOW_PATH = ROOT / ".github" / "workflows" / "lib-release.yml"

EXPECTED_LAYER_SIZES = (7, 7, 3, 4, 1)
EXPECTED_CRATE_COUNT = 22
HEX_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
PINNED_ACTION_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+@[0-9a-f]{40}$")
USES_LINE_RE = re.compile(r"^\s*-?\s*uses:\s*([^\s#]+)")
JOB_HEADER_RE = re.compile(r"^  ([A-Za-z0-9_-]+):\s*$")


def load_workspace_crate_dag(root: Path = ROOT) -> dict[str, set[str]]:
    """Read normal and build internal dependencies for all library crates in Cargo.toml."""
    workspace = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    members = sorted(m for m in workspace["workspace"]["members"] if m.startswith("crates/fraktor-"))
    dag: dict[str, set[str]] = {}
    for member in members:
        manifest = tomllib.loads((root / member / "Cargo.toml").read_text(encoding="utf-8"))
        name = manifest["package"]["name"]
        deps = _extract_internal_deps(manifest)
        for target_cfg in manifest.get("target", {}).values():
            deps |= _extract_internal_deps(target_cfg)
        dag[name] = deps
    return dag


def _extract_internal_deps(table: dict[str, object]) -> set[str]:
    deps: set[str] = set()
    for section in ("dependencies", "build-dependencies"):
        entries = table.get(section, {})
        if isinstance(entries, dict):
            deps.update(name for name in entries if name.startswith("fraktor-"))
    return deps


def compute_layers(dag: dict[str, set[str]]) -> list[list[str]]:
    """Partition a DAG into deterministic topological layers; raise ValueError on cycles."""
    remaining = {crate: set(deps) for crate, deps in dag.items()}
    placed: set[str] = set()
    layers: list[list[str]] = []
    while remaining:
        ready = sorted(crate for crate, deps in remaining.items() if deps <= placed)
        if not ready:
            raise ValueError(f"dependency cycle detected among: {sorted(remaining)}")
        layers.append(ready)
        placed.update(ready)
        for crate in ready:
            del remaining[crate]
    return layers


def validate_topological_order(order: list[str], dag: dict[str, set[str]]) -> list[str]:
    """Return a list of ordering violations for a candidate release sequence."""
    errors: list[str] = []
    if set(order) != set(dag) or len(order) != len(dag):
        return ["order does not contain each crate exactly once"]
    positions = {crate: index for index, crate in enumerate(order)}
    for crate, deps in dag.items():
        for dep in deps:
            if positions[dep] >= positions[crate]:
                errors.append(f"{crate} scheduled before dependency {dep}")
    return errors


def parse_quint_dag(spec_text: str) -> tuple[list[set[str]], dict[str, set[str]]]:
    """Extract LAYER_0..LAYER_4 and depsOf edges from release_path.qnt."""
    layers: list[set[str]] = []
    for idx in range(5):
        match = re.search(rf"pure val LAYER_{idx}:\s*Set\[str\]\s*=\s*Set\((.*?)\)", spec_text, re.DOTALL)
        if not match:
            raise AssertionError(f"LAYER_{idx} missing from {QUINT_SPEC_PATH}")
        layers.append(set(re.findall(r'"(fraktor-[a-z0-9-]+)"', match.group(1))))

    deps_block_match = re.search(
        r"pure def depsOf\(c: str\): Set\[str\] =(.*?)pure def depsConfirmed", spec_text, re.DOTALL
    )
    if not deps_block_match:
        raise AssertionError(f"depsOf missing from {QUINT_SPEC_PATH}")
    deps_block = deps_block_match.group(1)
    all_crates = set().union(*layers)
    dag: dict[str, set[str]] = {crate: set() for crate in all_crates}
    for match in re.finditer(r'c == "(fraktor-[a-z0-9-]+)"\)\s*Set\((.*?)\)', deps_block, re.DOTALL):
        dag[match.group(1)] = set(re.findall(r'"(fraktor-[a-z0-9-]+)"', match.group(2)))
    return layers, dag


def evaluate_precheck(push_release_tag: str | None, tag: str, crate_versions: dict[str, str]) -> tuple[bool, str]:
    """Fail-closed precheck for PUSH_RELEASE_TAG kill switch and lockstep version/tag match."""
    if push_release_tag != "true":
        return False, "PUSH_RELEASE_TAG kill switch is not enabled"
    if not crate_versions:
        return False, "no crates to release"
    unique_versions = set(crate_versions.values())
    if len(unique_versions) != 1:
        return False, f"lockstep version skew detected: {sorted(unique_versions)}"
    version = next(iter(unique_versions))
    expected_tag = f"v{version}"
    if tag != expected_tag:
        return False, f"tag mismatch: expected {expected_tag}, got {tag}"
    return True, "ok"


def build_sha256_manifest(artifacts: dict[str, bytes]) -> dict[str, str]:
    """Build a deterministic SHA-256 digest manifest for packaged .crate tarballs."""
    return {crate: hashlib.sha256(payload).hexdigest() for crate, payload in sorted(artifacts.items())}


def verify_sha256_manifest(manifest: dict[str, str], artifacts: dict[str, bytes]) -> list[str]:
    """Verify packaged artifacts against a sealed SHA-256 manifest (fail closed)."""
    errors: list[str] = []
    if set(manifest) != set(artifacts):
        missing = sorted(set(manifest) - set(artifacts))
        extra = sorted(set(artifacts) - set(manifest))
        errors.append(f"crate set mismatch: missing={missing}, extra={extra}")
        return errors
    for crate, expected in sorted(manifest.items()):
        if not HEX_SHA256_RE.match(expected):
            errors.append(f"malformed sha256 digest for {crate}")
            continue
        actual = hashlib.sha256(artifacts[crate]).hexdigest()
        if actual != expected:
            errors.append(f"sha256 mismatch for {crate}")
    return errors


@dataclass
class ReleaseSimulator:
    """Reference state machine for idempotent multi-crate release execution."""

    dag: dict[str, set[str]]
    status: dict[str, str] = field(init=False)
    publish_calls: dict[str, int] = field(init=False)

    def __post_init__(self) -> None:
        self.status = {crate: "pending" for crate in self.dag}
        self.publish_calls = {crate: 0 for crate in self.dag}

    def run_until_crash(self, order: list[str], crash_after_ops: int | None = None) -> bool:
        """Execute publish -> confirm in order, optionally stopping after N operations."""
        ops = 0
        for crate in order:
            if self.status[crate] == "confirmed":
                continue
            if self.status[crate] == "pending":
                if not all(self.status[dep] == "confirmed" for dep in self.dag[crate]):
                    raise AssertionError(f"dependency not confirmed before publishing {crate}")
                if crash_after_ops is not None and ops >= crash_after_ops:
                    return False
                self.status[crate] = "published"
                self.publish_calls[crate] += 1
                ops += 1
            if self.status[crate] == "published":
                if crash_after_ops is not None and ops >= crash_after_ops:
                    return False
                self.status[crate] = "confirmed"
                ops += 1
        return True


def _split_workflow_jobs(workflow_text: str) -> dict[str, str]:
    jobs: dict[str, list[str]] = {}
    in_jobs = False
    current_job: str | None = None
    for line in workflow_text.splitlines():
        if re.match(r"^jobs:\s*$", line):
            in_jobs = True
            current_job = None
            continue
        if in_jobs and line and not line[0].isspace():
            in_jobs = False
            current_job = None
            continue
        if not in_jobs:
            continue
        header = JOB_HEADER_RE.match(line)
        if header:
            current_job = header.group(1)
            jobs[current_job] = []
        elif current_job is not None:
            jobs[current_job].append(line)
    return {name: "\n".join(lines) for name, lines in jobs.items()}


def _find_unpinned_uses(workflow_text: str) -> list[str]:
    unpinned: list[str] = []
    for line in workflow_text.splitlines():
        match = USES_LINE_RE.match(line)
        if not match:
            continue
        ref = match.group(1).strip("'\"")
        if ref.startswith("./"):
            continue
        if not PINNED_ACTION_RE.match(ref):
            unpinned.append(ref)
    return unpinned


def validate_release_workflow_contract(bump_text: str, release_text: str) -> list[str]:
    """Validate structural security invariants for R4 release workflows."""
    errors: list[str] = []
    if not re.search(r"PUSH_RELEASE_TAG:\s*['\"]false['\"]", bump_text):
        errors.append("lib-bump-version.yml must hardcode PUSH_RELEASE_TAG default to 'false'")
    for label, text in (("lib-bump-version.yml", bump_text), ("lib-release.yml", release_text)):
        for ref in _find_unpinned_uses(text):
            errors.append(f"{label} uses non-SHA-pinned action: {ref}")

    jobs = _split_workflow_jobs(release_text)
    package_job = jobs.get("package", "")
    publish_job = jobs.get("publish", "")
    github_release_job = jobs.get("github-release", "")
    if not package_job:
        errors.append("lib-release.yml missing package job")
    elif re.search(r"id-token:\s*write", package_job):
        errors.append("package job must not request id-token: write")
    if not publish_job:
        errors.append("lib-release.yml missing publish job")
    else:
        if not re.search(r"id-token:\s*write", publish_job):
            errors.append("publish job must request id-token: write for OIDC")
        if "--no-verify" not in publish_job:
            errors.append("publish job must publish with --no-verify against pre-verified artifacts")
        if "sha256" not in publish_job.lower():
            errors.append("publish job must verify SHA-256 manifest before publishing")
    if "confirm" not in jobs:
        errors.append("lib-release.yml missing confirm job")
    if not github_release_job or "confirm" not in github_release_job:
        errors.append("github-release job must depend on confirm")
    return errors


class WorkspaceDagAndQuintParityTests(unittest.TestCase):
    """Verify the live 22-crate Cargo DAG matches the 5-layer Quint model."""

    def test_workspace_has_22_crates_in_5_acyclic_layers(self) -> None:
        dag = load_workspace_crate_dag()
        self.assertEqual(len(dag), EXPECTED_CRATE_COUNT)
        layers = compute_layers(dag)
        self.assertEqual(tuple(len(layer) for layer in layers), EXPECTED_LAYER_SIZES)
        layer_index = {crate: idx for idx, layer in enumerate(layers) for crate in layer}
        for crate, deps in dag.items():
            for dep in deps:
                self.assertLess(layer_index[dep], layer_index[crate], f"{crate} -> {dep}")

    def test_quint_spec_matches_workspace_dag_exactly(self) -> None:
        self.assertTrue(QUINT_SPEC_PATH.is_file(), f"missing {QUINT_SPEC_PATH}")
        workspace_dag = load_workspace_crate_dag()
        workspace_layers = [set(layer) for layer in compute_layers(workspace_dag)]
        quint_layers, quint_dag = parse_quint_dag(QUINT_SPEC_PATH.read_text(encoding="utf-8"))
        self.assertEqual(quint_layers, workspace_layers)
        self.assertEqual(quint_dag, workspace_dag)


class TopologicalOrderingPropertyTests(unittest.TestCase):
    """Property and negative-control tests for topological ordering."""

    def test_randomized_layer_permutations_are_valid_topological_orders(self) -> None:
        dag = load_workspace_crate_dag()
        layers = compute_layers(dag)
        rng = random.Random(280)
        for _ in range(30):
            order: list[str] = []
            for layer in layers:
                shuffled = list(layer)
                rng.shuffle(shuffled)
                order.extend(shuffled)
            self.assertEqual(validate_topological_order(order, dag), [])

    def test_swapping_any_dependent_ahead_of_dependency_fails(self) -> None:
        dag = load_workspace_crate_dag()
        base_order = [crate for layer in compute_layers(dag) for crate in layer]
        tested_edges = 0
        for crate, deps in sorted(dag.items()):
            for dep in sorted(deps):
                broken = list(base_order)
                c_idx, d_idx = broken.index(crate), broken.index(dep)
                broken[c_idx], broken[d_idx] = broken[d_idx], broken[c_idx]
                violations = validate_topological_order(broken, dag)
                self.assertTrue(violations, f"expected violation swapping {crate} and {dep}")
                tested_edges += 1
        self.assertGreaterEqual(tested_edges, 35)


class Sha256ManifestAndPrecheckTests(unittest.TestCase):
    """Table-driven tests for SHA-256 manifest sealing and precheck fail-closed guards."""

    def test_sha256_manifest_verification_and_tamper_rejection(self) -> None:
        dag = load_workspace_crate_dag()
        artifacts = {crate: f"tarball-{crate}-0.1.0".encode() for crate in sorted(dag)}
        manifest = build_sha256_manifest(artifacts)
        self.assertEqual(verify_sha256_manifest(manifest, artifacts), [])

        tampered_artifacts = dict(artifacts)
        tampered_artifacts["fraktor-actor"] = b"tampered-bytes"
        self.assertTrue(verify_sha256_manifest(manifest, tampered_artifacts))

        missing_artifacts = dict(artifacts)
        del missing_artifacts["fraktor-testkit-typed"]
        self.assertTrue(verify_sha256_manifest(manifest, missing_artifacts))

        bad_digest_manifest = dict(manifest)
        bad_digest_manifest["fraktor-actor-port"] = "not-a-valid-sha256"
        self.assertTrue(verify_sha256_manifest(bad_digest_manifest, artifacts))

    def test_precheck_kill_switch_and_lockstep_truth_table(self) -> None:
        crates = sorted(load_workspace_crate_dag())
        uniform = {crate: "0.1.0" for crate in crates}
        skewed = dict(uniform)
        skewed["fraktor-actor-port"] = "0.2.0"

        cases = [
            ("true", "v0.1.0", uniform, True),
            ("false", "v0.1.0", uniform, False),
            (None, "v0.1.0", uniform, False),
            ("", "v0.1.0", uniform, False),
            ("0", "v0.1.0", uniform, False),
            ("TRUE", "v0.1.0", uniform, False),
            ("yes", "v0.1.0", uniform, False),
            ("true", "0.1.0", uniform, False),
            ("true", "v0.1.1", uniform, False),
            ("true", "v0.1.0", skewed, False),
        ]
        for switch, tag, versions, expected_ok in cases:
            with self.subTest(switch=switch, tag=tag, skewed=(versions is skewed)):
                ok, _reason = evaluate_precheck(switch, tag, versions)
                self.assertEqual(ok, expected_ok)


class IdempotentResumePropertyTests(unittest.TestCase):
    """Property tests for partial-failure idempotent resume across all 22 crates."""

    def test_crash_at_every_single_operation_boundary_converges_idempotently(self) -> None:
        dag = load_workspace_crate_dag()
        order = [crate for layer in compute_layers(dag) for crate in layer]
        total_ops = len(order) * 2
        for crash_at in range(total_ops):
            sim = ReleaseSimulator(dag)
            done = sim.run_until_crash(order, crash_after_ops=crash_at)
            self.assertFalse(done)
            done_after_resume = sim.run_until_crash(order)
            self.assertTrue(done_after_resume)
            self.assertTrue(all(st == "confirmed" for st in sim.status.values()))
            self.assertTrue(all(count == 1 for count in sim.publish_calls.values()))
            # Second resume after completion must be a pure no-op.
            self.assertTrue(sim.run_until_crash(order))
            self.assertTrue(all(count == 1 for count in sim.publish_calls.values()))

    def test_multi_crash_randomized_resumes_never_duplicate_publish(self) -> None:
        dag = load_workspace_crate_dag()
        order = [crate for layer in compute_layers(dag) for crate in layer]
        rng = random.Random(2026)
        for _ in range(25):
            sim = ReleaseSimulator(dag)
            done = False
            while not done:
                done = sim.run_until_crash(order, crash_after_ops=rng.randint(1, 7))
            self.assertTrue(all(st == "confirmed" for st in sim.status.values()))
            self.assertTrue(all(count == 1 for count in sim.publish_calls.values()))


class ReleaseWorkflowContractTests(unittest.TestCase):
    """Contract tests for the R4 release workflows (synthetic + live if present)."""

    VALID_BUMP = """\
name: Bump Version
env:
  PUSH_RELEASE_TAG: 'false'
jobs:
  bump:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@de0fac2e4500dabe0009e67214ff5f5447ce83dd
"""

    VALID_RELEASE = """\
name: Release
jobs:
  package:
    runs-on: ubuntu-latest
    permissions:
      contents: read
    steps:
      - uses: actions/checkout@de0fac2e4500dabe0009e67214ff5f5447ce83dd
  publish:
    needs: [package]
    runs-on: ubuntu-latest
    permissions:
      id-token: write
    steps:
      - uses: actions/checkout@de0fac2e4500dabe0009e67214ff5f5447ce83dd
      - run: python3 .github/release-gate.py --verify-sha256 --no-verify
  confirm:
    needs: [publish]
    runs-on: ubuntu-latest
    steps:
      - run: python3 .github/release-gate.py --confirm
  github-release:
    needs: [confirm]
    runs-on: ubuntu-latest
    steps:
      - run: gh release create "$TAG"
"""

    def test_valid_contract_passes(self) -> None:
        self.assertEqual(validate_release_workflow_contract(self.VALID_BUMP, self.VALID_RELEASE), [])

    def test_negative_controls_catch_each_contract_violation(self) -> None:
        cases = [
            ("kill_switch_true", self.VALID_BUMP.replace("'false'", "'true'"), self.VALID_RELEASE),
            (
                "unpinned_action",
                self.VALID_BUMP.replace("@de0fac2e4500dabe0009e67214ff5f5447ce83dd", "@v4"),
                self.VALID_RELEASE,
            ),
            (
                "package_oidc_leak",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace("contents: read", "contents: read\n      id-token: write"),
            ),
            ("missing_no_verify", self.VALID_BUMP, self.VALID_RELEASE.replace(" --no-verify", "")),
            ("missing_sha256", self.VALID_BUMP, self.VALID_RELEASE.replace("--verify-sha256 ", "")),
            (
                "missing_confirm_dep",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace("needs: [confirm]", "needs: [publish]"),
            ),
        ]
        for name, bump_text, release_text in cases:
            with self.subTest(case=name):
                errors = validate_release_workflow_contract(bump_text, release_text)
                self.assertTrue(errors, f"expected contract violation for {name}")

    def test_live_release_workflows_if_present(self) -> None:
        if BUMP_WORKFLOW_PATH.is_file() and RELEASE_WORKFLOW_PATH.is_file():
            errors = validate_release_workflow_contract(
                BUMP_WORKFLOW_PATH.read_text(encoding="utf-8"), RELEASE_WORKFLOW_PATH.read_text(encoding="utf-8")
            )
            self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
