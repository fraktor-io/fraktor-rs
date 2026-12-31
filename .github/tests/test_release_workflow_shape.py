#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Structural and invariant tests for the lockstep release pipeline (Issue #280)."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import random
import re
import shutil
import subprocess
import tempfile
import unittest
from dataclasses import dataclass
from pathlib import Path

from release_switch_support import (
    REVOKE_STEP,
    TAG_TOKEN_STEP,
    UPLOAD_STEP,
    field,
    job_violations,
    nightly_trigger_violations,
    nightly_violations,
    publish_violations,
    step_violations,
    tag_token_violations,
)
from release_test_support import PUBLISHED_DEPS, WORKSPACE, load_crates_io, load_gate

ROOT = Path(__file__).resolve().parents[2]
LOCAL_QUINT = ROOT / "node_modules" / ".bin" / "quint"
QUINT = str(LOCAL_QUINT) if LOCAL_QUINT.is_file() else shutil.which("quint")
QUINT_SPEC_PATH = ROOT / "tools" / "xtask" / "specs" / "boundary" / "release_path_boundary.qnt"
BUMP_WORKFLOW_PATH = ROOT / ".github" / "workflows" / "lib-bump-version.yml"
RELEASE_WORKFLOW_PATH = ROOT / ".github" / "workflows" / "lib-release.yml"
NIGHTLY_WORKFLOW_PATH = ROOT / ".github" / "workflows" / "nightly-release.yml"

HEX_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
PINNED_ACTION_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+@[0-9a-f]{40}$")
USES_LINE_RE = re.compile(r"^\s*-?\s*uses:\s*([^\s#]+)")
JOB_HEADER_RE = re.compile(r"^  ([A-Za-z0-9_-]+):\s*$")
SHA256_VERIFY_CMD_RE = re.compile(
    r"(?:crates-io\.py\s+verify-crates\b"
    r"|\bsha256sum\b[^\n;&|]*(?:-c|--check)\b"
    r"|\bshasum\b[^\n;&|]*(?:-a\s*256|--algorithm(?:=|\s+)256)[^\n;&|]*(?:-c|--check)\b)",
    re.IGNORECASE,
)
PUBLISH_NO_VERIFY_CMD_RE = re.compile(r"--no-verify|crates-io\.py\s+publish-loop")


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


def workspace_quint_spec(order: list[str]) -> str:
    """Run the same state machine with the workspace graph and the publisher's actual order."""
    spec = QUINT_SPEC_PATH.read_text(encoding="utf-8")
    start = spec.index("Map(", spec.index("pure val DEPENDENCIES"))
    end = spec.index("  // fraktor-added:", start)
    entries = []
    for name, deps in PUBLISHED_DEPS.items():
        args = ", ".join(map(json.dumps, sorted(deps)))
        entries.append(f"{json.dumps(name)} -> Set({args})")
    spec = spec[:start] + "Map(" + ",\n".join(entries) + ")\n" + spec[end:]
    start = spec.index("    .then(uploadCrate", spec.index("run fullReleaseTest"))
    end = spec.index("    .then(finishPublish)", start)
    crates = [f"{{ name: {json.dumps(name)} }}" for name in order]
    steps = "".join(f"    .then(uploadCrate({crate})).then(confirmCrate({crate}))\n" for crate in crates)
    return spec[:start] + steps + spec[end:]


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
    status: dict[str, str] = dataclasses.field(init=False)
    publish_calls: dict[str, int] = dataclasses.field(init=False)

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


def _strip_yaml_comment(line: str) -> str:
    """Strip an unquoted YAML/shell comment starting at # after start-of-line or whitespace."""
    in_single = False
    in_double = False
    escaped = False
    for idx, ch in enumerate(line):
        if in_double:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_double = False
            continue
        if in_single:
            if ch == "'":
                in_single = False
            continue
        if ch == "'":
            in_single = True
        elif ch == '"':
            in_double = True
        elif ch == "#" and (idx == 0 or line[idx - 1].isspace()):
            return line[:idx].rstrip()
    return line.rstrip()


def _indent_of(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def _unquote(value: str) -> str:
    text = value.strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in ("'", '"'):
        return text[1:-1]
    return text


def _first_key_indent(lines: list[str]) -> int | None:
    for line in lines:
        cleaned = _strip_yaml_comment(line)
        if cleaned.strip():
            return _indent_of(cleaned)
    return None


def _parse_inline_mapping(raw: str) -> dict[str, str]:
    inner = raw[1:-1].strip()
    if not inner:
        return {}
    mapping: dict[str, str] = {}
    for entry in inner.split(","):
        if ":" not in entry:
            continue
        key, val = entry.split(":", 1)
        mapping[_unquote(key)] = _unquote(val)
    return mapping


def _parse_permissions(text: str, base_indent: int | None = None) -> tuple[bool, str | dict[str, str]]:
    """Parse a workflow-level or job-level permissions block without external YAML deps."""
    lines = text.splitlines()
    indent = _first_key_indent(lines) if base_indent is None else base_indent
    if indent is None:
        return False, {}
    for idx, line in enumerate(lines):
        cleaned = _strip_yaml_comment(line)
        if not cleaned.strip() or _indent_of(cleaned) != indent:
            continue
        stripped = cleaned.lstrip(" ")
        if not stripped.startswith("permissions:"):
            continue
        raw = stripped[len("permissions:") :].strip()
        if raw.startswith("{") and raw.endswith("}"):
            return True, _parse_inline_mapping(raw)
        if raw:
            return True, _unquote(raw)
        mapping: dict[str, str] = {}
        for sub in lines[idx + 1 :]:
            sub_clean = _strip_yaml_comment(sub)
            if not sub_clean.strip():
                continue
            if _indent_of(sub_clean) <= indent:
                break
            if ":" in sub_clean:
                key, val = sub_clean.strip().split(":", 1)
                mapping[_unquote(key)] = _unquote(val)
        return True, mapping
    return False, {}


def _permissions_grant_oidc(perm: str | dict[str, str]) -> bool:
    if isinstance(perm, str):
        return perm.lower() == "write-all"
    return perm.get("id-token", "").lower() == "write"


def _parse_job_needs(job_text: str) -> set[str]:
    """Extract job IDs declared in a job's structural needs: field."""
    lines = job_text.splitlines()
    indent = _first_key_indent(lines)
    if indent is None:
        return set()
    for idx, line in enumerate(lines):
        cleaned = _strip_yaml_comment(line)
        if not cleaned.strip() or _indent_of(cleaned) != indent:
            continue
        stripped = cleaned.lstrip(" ")
        if not stripped.startswith("needs:"):
            continue
        raw = stripped[len("needs:") :].strip()
        if raw.startswith("[") and raw.endswith("]"):
            return {_unquote(item) for item in raw[1:-1].split(",") if _unquote(item)}
        if raw:
            return {_unquote(raw)}
        needs: set[str] = set()
        for sub in lines[idx + 1 :]:
            sub_clean = _strip_yaml_comment(sub)
            if not sub_clean.strip():
                continue
            sub_indent = _indent_of(sub_clean)
            item = sub_clean.strip()
            if sub_indent < indent or (sub_indent == indent and not item.startswith("- ")):
                break
            if item.startswith("- "):
                name = _unquote(item[2:])
                if name:
                    needs.add(name)
        return needs
    return set()


def _parse_step_run_entry(step_lines: list[str], step_indent: int) -> tuple[str, bool, bool] | None:
    """Parse (run_command, has_if, continue_on_error) from a single YAML step slice."""
    normalized: list[str] = []
    for pos, raw_line in enumerate(step_lines):
        if pos == 0:
            prefix = " " * step_indent + "- "
            if raw_line.startswith(prefix):
                normalized.append(" " * (step_indent + 2) + raw_line[len(prefix) :])
                continue
        normalized.append(raw_line)

    prop_indent = _first_key_indent(normalized)
    if prop_indent is None:
        return None
    has_if = False
    continue_on_error = False
    command = ""
    idx = 0
    while idx < len(normalized):
        raw_line = normalized[idx]
        cleaned = _strip_yaml_comment(raw_line)
        if not cleaned.strip() or _indent_of(cleaned) != prop_indent:
            idx += 1
            continue
        stripped = cleaned.lstrip(" ")
        if stripped.startswith("if:") and stripped[len("if:") :].strip():
            has_if = True
            idx += 1
            continue
        if stripped.startswith("continue-on-error:"):
            val = _unquote(stripped[len("continue-on-error:") :]).lower()
            if val and val != "false":
                continue_on_error = True
            idx += 1
            continue
        if stripped.startswith("run:"):
            rhs = stripped[len("run:") :].strip()
            if rhs in ("|", "|-", "|+", ">", ">-", ">+"):
                idx += 1
                body_lines: list[str] = []
                while idx < len(normalized):
                    raw_sub = normalized[idx]
                    if not raw_sub.strip():
                        idx += 1
                        continue
                    if _indent_of(raw_sub) <= prop_indent:
                        break
                    exec_line = _strip_yaml_comment(raw_sub).strip()
                    if exec_line:
                        body_lines.append(exec_line)
                    idx += 1
                command = "\n".join(body_lines)
                continue
            command = _strip_yaml_comment(_unquote(rhs)).strip()
        idx += 1
    return (command, has_if, continue_on_error) if command else None


def _extract_job_run_steps(job_text: str) -> list[tuple[str, bool, bool]]:
    """Extract comment-stripped (command, has_if, continue_on_error) tuples for each run: step."""
    lines = job_text.splitlines()
    indent = _first_key_indent(lines)
    if indent is None:
        return []
    steps_start: int | None = None
    for idx, line in enumerate(lines):
        cleaned = _strip_yaml_comment(line)
        if cleaned.strip() and _indent_of(cleaned) == indent and cleaned.lstrip(" ").startswith("steps:"):
            steps_start = idx + 1
            break
    if steps_start is None:
        return []

    step_block: list[str] = []
    for line in lines[steps_start:]:
        cleaned = _strip_yaml_comment(line)
        if cleaned.strip():
            sub_indent = _indent_of(cleaned)
            if sub_indent < indent or (sub_indent == indent and not cleaned.strip().startswith("- ")):
                break
        step_block.append(line)

    step_indent: int | None = None
    for line in step_block:
        cleaned = _strip_yaml_comment(line)
        if cleaned.strip().startswith("- "):
            step_indent = _indent_of(cleaned)
            break
    if step_indent is None:
        return []

    slices: list[list[str]] = []
    current: list[str] = []
    for line in step_block:
        cleaned = _strip_yaml_comment(line)
        if cleaned.strip().startswith("- ") and _indent_of(cleaned) == step_indent:
            if current:
                slices.append(current)
            current = [line]
        elif current:
            current.append(line)
    if current:
        slices.append(current)

    entries: list[tuple[str, bool, bool]] = []
    for step_lines in slices:
        parsed = _parse_step_run_entry(step_lines, step_indent)
        if parsed is not None:
            entries.append(parsed)
    return entries


def _validate_package_permissions(release_text: str, package_job: str) -> list[str]:
    errors: list[str] = []
    wf_has_perm, wf_perm = _parse_permissions(release_text, base_indent=0)
    pkg_has_perm, pkg_perm = _parse_permissions(package_job)
    if wf_has_perm and isinstance(wf_perm, str) and wf_perm.lower() == "write-all":
        errors.append("lib-release.yml must not set workflow-level permissions: write-all")
    if pkg_has_perm:
        if _permissions_grant_oidc(pkg_perm):
            errors.append("package job must not request id-token: write or write-all")
    elif not wf_has_perm or _permissions_grant_oidc(wf_perm):
        errors.append("package job must declare restricted permissions or inherit safe workflow-level permissions")
    return errors


def _validate_publish_steps(publish_job: str) -> list[str]:
    errors: list[str] = []
    _pub_has_perm, pub_perm = _parse_permissions(publish_job)
    if not (isinstance(pub_perm, dict) and pub_perm.get("id-token", "").lower() == "write"):
        errors.append("publish job must request id-token: write for OIDC")

    steps = _extract_job_run_steps(publish_job)
    first_sha256: tuple[int, int] | None = None
    first_no_verify: tuple[int, int] | None = None
    for step_idx, (cmd, has_if, continue_on_error) in enumerate(steps):
        if first_sha256 is None and not has_if and not continue_on_error:
            sha_match = SHA256_VERIFY_CMD_RE.search(cmd)
            if sha_match:
                first_sha256 = (step_idx, sha_match.start())
        if first_no_verify is None:
            nv_match = PUBLISH_NO_VERIFY_CMD_RE.search(cmd)
            if nv_match:
                first_no_verify = (step_idx, nv_match.start())

    if first_no_verify is None:
        errors.append("publish job must publish with --no-verify against pre-verified artifacts")
    if first_sha256 is None:
        errors.append("publish job must verify SHA-256 manifest before publishing")
    elif first_no_verify is not None and first_sha256 >= first_no_verify:
        errors.append("publish job must verify SHA-256 manifest strictly before --no-verify publish")
    return errors


def _parse_workflow_env(workflow_text: str) -> dict[str, str]:
    """Parse effective workflow-level env: key-value pairs, ignoring YAML comments."""
    lines = workflow_text.splitlines()
    for idx, line in enumerate(lines):
        cleaned = _strip_yaml_comment(line)
        if not cleaned.strip() or _indent_of(cleaned) != 0:
            continue
        if not cleaned.startswith("env:"):
            continue
        raw = cleaned[len("env:") :].strip()
        if raw.startswith("{") and raw.endswith("}"):
            return _parse_inline_mapping(raw)
        mapping: dict[str, str] = {}
        for sub in lines[idx + 1 :]:
            sub_clean = _strip_yaml_comment(sub)
            if not sub_clean.strip():
                continue
            if _indent_of(sub_clean) == 0:
                break
            if ":" in sub_clean:
                key, val = sub_clean.strip().split(":", 1)
                mapping[_unquote(key)] = _unquote(val)
        return mapping
    return {}


def validate_release_workflow_contract(bump_text: str, release_text: str) -> list[str]:
    """Validate structural security invariants for R4 release workflows."""
    errors: list[str] = []
    bump_env = _parse_workflow_env(bump_text)
    if bump_env.get("PUSH_RELEASE_TAG") != "true":
        errors.append("lib-bump-version.yml must hardcode PUSH_RELEASE_TAG to 'true'")
    release_env = _parse_workflow_env(release_text)
    if release_env.get("PUSH_RELEASE_TAG") != "true":
        errors.append("lib-release.yml must hardcode PUSH_RELEASE_TAG to 'true'")
    if release_env.get("PUBLISH_CRATES_IO") != "true":
        errors.append("lib-release.yml must hardcode PUBLISH_CRATES_IO to 'true'")
    for label, text in (("lib-bump-version.yml", bump_text), ("lib-release.yml", release_text)):
        for ref in _find_unpinned_uses(text):
            errors.append(f"{label} uses non-SHA-pinned action: {ref}")

    jobs = _split_workflow_jobs(release_text)
    package_job = jobs.get("package", "")
    publish_job = jobs.get("publish", "")
    confirm_job = jobs.get("confirm", "")
    github_release_job = jobs.get("github-release", "")
    if not package_job:
        errors.append("lib-release.yml missing package job")
    else:
        errors.extend(_validate_package_permissions(release_text, package_job))
    if not publish_job:
        errors.append("lib-release.yml missing publish job")
    else:
        if "package" not in _parse_job_needs(publish_job):
            errors.append("publish job must depend on package")
        errors.extend(_validate_publish_steps(publish_job))
    # The Trusted Publisher of every crate names the environment, whose rules admit only `main` and release tags.
    environments = {name: field(text, "environment", 4) for name, text in jobs.items()}
    for name, environment in environments.items():
        if environment != ("release" if name == "publish" else None):
            errors.append(f"{name} job runs in the environment {environment}")
    if not confirm_job:
        errors.append("lib-release.yml missing confirm job")
    elif "publish" not in _parse_job_needs(confirm_job):
        errors.append("confirm job must depend on publish")
    if not github_release_job or "confirm" not in _parse_job_needs(github_release_job):
        errors.append("github-release job must depend on confirm")
    return errors


class WorkspaceDagAndQuintParityTests(unittest.TestCase):
    def test_publisher_covers_every_published_crate_in_dependency_order(self) -> None:
        plan = load_crates_io().compute_publish_order(WORKSPACE)
        self.assertEqual([list(layer) for layer in plan.layers], compute_layers(PUBLISHED_DEPS))
        self.assertEqual(validate_topological_order(plan.ordered, PUBLISHED_DEPS), [])

    @unittest.skipUnless(QUINT, "requires the Quint CLI")
    def test_quint_release_with_workspace_dependencies(self) -> None:
        order = load_crates_io().compute_publish_order(WORKSPACE).ordered
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "release_path_boundary.qnt"
            path.write_text(workspace_quint_spec(order), encoding="utf-8")
            subprocess.run([QUINT, "test", str(path), "--backend=typescript", "--match=fullReleaseTest"], check=True)


class TopologicalOrderingPropertyTests(unittest.TestCase):
    """Property and negative-control tests for topological ordering."""

    def test_randomized_layer_permutations_are_valid_topological_orders(self) -> None:
        dag = PUBLISHED_DEPS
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
        dag = PUBLISHED_DEPS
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
        dag = PUBLISHED_DEPS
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
        crates = sorted(PUBLISHED_DEPS)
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
    """Property tests for partial-failure idempotent resume across all publishable crates."""

    def test_crash_at_every_single_operation_boundary_converges_idempotently(self) -> None:
        dag = PUBLISHED_DEPS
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
        dag = PUBLISHED_DEPS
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
  PUSH_RELEASE_TAG: 'true'
jobs:
  bump:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@de0fac2e4500dabe0009e67214ff5f5447ce83dd
"""

    VALID_PUBLISH_STEPS = (
        "      - run: python3 .github/crates-io.py verify-crates"
        " --manifest release-manifest.json --crates-dir crates\n"
        "      - run: python3 .github/crates-io.py publish-loop"
        ' --manifest release-manifest.json --sha "$SHA" --crates-dir crates --lockfile Cargo.lock'
    )

    VALID_RELEASE = f"""\
name: Release
env:
  PUSH_RELEASE_TAG: 'true'
  PUBLISH_CRATES_IO: 'true'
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
    environment: release
    permissions:
      id-token: write
    steps:
      - uses: actions/checkout@de0fac2e4500dabe0009e67214ff5f5447ce83dd
{VALID_PUBLISH_STEPS}
  confirm:
    needs: [publish]
    runs-on: ubuntu-latest
    steps:
      - run: python3 .github/crates-io.py confirm --crate fraktor-actor --version 0.1.0 --sha256 deadbeef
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
            ("bump_tag_switch_off", self.VALID_BUMP.replace("'true'", "'false'"), self.VALID_RELEASE),
            (
                "release_tag_switch_off",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace("PUSH_RELEASE_TAG: 'true'", "PUSH_RELEASE_TAG: 'false'"),
            ),
            (
                "crates_io_switch_off",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace("PUBLISH_CRATES_IO: 'true'", "PUBLISH_CRATES_IO: 'false'"),
            ),
            (
                "publish_without_the_environment",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace("    environment: release\n", ""),
            ),
            (
                "publish_in_another_environment",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace("environment: release", "environment: staging"),
            ),
            (
                "another_job_in_the_environment",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    "    needs: [publish]\n", "    needs: [publish]\n    environment: release\n"
                ),
            ),
            (
                "crates_io_switch_missing",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace("  PUBLISH_CRATES_IO: 'true'\n", ""),
            ),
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
            (
                "missing_no_verify",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    self.VALID_PUBLISH_STEPS,
                    "      - run: python3 .github/crates-io.py verify-crates --manifest release-manifest.json\n"
                    "      - run: cargo publish --locked",
                ),
            ),
            (
                "missing_sha256",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    self.VALID_PUBLISH_STEPS,
                    '      - run: python3 .github/crates-io.py publish-loop --manifest release-manifest.json --sha "$SHA"',
                ),
            ),
            (
                "missing_confirm_dep",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace("needs: [confirm]", "needs: [publish]"),
            ),
            (
                "confirm_only_in_comment_and_step",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    '    needs: [confirm]\n    runs-on: ubuntu-latest\n    steps:\n      - run: gh release create "$TAG"',
                    '    needs: [publish]\n    # confirm is mentioned only in a comment\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo "confirm" && gh release create "$TAG"',
                ),
            ),
            (
                "package_permissions_write_all",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace("    permissions:\n      contents: read", "    permissions: write-all"),
            ),
            (
                "workflow_level_oidc_inherited_by_package",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    "name: Release\n", "name: Release\npermissions:\n  id-token: write\n"
                ).replace("    permissions:\n      contents: read\n", ""),
            ),
            (
                "workflow_level_write_all",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace("name: Release\n", "name: Release\npermissions: write-all\n"),
            ),
            (
                "package_and_workflow_omit_permissions",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace("    permissions:\n      contents: read\n", ""),
            ),
            (
                "sha256_after_publish_steps",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    self.VALID_PUBLISH_STEPS,
                    "      - run: cargo publish --no-verify\n      - run: sha256sum -c manifest.sha256",
                ),
            ),
            (
                "sha256_after_publish_multiline_run",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    self.VALID_PUBLISH_STEPS,
                    "      - run: |\n          cargo publish --no-verify\n          sha256sum -c manifest.sha256",
                ),
            ),
            (
                "sha256_only_in_comment_and_step_name",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    self.VALID_PUBLISH_STEPS,
                    "      - name: Verify sha256 manifest\n"
                    "        run: |\n"
                    "          # sha256sum -c manifest.sha256\n"
                    "          cargo publish --no-verify",
                ),
            ),
            (
                "no_verify_only_in_comment",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    self.VALID_PUBLISH_STEPS,
                    "      - run: |\n          sha256sum -c manifest.sha256\n          # cargo publish --no-verify",
                ),
            ),
            (
                "publish_loop_before_verify_crates",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    self.VALID_PUBLISH_STEPS,
                    "      - run: python3 .github/crates-io.py publish-loop --manifest release-manifest.json\n"
                    "      - run: python3 .github/crates-io.py verify-crates --manifest release-manifest.json",
                ),
            ),
            (
                "echo_sha256_not_verification_command",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    self.VALID_PUBLISH_STEPS, "      - run: echo sha256\n      - run: cargo publish --no-verify"
                ),
            ),
            (
                "unsupported_release_gate_verify_sha256",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    self.VALID_PUBLISH_STEPS, "      - run: python3 .github/release-gate.py --verify-sha256 --no-verify"
                ),
            ),
            (
                "verify_step_conditional_if_false",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    self.VALID_PUBLISH_STEPS,
                    "      - name: Verify sealed archives\n"
                    "        if: ${{ false }}\n"
                    "        run: python3 .github/crates-io.py verify-crates --manifest release-manifest.json --crates-dir crates\n"
                    "      - name: Publish\n"
                    '        run: python3 .github/crates-io.py publish-loop --manifest release-manifest.json --sha "$SHA"',
                ),
            ),
            (
                "verify_step_continue_on_error_true",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    self.VALID_PUBLISH_STEPS,
                    "      - name: Verify sealed archives\n"
                    "        continue-on-error: true\n"
                    "        run: python3 .github/crates-io.py verify-crates --manifest release-manifest.json --crates-dir crates\n"
                    "      - name: Publish\n"
                    '        run: python3 .github/crates-io.py publish-loop --manifest release-manifest.json --sha "$SHA"',
                ),
            ),
            (
                "commented_true_crates_io_switch_with_effective_false",
                self.VALID_BUMP,
                self.VALID_RELEASE.replace(
                    "  PUBLISH_CRATES_IO: 'true'", "  # PUBLISH_CRATES_IO: 'true'\n  PUBLISH_CRATES_IO: 'false'"
                ),
            ),
            ("missing_publish_package_dep", self.VALID_BUMP, self.VALID_RELEASE.replace("    needs: [package]\n", "")),
            ("missing_confirm_publish_dep", self.VALID_BUMP, self.VALID_RELEASE.replace("    needs: [publish]\n", "")),
        ]
        for name, bump_text, release_text in cases:
            with self.subTest(case=name):
                errors = validate_release_workflow_contract(bump_text, release_text)
                self.assertTrue(errors, f"expected contract violation for {name}")

    def test_valid_structural_variants_pass(self) -> None:
        variants = [
            (
                "scalar_needs_and_inline_package_permissions",
                self.VALID_RELEASE.replace(
                    "    permissions:\n      contents: read", "    permissions: { contents: read }"
                ).replace("needs: [confirm]", "needs: confirm"),
            ),
            (
                "block_list_needs_and_ordered_steps",
                self.VALID_RELEASE.replace("needs: [confirm]", "needs:\n      - publish\n      - confirm").replace(
                    self.VALID_PUBLISH_STEPS,
                    "      - name: Verify digest\n"
                    "        run: sha256sum -c manifest.sha256\n"
                    "      - name: Publish\n"
                    "        run: cargo publish --no-verify",
                ),
            ),
            (
                "workflow_level_read_only_inherited_by_package",
                self.VALID_RELEASE.replace(
                    "name: Release\n", "name: Release\npermissions:\n  contents: read\n"
                ).replace("    permissions:\n      contents: read\n", ""),
            ),
            (
                "crates_io_verify_crates_before_publish_loop",
                self.VALID_RELEASE.replace(
                    self.VALID_PUBLISH_STEPS,
                    "      - name: Verify sealed archives\n"
                    "        run: |\n"
                    "          set -euo pipefail\n"
                    "          python3 .github/crates-io.py verify-crates --manifest release-manifest.json --crates-dir crates\n"
                    "      - name: Publish via crates-io.py\n"
                    "        run: |\n"
                    "          set -euo pipefail\n"
                    '          python3 .github/crates-io.py publish-loop --manifest release-manifest.json --sha "$SHA"',
                ),
            ),
            (
                "indentless_needs_across_all_release_jobs",
                self.VALID_RELEASE.replace("    needs: [package]", "    needs:\n    - package")
                .replace("    needs: [publish]", "    needs:\n    - publish")
                .replace("    needs: [confirm]", "    needs:\n    - confirm"),
            ),
        ]
        for name, release_text in variants:
            with self.subTest(variant=name):
                self.assertEqual(validate_release_workflow_contract(self.VALID_BUMP, release_text), [])

    def test_indentless_needs_stops_at_next_mapping_key(self) -> None:
        job_text = "    needs:\n    - package\n    runs-on: ubuntu-latest\n    steps:\n    - confirm\n"
        self.assertEqual(_parse_job_needs(job_text), {"package"})

    def test_live_release_workflows_exist_and_satisfy_contract(self) -> None:
        self.assertTrue(BUMP_WORKFLOW_PATH.is_file(), f"missing {BUMP_WORKFLOW_PATH}")
        self.assertTrue(RELEASE_WORKFLOW_PATH.is_file(), f"missing {RELEASE_WORKFLOW_PATH}")
        bump_text = BUMP_WORKFLOW_PATH.read_text(encoding="utf-8")
        release_text = RELEASE_WORKFLOW_PATH.read_text(encoding="utf-8")
        self.assertEqual(validate_release_workflow_contract(bump_text, release_text), [])

        jobs = _split_workflow_jobs(release_text)
        semver_job = jobs.get("semver-checks", "")
        self.assertTrue(semver_job, "lib-release.yml missing semver-checks job")
        self.assertIn("continue-on-error: true", semver_job)
        self.assertIn("--default-features", semver_job)
        self.assertIn("--only-explicit-features", semver_job)
        self.assertNotIn("--no-default-features", semver_job)
        self.assertIn("sha256sum --check --strict", semver_job)
        self.assertIn("package", _parse_job_needs(semver_job))

        self.assertIn("actions/create-github-app-token@", bump_text)
        self.assertIn("git fetch --no-tags origin +refs/heads/main:refs/remotes/origin/main", bump_text)
        self.assertIn("git fetch --no-tags origin +refs/heads/main:refs/remotes/origin/main", release_text)
        self.assertIn("--force-with-lease=refs/heads/${branch}:${remote_sha}", bump_text)

        docs_job = jobs.get("docs-deploy", "")
        self.assertTrue(docs_job, "lib-release.yml missing docs-deploy job")
        self.assertIn("confirm", _parse_job_needs(docs_job))
        _docs_has_perm, docs_perm = _parse_permissions(docs_job)
        self.assertFalse(_permissions_grant_oidc(docs_perm))
        self.assertEqual(docs_perm, {"contents": "read"})


class ReleaseSwitchTests(unittest.TestCase):
    """Run the job conditions and step scripts of lib-release.yml with each switch on and off."""

    LIVE_AND_PUBLISH = "needs.package.outputs.live == 'true' && needs.package.outputs.publish-crates-io == 'true' }}\n"

    @staticmethod
    def violations(text: str) -> set[str]:
        jobs = _split_workflow_jobs(text)
        found = job_violations(text, _parse_job_needs, jobs) | step_violations(text)
        return found | publish_violations(text, jobs["publish"])

    def test_live_workflow_keeps_the_switch_contract(self) -> None:
        self.assertEqual(self.violations(RELEASE_WORKFLOW_PATH.read_text(encoding="utf-8")), set())

    def test_each_broken_switch_is_named(self) -> None:
        live = RELEASE_WORKFLOW_PATH.read_text(encoding="utf-8")

        def ungate(job: str) -> tuple[str, str]:
            text = live[live.index(f"\n  {job}:\n") : live.index("    steps:", live.index(f"\n  {job}:\n"))]
            return text, text.replace(self.LIVE_AND_PUBLISH, "needs.package.outputs.live == 'true' }}\n")

        guard = ' || [ "${PUBLISH_CRATES_IO:-false}" != "true" ]'
        other_code = "the job with id-token: write runs the code of another commit than the release"
        outlast = "the steps of the publish job can outlast it, and the revocation is then skipped"
        cases = [
            (*ungate("publish"), "publish runs without PUBLISH_CRATES_IO"),
            (*ungate("confirm"), "confirm runs without PUBLISH_CRATES_IO"),
            (*ungate("docs-deploy"), "docs-deploy runs without PUBLISH_CRATES_IO"),
            ('publish_crates_io="false"\n', 'publish_crates_io="true"\n', "docs-deploy runs without PUBLISH_CRATES_IO"),
            (" needs.package.result == 'success' &&", "", "github-release runs after package failed"),
            ("!cancelled()", "always()", "github-release runs after a cancel"),
            ("${{ !cancelled() && ", "${{ ", "github-release is skipped without PUBLISH_CRATES_IO"),
            (" && needs.confirm.result == 'success'", "", "github-release runs after confirm failed"),
            ("== 'false' && needs.confirm", "!= '' && needs.confirm", "github-release runs after publish failed"),
            ("create_args+=(--prerelease)", ":", "--prerelease is wrong for major 0"),
            ('"$TAG" == v0.*', '"$TAG" == v*', "--prerelease is wrong for major 1"),
            ('"$TAG" == v0.*', '"$TAG" == v*0.*', "--prerelease is wrong for major 10"),
            ('--notes-file "$RUNNER_TEMP', '--notes "', "the categorized release notes are not passed"),
            ('"${manifest}#${RELEASE_SHA}"', '"${manifest}"', "release-manifest.json is not attached"),
            (guard, "", "step has no PUBLISH_CRATES_IO guard: Record post-confirm documentation deploy hook state"),
            ("pkg_args+=(--exclude-lockfile)", ":", "cargo package resolves unpublished crates on crates.io"),
            ("        if: ${{ always() }}\n", "", "the crates.io tokens are not revoked after a failure"),
            ("if: ${{ always() }}", "if: ${{ !cancelled() }}", "the crates.io tokens are not revoked after a cancel"),
            (
                'revoke-tokens --token-file "$RUNNER_TEMP/crates-io-tokens"',
                'revoke-tokens --token-file "$RUNNER_TEMP/other"',
                "the revocation reads another token file than the publish loop writes",
            ),
            ("ref: ${{ needs.package.outputs.sha }}", "ref: refs/heads/main", other_code),
            ("          ref: ${{ needs.package.outputs.sha }}\n", "", other_code),
            ("        timeout-minutes: 62\n", "", "a step of the publish job has no time limit"),
            ("    timeout-minutes: 90\n", "    timeout-minutes: 75\n", outlast),
            ("        timeout-minutes: 62\n", "        timeout-minutes: 70\n", outlast),
            ("--deadline 3600", "--deadline 3900", f"step does not end by itself within its time limit: {UPLOAD_STEP}"),
            (" --deadline 120", "", f"step does not end by itself within its time limit: {REVOKE_STEP}"),
        ]
        for old, new, expected in cases:
            with self.subTest(expected=expected, new=new.strip()[:60]):
                self.assertIn(old, live)
                broken = live.replace(old, new)
                self.assertNotEqual(broken, live)
                self.assertIn(expected, self.violations(broken))

    def test_nightly_tags_never_reach_the_milestone_release(self) -> None:
        live = RELEASE_WORKFLOW_PATH.read_text(encoding="utf-8")
        for old, new, expected in (
            ("", "", None),
            ("      - '!v*-*'\n", "", "a nightly tag starts lib-release.yml"),
            ("&& !contains(github.ref_name, '-')", "", "package runs for a nightly tag"),
        ):
            with self.subTest(expected=expected):
                text = live.replace(old, new) if old else live
                found = nightly_trigger_violations(text, _parse_job_needs, _split_workflow_jobs(text))
                self.assertEqual(found, set()) if expected is None else self.assertIn(expected, found)

    def test_nightly_workflow_makes_only_a_pre_release(self) -> None:
        live = NIGHTLY_WORKFLOW_PATH.read_text(encoding="utf-8")
        main_only = "    if: ${{ github.ref == 'refs/heads/main' }}\n"
        for old, new, expected in (
            ("", "", None),
            ("contents: write", "id-token: write", "nightly-release.yml uses id-token"),
            ("gh release create", "cargo publish; gh release create", "nightly-release.yml uses cargo publish"),
            ("needs.plan.outputs.tag != ''", "true", "release is not skipped for the tag ''"),
            ("inputs.dry_run != false", "false", "release runs for a dry run"),
            ("inputs.dry_run != false", "true", "release is skipped for a manual release"),
            ("github.event_name == 'workflow_dispatch' &&", "true ||", "release is skipped for a scheduled run"),
            (" && github.ref == 'refs/heads/main'", "", "release runs for a manual release of a branch"),
            (
                "    name: Plan nightly",
                f"{main_only}    name: Plan nightly",
                "plan is skipped for a dry run of a branch",
            ),
            ("default: true", "default: false", "a manual run is no dry run by default"),
            (
                "format('nightly-release-dry-run-{0}', github.run_id)",
                "'nightly-release'",
                "a dry run displaces a waiting release",
            ),
            ("--prerelease", "--draft", "the nightly is not a pre-release with notes on the commit of the run"),
            ("-nightly\\.[0-9]{8}-[0-9]{2}$", "", "the nightly workflow releases a milestone tag"),
            ("if gh release view", "if ! gh release view", "a rerun fails when the nightly release exists"),
            (
                "if gh release view",
                "if true || gh release view",
                "the nightly is not a pre-release with notes on the commit of the run",
            ),
            ('gh release view "$TAG"', "gh release view", "a rerun looks for another release"),
        ):
            with self.subTest(expected=expected):
                self.assertIn(old, live)
                text = live.replace(old, new) if old else live
                found = nightly_violations(text, _parse_job_needs, _split_workflow_jobs(text))
                self.assertEqual(found, set()) if expected is None else self.assertIn(expected, found)

    def test_release_tag_is_pushed_with_the_app_token(self) -> None:
        live = BUMP_WORKFLOW_PATH.read_text(encoding="utf-8")
        job = _split_workflow_jobs(live)["tag-release"]
        self.assertEqual(tag_token_violations(live, job), set())

        contents = "          permission-contents: write\n"
        app_token = "GH_TOKEN: ${{ steps.app.outputs.token }}"
        too_wide = "the token is not limited to contents: write of the merge line app"
        for old, new, expected in (
            (TAG_TOKEN_STEP, "Other", "the tag job creates no GitHub App token"),
            ("@f418cff399f7aef4c2f0ad47e25ca7a6abbdd6fc", "@v3", "the token action is not the pinned one"),
            (contents, contents + "          permission-pull-requests: write\n", too_wide),
            (contents, "", too_wide),
            (" && steps.verify.outputs.tag != ''", "", "a token is created without a verified tag"),
            (app_token, "GH_TOKEN: ${{ github.token }}", "the push does not get the app token"),
            (app_token, "RELEASE_TAG_TOKEN: x", "lib-bump-version.yml uses the personal RELEASE_TAG_TOKEN"),
            ('"$GH_TOKEN"', '"$OTHER"', "the tag is not pushed with the app token"),
            ('"${PUSH_RELEASE_TAG:-false}" != "true"', '"" = "x"', "the push step has no PUSH_RELEASE_TAG guard"),
        ):
            with self.subTest(expected=expected, new=new.strip()[:60]):
                self.assertIn(old, job)
                broken = job.replace(old, new)
                self.assertIn(expected, tag_token_violations(live.replace(job, broken), broken))

    def test_main_pushes_without_a_version_change_request_no_tag(self) -> None:
        """Every push that touches Cargo.toml or Cargo.lock reaches this check once the tag switch is on."""
        gate = load_gate()
        manifest = (ROOT / "Cargo.toml").read_text(encoding="utf-8")
        candidate = gate.Candidate("fraktor-io/fraktor-rs", "a" * 40, manifest, manifest, ("Cargo.lock",), (), {}, True)
        self.assertIsNone(gate.check_candidate("tag", candidate))


if __name__ == "__main__":
    unittest.main()
