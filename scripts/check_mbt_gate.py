#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Structural quality and Option-B layer gate for MBT specs, replays, and tests (#2174).

Design and violation code specification: docs/design/mbt-definition-and-gate.md.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tomllib
from collections import Counter
from collections.abc import Iterable
from pathlib import Path
from unicodedata import normalize

sys.path.insert(0, str(Path(__file__).resolve().parent))

from bug_pr_mbt_routes import rust_test_path  # noqa: E402
from check_mbt_gate_io import check_io_adaptor_coverage, io_adaptor_prefixes, select_io_adaptor_replays  # noqa: E402
from check_mbt_gate_negative import check_negative_replays  # noqa: E402
from check_mbt_gate_proof_parts import replay_exempt_proof_parts  # noqa: E402
from check_mbt_gate_scan import (  # noqa: E402
    ReplayEntry,
    Violation,
    check_mbt_source_quality,
    check_qnt_files,
    check_unregistered_mbt_files,
    fail,
    qnt_has_run,
)
from check_mbt_gate_traces import check_trace_rules  # noqa: E402
from workspace_crates import WorkspaceCrate, WorkspaceCratesError, load_workspace_crates  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
VALID_LAYERS = frozenset({"runtime", "io-adaptor", "domain"})
VALID_ROLES = frozenset({"positive", "negative"})
VALID_MODES = frozenset({"fixture", "quint-connect"})
REQUIRED_STR_FIELDS = ("spec", "source", "target", "test", "job", "step")
FIDELITY_VIOLATION_RE = re.compile(r"^\[([A-Z0-9_]+)\] ([^:\s]+): (.*)$")


def discover_crates(root: Path, workspace_crates: Iterable[WorkspaceCrate] | None = None) -> set[str]:
    """Return workspace crate names from Cargo metadata and standalone packages under tools/."""
    crates: set[str] = {
        c.name
        for c in (load_workspace_crates(root, under_crates=False) if workspace_crates is None else workspace_crates)
    }
    tools_dir = root / "tools"
    if tools_dir.is_dir():
        for toml_path in (*tools_dir.glob("*/Cargo.toml"), *tools_dir.glob("xtask/*/Cargo.toml")):
            pkg = tomllib.loads(toml_path.read_text(encoding="utf-8")).get("package")
            if isinstance(pkg, dict) and isinstance(pkg.get("name"), str):
                crates.add(pkg["name"])
    return crates


def load_json_entries(directory: Path, root: Path, violations: list[Violation]) -> dict[str, tuple[str, dict]]:
    """Load `*.json` object entries from a registry directory."""
    entries: dict[str, tuple[str, dict]] = {}
    if not directory.is_dir():
        return entries
    for file_path in sorted(directory.glob("*.json")):
        rel = file_path.relative_to(root).as_posix()
        try:
            parsed = json.loads(file_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as error:
            fail(violations, "DEAD_REGISTRATION", rel, f"invalid JSON: {error}")
            continue
        if not isinstance(parsed, dict):
            fail(violations, "DEAD_REGISTRATION", rel, "registry entry must be a JSON object")
            continue
        entries[file_path.stem] = (rel, parsed)
    return entries


def check_layer_crate(entry: ReplayEntry, crates: set[str], violations: list[Violation]) -> None:
    """Validate `layer` and `target_crate` values and their Option-B alignment."""
    layer = entry.data.get("layer")
    if not isinstance(layer, str) or layer not in VALID_LAYERS:
        fail(violations, "INVALID_LAYER", entry.path, f"`layer` must be one of {sorted(VALID_LAYERS)}, got {layer!r}")
        return
    target_crate = entry.data.get("target_crate")
    if not isinstance(target_crate, str) or not target_crate or (crates and target_crate not in crates):
        fail(violations, "LAYER_CRATE_MISMATCH", entry.path, f"unknown `target_crate`: {target_crate!r}")
        return
    is_domain = target_crate.endswith("-domain")
    is_io = target_crate.startswith("fraktor-actor-adaptor-")
    if layer == "domain" and not is_domain:
        fail(
            violations, "LAYER_CRATE_MISMATCH", entry.path, f"`layer: domain` requires `*-domain`, got {target_crate!r}"
        )
    elif layer == "io-adaptor" and not is_io:
        fail(
            violations,
            "LAYER_CRATE_MISMATCH",
            entry.path,
            f"`layer: io-adaptor` requires `fraktor-actor-adaptor-*`, got {target_crate!r}",
        )
    elif layer == "runtime" and (is_domain or is_io):
        fail(violations, "LAYER_CRATE_MISMATCH", entry.path, f"`layer: runtime` cannot target {target_crate!r}")


def check_fixture_and_targets(entry: ReplayEntry, root: Path, violations: list[Violation]) -> None:
    """Verify `mode == fixture` paths (`fixture`/`fixtures`, `generator`) and optional `target_files`."""
    data = entry.data
    fixture, fixtures, generator = data.get("fixture"), data.get("fixtures"), data.get("generator")
    if data.get("mode") == "fixture":
        has_single = isinstance(fixture, str) and bool(fixture)
        has_multi = isinstance(fixtures, list) and bool(fixtures) and all(isinstance(p, str) and p for p in fixtures)
        if not (has_single or has_multi):
            fail(violations, "DEAD_REGISTRATION", entry.path, "`mode: fixture` requires `fixture` or `fixtures`")
        if not isinstance(generator, str) or not generator:
            fail(violations, "DEAD_REGISTRATION", entry.path, "`mode: fixture` requires `generator`")
    if isinstance(fixture, str) and fixture and not (root / fixture).is_file():
        fail(violations, "DEAD_REGISTRATION", entry.path, f"fixture does not exist: {fixture!r}")
    if isinstance(fixtures, list):
        for item in fixtures:
            if not isinstance(item, str) or not item or not (root / item).is_file():
                fail(violations, "DEAD_REGISTRATION", entry.path, f"fixture does not exist: {item!r}")
    if isinstance(generator, str) and generator and not (root / generator).is_file():
        fail(violations, "DEAD_REGISTRATION", entry.path, f"generator does not exist: {generator!r}")
    target_files = data.get("target_files")
    if isinstance(target_files, list):
        for target_file in target_files:
            if not isinstance(target_file, str) or not target_file or not (root / target_file).is_file():
                fail(violations, "DEAD_REGISTRATION", entry.path, f"target_file does not exist: {target_file!r}")


def check_replay_files_exist(entry: ReplayEntry, root: Path, violations: list[Violation]) -> None:
    """Verify referenced spec, source, test function, fixture(s), generator, and target_files exist."""
    data = entry.data
    spec = data.get("spec")
    if not isinstance(spec, str) or not spec or not (root / spec).is_file():
        fail(violations, "DEAD_REGISTRATION", entry.path, f"spec does not exist: {spec!r}")
    source = data.get("source")
    source_path = root / source if isinstance(source, str) and source else None
    if source_path is None or not source_path.is_file():
        fail(violations, "DEAD_REGISTRATION", entry.path, f"source does not exist: {source!r}")
    elif data.get("role") != "negative":
        test_name = data.get("test")
        if isinstance(test_name, str) and test_name:
            leaf = rust_test_path(test_name)[-1]
            src_text = normalize("NFC", source_path.read_text(encoding="utf-8"))
            if not re.search(rf"\bfn\s+(?:r#)?{re.escape(leaf)}\s*\(", src_text):
                fail(violations, "DEAD_REGISTRATION", entry.path, f"test function `{leaf}` not found in `{source}`")
    check_fixture_and_targets(entry, root, violations)


def check_negative_controls(entry: ReplayEntry, replays: dict[str, ReplayEntry], violations: list[Violation]) -> None:
    """Ensure every positive replay links to valid negative control replay IDs on the same spec."""
    if entry.data.get("role") == "negative":
        return
    controls = entry.data.get("negative_controls")
    if not isinstance(controls, list) or not controls:
        fail(
            violations,
            "MISSING_NEGATIVE_CONTROL",
            entry.path,
            "`role: positive` requires non-empty `negative_controls`",
        )
        return
    spec = entry.data.get("spec")
    for ref_id in controls:
        if not isinstance(ref_id, str) or ref_id not in replays:
            fail(violations, "INVALID_NEGATIVE_CONTROL_REF", entry.path, f"negative control `{ref_id}` does not exist")
            continue
        target = replays[ref_id]
        if target.data.get("role") != "negative":
            fail(
                violations,
                "INVALID_NEGATIVE_CONTROL_REF",
                entry.path,
                f"negative control `{ref_id}` must have `role: negative`",
            )
        elif target.data.get("spec") != spec:
            fail(
                violations,
                "INVALID_NEGATIVE_CONTROL_REF",
                entry.path,
                f"negative control `{ref_id}` targets different spec",
            )


def check_required_schema(entry: ReplayEntry, violations: list[Violation]) -> None:
    """Validate required fields, enums (`role`, `mode`), and `package`/`manifest` exclusivity."""
    data = entry.data
    for field in REQUIRED_STR_FIELDS:
        value = data.get(field)
        if not isinstance(value, str) or not value.strip():
            fail(violations, "INVALID_SCHEMA", entry.path, f"missing or empty required field `{field}`")
    role = data.get("role")
    if not isinstance(role, str) or role not in VALID_ROLES:
        fail(violations, "INVALID_SCHEMA", entry.path, f"`role` must be one of {sorted(VALID_ROLES)}, got {role!r}")
    mode = data.get("mode")
    if not isinstance(mode, str) or mode not in VALID_MODES:
        fail(violations, "INVALID_SCHEMA", entry.path, f"`mode` must be one of {sorted(VALID_MODES)}, got {mode!r}")
    has_pkg = isinstance(data.get("package"), str) and bool(data["package"].strip())
    has_manifest = isinstance(data.get("manifest"), str) and bool(data["manifest"].strip())
    invalid_unit = any(field in data and not isinstance(data[field], str) for field in ("package", "manifest"))
    if has_pkg == has_manifest or invalid_unit:
        fail(violations, "INVALID_SCHEMA", entry.path, "exactly one non-empty `package` or `manifest` is required")


def check_replay(
    entry: ReplayEntry, replays: dict[str, ReplayEntry], crates: set[str], root: Path, violations: list[Violation]
) -> None:
    """Validate one registration: schema, layer, referenced files, and negative controls."""
    check_required_schema(entry, violations)
    check_layer_crate(entry, crates, violations)
    check_replay_files_exist(entry, root, violations)
    check_negative_controls(entry, replays, violations)


def is_valid_replay(entry: ReplayEntry, replays: dict[str, ReplayEntry], crates: set[str], root: Path) -> bool:
    found: list[Violation] = []
    check_replay(entry, replays, crates, root, found)
    return not found


def check_replays(
    replays: dict[str, ReplayEntry], crates: set[str], root: Path, violations: list[Violation], scope: set[str] | None
) -> None:
    """Validate selected rows and compare their test identities against the whole registry."""
    seen_tests: dict[tuple[str, str, str], ReplayEntry] = {}
    for rid, entry in replays.items():
        if scope is None or rid in scope:
            check_replay(entry, replays, crates, root, violations)
        unit = entry.data.get("package") or entry.data.get("manifest") or ""
        target, test = entry.data.get("target") or "", entry.data.get("test") or ""
        if unit and target and test:
            key = (str(unit), str(target), str(test))
            previous = seen_tests.setdefault(key, entry)
            if previous is not entry and (scope is None or rid in scope or previous.replay_id in scope):
                fail(
                    violations,
                    "DUPLICATE_REPLAY_TEST",
                    entry.path,
                    f"duplicates `{unit}::{target}::{test}` in `{previous.path}`",
                )


def check_replay_fidelity(root: Path, replays: dict[str, ReplayEntry], io_adaptor_only: bool) -> list[Violation]:
    """Run the Rust xtask fidelity contract for registrations that declare one (#1641)."""
    if not any(isinstance(entry.data.get("fidelity"), dict) for entry in replays.values()):
        return []
    manifest = ROOT / "tools/xtask/Cargo.toml"
    command = [
        "cargo",
        "run",
        "--quiet",
        "--locked",
        "--manifest-path",
        str(manifest),
        "-p",
        "xtask",
        "--",
        "mbt-fidelity",
        str(root),
    ]
    if io_adaptor_only:
        command.append("--io-adaptor")
    completed = subprocess.run(command, capture_output=True, text=True, check=False)
    violations: list[Violation] = []
    for line in completed.stderr.splitlines():
        match = FIDELITY_VIOLATION_RE.match(line)
        if match:
            violations.append(Violation(match.group(1), match.group(2), match.group(3)))
    if completed.returncode != 0 and not violations:
        detail = completed.stderr.strip() or completed.stdout.strip() or f"xtask exited {completed.returncode}"
        violations.append(Violation("REPLAY_FIDELITY_FAILED", "tools/xtask", detail))
    return violations


def check_specs_have_positive_replays(
    replays: dict[str, ReplayEntry], violations: list[Violation], *, io_adaptor_only: bool = False
) -> None:
    """Require a positive replay alongside controls, in the adaptor layer when checking that layer."""
    roles_by_spec: dict[str, set[str | None]] = {}
    for entry in replays.values():
        spec = entry.data.get("spec")
        if isinstance(spec, str) and spec:
            role = entry.data.get("role")
            if io_adaptor_only and role == "positive" and entry.data.get("layer") != "io-adaptor":
                continue
            roles_by_spec.setdefault(spec, set()).add(role if isinstance(role, str) else None)
    for spec, roles in sorted(roles_by_spec.items()):
        if roles == {"negative"}:
            fail(
                violations,
                "SPEC_WITHOUT_POSITIVE_REPLAY",
                spec,
                "only negative-control replays; register the positive replay in `mbt-replays/`",
            )


def check_quint_and_targets(
    root: Path,
    quint_entries: Iterable[tuple[str, dict]],
    replays: dict[str, ReplayEntry],
    violations: list[Violation],
    scope: set[str] | None,
    io_prefixes: tuple[str, ...],
) -> set[str]:
    """Validate `quint-verify/*.json` and `ledger/mbt-targets/*.json`, returning registered quint-verify specs."""
    io_specs = replay_paths(replays[rid] for rid in scope) if scope is not None else set()
    quint_specs: set[str] = set()
    for rel, data in quint_entries:
        spec = data.get("spec")
        if isinstance(spec, str) and spec and (root / spec).is_file():
            quint_specs.add(spec)
        elif scope is None or (isinstance(spec, str) and (spec in io_specs or spec.startswith(io_prefixes))):
            fail(violations, "DEAD_REGISTRATION", rel, f"quint-verify spec does not exist: {spec!r}")
    for rel, data in load_json_entries(root / "ledger/mbt-targets", root, violations).values():
        spec = data.get("spec")
        replay_id = data.get("replay")
        if scope is not None:
            in_scope = (isinstance(spec, str) and (spec in io_specs or spec.startswith(io_prefixes))) or (
                isinstance(replay_id, str) and replay_id in scope
            )
            if not in_scope:
                continue
        spec_path = root / spec if isinstance(spec, str) and spec else None
        if spec_path is None or not spec_path.is_file():
            fail(violations, "DEAD_REGISTRATION", rel, f"mbt-target spec does not exist: {spec!r}")
        else:
            run_name = data.get("run")
            if isinstance(run_name, str) and run_name and not qnt_has_run(root, spec_path, run_name):
                fail(violations, "DEAD_REGISTRATION", rel, f"run `{run_name}` not found in `{spec}`")
        if isinstance(replay_id, str) and replay_id:
            replay = replays.get(replay_id)
            if replay is None:
                fail(violations, "DEAD_REGISTRATION", rel, f"replay `{replay_id}` does not exist")
            elif scope is not None and replay.data.get("spec") != spec:
                fail(
                    violations,
                    "TARGET_REPLAY_SPEC_MISMATCH",
                    rel,
                    f"replay `{replay_id}` covers {replay.data.get('spec')!r}, expected {spec!r}",
                )
    return quint_specs


def load_replays(root: Path, violations: list[Violation]) -> dict[str, ReplayEntry]:
    raw_replays = load_json_entries(root / "mbt-replays", root, violations)
    return {rid: ReplayEntry(rid, rel, data) for rid, (rel, data) in raw_replays.items()}


def replay_paths(entries: Iterable[ReplayEntry], field: str = "spec") -> set[str]:
    return {path for entry in entries if isinstance(path := entry.data.get(field), str) and path}


def check_repository(root: Path, io_adaptor_only: bool = False) -> list[Violation]:
    """Run all MBT structural quality, Option-B layer, and trace-loading checks against `root`."""
    violations: list[Violation] = []
    try:
        all_workspace_crates = load_workspace_crates(root, under_crates=False)
    except WorkspaceCratesError as exc:
        fail(violations, "WORKSPACE_CRATES_ERROR", "Cargo.toml", str(exc))
        return violations
    product_crates = [c for c in all_workspace_crates if c.rel_dir.startswith("crates/")]
    crates = discover_crates(root, all_workspace_crates)
    crate_dirs = {c.name: c.rel_dir for c in all_workspace_crates}
    crate_dir_set = frozenset(c.rel_dir for c in product_crates)
    io_prefixes = io_adaptor_prefixes(product_crates)
    all_replays = load_replays(root, violations)
    replays = select_io_adaptor_replays(all_replays, io_prefixes) if io_adaptor_only else all_replays
    scope = set(replays) if io_adaptor_only else None
    check_replays(all_replays, crates, root, violations, scope)
    check_specs_have_positive_replays(replays, violations, io_adaptor_only=io_adaptor_only)
    quint_entries = load_json_entries(root / "quint-verify", root, violations).values()
    quint_specs = check_quint_and_targets(root, quint_entries, all_replays, violations, scope, io_prefixes)
    replay_specs = replay_paths(replays.values())
    registered_sources = replay_paths(replays.values(), "source")
    qnt_scope = (replay_specs, io_prefixes) if io_adaptor_only else None
    only_prefixes = io_prefixes if io_adaptor_only else ()
    judged_replays = [(entry, is_valid_replay(entry, all_replays, crates, root)) for entry in all_replays.values()]
    covered = replay_specs | replay_exempt_proof_parts(root, quint_entries, judged_replays, violations, only_prefixes)
    check_qnt_files(root, covered, quint_specs, violations, scope=qnt_scope, crate_dirs=crate_dir_set)
    check_unregistered_mbt_files(root, registered_sources, violations, only_prefixes=only_prefixes)
    check_mbt_source_quality(root, replays, violations, crate_dirs=crate_dirs)
    check_negative_replays(root, replays, violations)
    check_io_adaptor_coverage(root, replays, violations, require_unique_names=io_adaptor_only, crates=product_crates)
    violations.extend(check_replay_fidelity(root, replays, io_adaptor_only))
    trace_violations = check_trace_rules(root, replays)
    if io_adaptor_only:
        in_scope = {entry.path for entry in replays.values()} | replay_specs
        trace_violations = [v for v in trace_violations if v.path in in_scope or v.path.startswith(io_prefixes)]
    violations.extend(trace_violations)
    return violations


def run_trace_rules(root: Path) -> int:
    """Run only the #2306 trace-loading and negative-control rules."""
    violations: list[Violation] = []
    replays = load_replays(root, violations)
    violations.extend(check_trace_rules(root, replays))
    for violation in violations:
        print(violation.format(), file=sys.stderr)
    print(f"mbt-gate trace rules: {len(violations)} violations")
    return 1 if violations else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check MBT Option-B schema, 1:1 registry, and structural quality.")
    parser.add_argument("--root", type=Path, default=ROOT, help="repository root directory")
    parser.add_argument("--summary", action="store_true", help="print violation count summary by code")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--trace-rules", action="store_true", help="run only the trace-loading and negative-control rules (#2306)"
    )
    mode.add_argument(
        "--io-adaptor",
        action="store_true",
        help="check only the io-adaptor layer (adaptor-std/adaptor-tokio coverage, replays, specs, negative controls, and trace rules)",
    )
    args = parser.parse_args(argv)
    if args.trace_rules:
        return run_trace_rules(args.root)
    violations = check_repository(args.root, io_adaptor_only=args.io_adaptor)
    if args.summary:
        counts = Counter(v.code for v in violations)
        print(f"mbt-gate summary: {len(violations)} violations")
        for code, count in sorted(counts.items()):
            print(f"  {code}: {count}")
    else:
        for violation in violations:
            print(violation.format(), file=sys.stderr)
    return 1 if violations else 0


if __name__ == "__main__":
    raise SystemExit(main())
