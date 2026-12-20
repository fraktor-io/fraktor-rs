#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check consistency between tools/lean/targets/, tools/lean/lakefile.lean, and lean-verify.yml (#2142, #2426)."""

from __future__ import annotations

import argparse
import posixpath
import re
import sys
from fnmatch import fnmatchcase
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lean_verify_ci  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
LAKEFILE_PATH = Path("tools/lean/lakefile.lean")
RETIRED_MANIFEST = Path("tools/lean/targets.json")
WORKFLOW_PATH = Path(".github/workflows/lean-verify.yml")
SHARED_LAKE_LIBS = frozenset({"HeavyQueueGuard", "CoreTime"})
FORBIDDEN_WORKFLOW_ENV = ("CHILD_SELECTION_START", "BITS_START", "LEDGER_START")
LEAN_LIB_RE = re.compile(r"^(?:@\[default_target\]\s+)?lean_lib\s+(?:«([^»]+)»|([A-Za-z_][A-Za-z0-9_]*))", re.MULTILINE)
LEAN_IMPORT_RE = re.compile(r"^\s*import\s+([A-Za-z_][A-Za-z0-9_.]*)", re.MULTILINE)
REQUIRED_EXTRACT_KEYS = (
    "crate_dir",
    "start_from",
    "rustc_cap_lints",
    "cargo_args",
    "llbc_name",
    "aeneas_flags",
    "generated_files",
)


def parse_lake_libs(text: str) -> set[str]:
    return {m.group(1) or m.group(2) for m in LEAN_LIB_RE.finditer(text)}


def check_target_paths(root: Path, targets: list[dict]) -> list[str]:
    errors: list[str] = []
    for path in lean_verify_ci.SHARED_LEAN_PATHS:
        if not (root / path).exists():
            errors.append(f"lean_verify_ci.SHARED_LEAN_PATHS: missing {path!r}")
    for target in targets:
        name = target["name"]
        for module in target.get("roots", [name]):
            root_module = root / "tools/lean" / target.get("src_dir", ".") / f"{module.replace('.', '/')}.lean"
            if not root_module.is_file():
                errors.append(
                    f"{lean_verify_ci.target_file(name)}: missing root module {root_module.relative_to(root).as_posix()!r}"
                )
        if not target["lean_paths"]:
            errors.append(f"{lean_verify_ci.target_file(name)}: has empty lean_paths")
        for key in ("rust_paths", "lean_paths"):
            for pattern in target[key]:
                if "*" not in pattern and not (root / pattern).exists():
                    errors.append(f"{lean_verify_ci.target_file(name)}: missing {key} path {pattern!r}")
        axioms_file = target.get("axioms_file")
        if axioms_file is not None:
            if not isinstance(axioms_file, str) or not (root / "tools/lean" / axioms_file).is_file():
                errors.append(f"{lean_verify_ci.target_file(name)}: missing axioms_file {axioms_file!r}")
        ext = target.get("extract")
        if ext is None:
            continue
        if not isinstance(ext, dict):
            errors.append(f"{lean_verify_ci.target_file(name)}: extract must be an object or null")
            continue
        for key in REQUIRED_EXTRACT_KEYS:
            if key not in ext:
                errors.append(f"{lean_verify_ci.target_file(name)}: extract missing key {key!r}")
        crate_dir = ext.get("crate_dir")
        if isinstance(crate_dir, str) and not (root / crate_dir).is_dir():
            errors.append(f"{lean_verify_ci.target_file(name)}: missing crate_dir {crate_dir!r}")
        gen_files = ext.get("generated_files")
        if not isinstance(gen_files, list) or not gen_files:
            errors.append(f"{lean_verify_ci.target_file(name)}: extract.generated_files must be a non-empty list")
        else:
            for entry in gen_files:
                committed = entry.get("committed") if isinstance(entry, dict) else None
                if not isinstance(committed, str) or not (root / committed).is_file():
                    errors.append(f"{lean_verify_ci.target_file(name)}: missing committed file {committed!r}")
    return errors


def check_lakefile_sync(root: Path) -> list[str]:
    """lakefile.lean declares each target's lean_lib from tools/lean/targets/, so it names no target itself (#2426)."""
    errors: list[str] = []
    if (root / RETIRED_MANIFEST).exists():
        errors.append(f"{RETIRED_MANIFEST} is retired: move each target to tools/lean/targets/<Name>.json (#2426)")
    lakefile = root / LAKEFILE_PATH
    if not lakefile.is_file():
        return [*errors, f"missing {LAKEFILE_PATH}"]
    for lib in sorted(parse_lake_libs(lakefile.read_text(encoding="utf-8")) - SHARED_LAKE_LIBS):
        errors.append(
            f"lakefile.lean declares lean_lib {lib!r}; declare a target in tools/lean/targets/{lib}.json instead (#2426)"
        )
    return errors


def check_workflow_ssot(root: Path) -> list[str]:
    wf_path = root / WORKFLOW_PATH
    if not wf_path.is_file():
        return [f"missing {WORKFLOW_PATH}"]
    wf = yaml.safe_load(wf_path.read_text(encoding="utf-8")) or {}
    errors: list[str] = []
    on = wf.get(True, wf.get("on")) or {}
    if "pull_request" not in on:
        errors.append("lean-verify.yml: missing pull_request trigger")
    elif isinstance(on["pull_request"], dict) and (
        "paths" in on["pull_request"] or "paths-ignore" in on["pull_request"]
    ):
        errors.append("lean-verify.yml: on.pull_request must not use paths/paths-ignore (causes required check hang)")
    if "merge_group" not in on:
        errors.append("lean-verify.yml: missing merge_group trigger")

    wf_env = wf.get("env") or {}
    for key in FORBIDDEN_WORKFLOW_ENV:
        if key in wf_env:
            errors.append(f"lean-verify.yml: hardcoded env {key!r} must live in tools/lean/targets/ only")

    jobs = wf.get("jobs") or {}
    for job_id in ("changes", "verify", "gate"):
        if job_id not in jobs:
            errors.append(f"lean-verify.yml: missing job {job_id!r}")
    if "gate" in jobs:
        gate = jobs["gate"] or {}
        if gate.get("name") != "Lean Verify Gate":
            errors.append(f"lean-verify.yml: jobs.gate.name must be 'Lean Verify Gate', got {gate.get('name')!r}")
        needs = gate.get("needs") or []
        if isinstance(needs, str):
            needs = [needs]
        if not {"changes", "verify"} <= set(needs):
            errors.append("lean-verify.yml: jobs.gate.needs must include 'changes' and 'verify'")
        if "always()" not in str(gate.get("if", "")):
            errors.append("lean-verify.yml: jobs.gate.if must include always()")
    if "changes" in jobs:
        changes_runs = "\n".join(str(s.get("run", "")) for s in (jobs["changes"] or {}).get("steps") or [])
        if "scripts/lean_verify_ci.py changes" not in changes_runs:
            errors.append("lean-verify.yml: jobs.changes must invoke scripts/lean_verify_ci.py changes")
        if "scripts/check_lean_axioms_isolation.py" not in changes_runs:
            errors.append("lean-verify.yml: jobs.changes must invoke scripts/check_lean_axioms_isolation.py")
    if "verify" in jobs:
        verify_runs = "\n".join(str(s.get("run", "")) for s in (jobs["verify"] or {}).get("steps") or [])
        for subcmd in ("extract", "diff", "sync-generated", "verify-proofs"):
            if f"scripts/lean_verify_ci.py {subcmd}" not in verify_runs:
                errors.append(f"lean-verify.yml: jobs.verify must invoke scripts/lean_verify_ci.py {subcmd}")
    return errors


def import_owner(module: str, root_owners: dict[str, str]) -> str | None:
    """The target whose lean_lib root is `module` or the longest root `module` sits under."""
    parts = module.split(".")
    for end in range(len(parts), 0, -1):
        owner = root_owners.get(".".join(parts[:end]))
        if owner is not None:
            return owner
    return None


def check_lean_import_dependencies(root: Path, targets: list[dict]) -> list[str]:
    root_owners = {module: target["name"] for target in targets for module in target.get("roots", [target["name"]])}
    lean_root = root / "tools/lean"
    all_lean_files = (
        [
            (path.relative_to(root).as_posix(), path)
            for path in lean_root.rglob("*.lean")
            if path.is_file() and ".lake" not in path.parts and ".aeneas" not in path.parts
        ]
        if lean_root.is_dir()
        else []
    )
    errors: list[str] = []
    for target in targets:
        name = target["name"]
        declared = set(target.get("depends_on", []))
        src_dir = posixpath.normpath(target.get("src_dir", "."))
        own_prefixes = (
            f"tools/lean/{name}" if src_dir == "." else f"tools/lean/{src_dir}",
            *(
                posixpath.normpath(f"tools/lean/{src_dir}/{module.replace('.', '/')}")
                for module in target.get("roots", [name])
            ),
        )
        own_patterns = [pattern for pattern in target["lean_paths"] if pattern.startswith(own_prefixes)]
        imported_targets: set[str] = set()
        for rel, path in all_lean_files:
            if not any(fnmatchcase(rel, pattern) for pattern in own_patterns):
                continue
            for match in LEAN_IMPORT_RE.finditer(path.read_text(encoding="utf-8")):
                dep_name = import_owner(match.group(1), root_owners)
                if dep_name is not None and dep_name != name:
                    imported_targets.add(dep_name)
        for missing in sorted(imported_targets - declared):
            errors.append(f"{lean_verify_ci.target_file(name)}: imports {missing!r} without declaring depends_on")
    return errors


def check_all(root: Path) -> list[str]:
    lakefile_errors = check_lakefile_sync(root)
    try:
        targets = lean_verify_ci.load_targets(root)
    except ValueError as exc:
        return [*lakefile_errors, str(exc)]
    return [
        *check_target_paths(root, targets),
        *lakefile_errors,
        *check_lean_import_dependencies(root, targets),
        *check_workflow_ssot(root),
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/check_lean_targets.py", allow_abbrev=False)
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    errors = check_all(args.root.resolve())
    for error in errors:
        print(error, file=sys.stderr)
    print(f"lean targets check: {len(errors)} violations")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
