#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Require a Lean 4 proof for every domain file across `crates/*-domain/src` (#2164, #215).

Each implementation file under `crates/*-domain/src` must be listed by its exact path in
`rust_paths` of a target file `tools/lean/targets/<Name>.json`. Globs there select Lean CI runs
but do not count as registration here. `<Name>/Proofs.lean` (or split proof modules under
`<Name>/`) in the target's `src_dir` under `tools/lean` must exist, state at least one theorem, and contain
no `sorry`, `sorryAx`, `admit` or `axiom`. Pre-existing uncovered domain files are capped in
`scripts/domain-lean-coverage-baseline.json` (strictly non-increasing; a pure `git mv` of a
listed file may rename its entry, see `scripts/baseline_renames.py`, #1077). A file whose only items
are `mod x;` and `use ...;` is module wiring and is not checked. Test files (`tests.rs`,
`*_test.rs`, `*_tests.rs`, `tests/`) are not checked.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import lean_axioms_parse  # noqa: E402
import lean_verify_ci  # noqa: E402
from baseline_renames import pure_renames  # noqa: E402
from check_direct_spin_mutex import detect_base_ref  # noqa: E402
from check_mbt_gate_scan import lex_rust  # noqa: E402
from lean_proof_source import AMBIGUOUS_INTERPOLATION, LeanProofs, mask_lean_source, read_lean_proofs  # noqa: E402
from workspace_crates import WorkspaceCrate, WorkspaceCratesError, load_workspace_crates  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BASELINE_REL = Path("scripts/domain-lean-coverage-baseline.json")
NON_PROOF_LEAN_FILES = frozenset(
    {
        "Axioms.lean",
        "Generated.lean",
        "Spec.lean",
        "Types.lean",
        "Funs.lean",
        "TypesExternal.lean",
        "FunsExternal.lean",
        "TypesExternal_Template.lean",
        "FunsExternal_Template.lean",
    }
)

LEAN_MODULE_COMPONENT = r"(?:«[^»\n]*»|[^\s.«»]+)"
LEAN_IMPORT_RE = re.compile(rf"(?<![\w.'])import\s+(?:all\s+)?({LEAN_MODULE_COMPONENT}(?:\.{LEAN_MODULE_COMPONENT})*)")
LEAN_MODULE_COMPONENT_RE = re.compile(r"«([^»\n]*)»|([^.«»]+)")

RUST_WIRING_ITEM_RE = re.compile(
    r"(?:pub(?:\s*\([^)]*\))?\s+)?(?:mod\s+(?:r#)?[A-Za-z_][A-Za-z0-9_]*|use\s+[^;]+|extern\s+crate\s+[^;]+)\s*;"
)


@dataclass(frozen=True)
class Target:
    name: str
    rust_paths: frozenset[str]
    excluded_lean_files: frozenset[str] = frozenset()
    source_dir: Path = lean_verify_ci.LEAN_DIR

    @property
    def proofs_path(self) -> Path:
        return self.source_dir / self.name / "Proofs.lean"


def strip_rust_attributes(text: str) -> str:
    """Remove `#[...]` and `#![...]`; call on text whose literals are already emptied."""
    out: list[str] = []
    i = 0
    while i < len(text):
        if text[i] == "#" and re.match(r"#!?\s*\[", text[i:]):
            j = text.index("[", i)
            depth = 0
            while j < len(text):
                if text[j] == "[":
                    depth += 1
                elif text[j] == "]":
                    depth -= 1
                    if depth == 0:
                        break
                j += 1
            i = j + 1
            continue
        out.append(text[i])
        i += 1
    return "".join(out)


def is_module_wiring(text: str) -> bool:
    """True when the file holds only `mod x;`, `use ...;` and attributes; anything else is a domain file."""
    _, masked = lex_rust(text)
    code = strip_rust_attributes(masked)
    code = RUST_WIRING_ITEM_RE.sub(" ", code)
    return not code.strip()


def is_test_file(rel: Path) -> bool:
    return rel.name == "tests.rs" or rel.name.endswith(("_test.rs", "_tests.rs")) or "tests" in rel.parts


def discover_domain_crates(root: Path) -> list[WorkspaceCrate]:
    return [crate for crate in load_workspace_crates(root) if crate.is_domain]


def discover_domain_src_dirs(root: Path) -> list[Path]:
    return sorted(src for crate in discover_domain_crates(root) if (src := root / crate.rel_dir / "src").is_dir())


def domain_files(root: Path, domain_crates: list[WorkspaceCrate] | None = None) -> list[str]:
    crates = discover_domain_crates(root) if domain_crates is None else domain_crates
    files: list[str] = []
    for crate in crates:
        src = root / crate.rel_dir / "src"
        if not src.is_dir():
            continue
        for path in sorted(src.rglob("*.rs")):
            rel = path.relative_to(root)
            if is_test_file(path.relative_to(src)):
                continue
            if is_module_wiring(path.read_text(encoding="utf-8")):
                continue
            files.append(rel.as_posix())
    return files


def _excluded_lean_files(raw: dict[str, object]) -> frozenset[str]:
    excluded: set[str] = set()
    axioms = raw.get("axioms_file")
    if isinstance(axioms, str) and axioms:
        excluded.add((lean_verify_ci.LEAN_DIR / axioms).as_posix())
    extract = raw.get("extract")
    if isinstance(extract, dict):
        generated = extract.get("generated_files")
        if isinstance(generated, list):
            for entry in generated:
                if isinstance(entry, dict) and isinstance(entry.get("committed"), str):
                    excluded.add(entry["committed"])
    return frozenset(excluded)


def load_targets(root: Path) -> list[Target]:
    return [
        Target(t["name"], frozenset(t["rust_paths"]), _excluded_lean_files(t), Path(lean_axioms_parse.source_dir(t)))
        for t in lean_verify_ci.load_targets(root)
    ]


def _is_proof_lean_file(path: Path, root: Path, target_dir_resolved: Path, target: Target) -> bool:
    return (
        path.is_file()
        and path.resolve().is_relative_to(target_dir_resolved)
        and path.name not in NON_PROOF_LEAN_FILES
        and path.relative_to(root).as_posix() not in target.excluded_lean_files
    )


def proof_files_for_target(root: Path, target: Target) -> list[Path]:
    lean_dir = root / target.source_dir
    target_dir = lean_dir / target.name
    if not target_dir.is_dir():
        return []
    target_dir_resolved = target_dir.resolve()
    library_root = lean_dir / f"{target.name}.lean"
    queue = sorted(target_dir.glob("*.lean"))
    if library_root.is_file():
        queue.insert(0, library_root)
    seen = {path.resolve() for path in queue}
    proofs = [path for path in queue if _is_proof_lean_file(path, root, target_dir_resolved, target)]
    while queue:
        current = queue.pop(0)
        masked = mask_lean_source(current.read_text(encoding="utf-8"))
        for module in LEAN_IMPORT_RE.findall(masked):
            components = [escaped or plain for escaped, plain in LEAN_MODULE_COMPONENT_RE.findall(module)]
            candidate = lean_dir.joinpath(*components[:-1], f"{components[-1]}.lean")
            if not candidate.is_file() or not candidate.resolve().is_relative_to(target_dir_resolved):
                continue
            resolved = candidate.resolve()
            if resolved in seen:
                continue
            seen.add(resolved)
            queue.append(candidate)
            if _is_proof_lean_file(candidate, root, target_dir_resolved, target):
                proofs.append(candidate)
    return sorted(proofs)


def read_target_proofs(root: Path, target: Target) -> list[tuple[str, LeanProofs]]:
    """The proof files of `target`, by path relative to `root`, with what they state."""
    return [
        (path.relative_to(root).as_posix(), read_lean_proofs(path)) for path in proof_files_for_target(root, target)
    ]


def proof_errors(rust_path: str, target: Target, files: list[tuple[str, LeanProofs]]) -> list[str]:
    proofs = target.proofs_path.as_posix()
    where = f"{rust_path}: target {target.name!r} in {lean_verify_ci.target_file(target.name)}"
    if not files:
        return [
            f"{where} has no Lean proof file {proofs}\n"
            f"  fix: write {proofs} with theorems about {rust_path} and import it from "
            f"{target.source_dir}/{target.name}.lean"
        ]
    errors: list[str] = []
    has_theorem = False
    for rel_proof, lean in files:
        if lean.theorems:
            has_theorem = True
        for word in lean.forbidden:
            fix = (
                "use a supported Lean interpolation or a raw string for literal braces"
                if word == AMBIGUOUS_INTERPOLATION
                else "finish the proof without `sorry`, `sorryAx`, `admit` or custom axioms"
            )
            errors.append(f"{where}: {rel_proof} contains `{word}`\n  fix: {fix}")
    if not has_theorem:
        display = files[0][0] if len(files) == 1 else f"{target.source_dir}/{target.name}/*.lean"
        errors.append(f"{where}: {display} states no theorem\n  fix: prove at least one theorem about {rust_path}")
    return errors


def parse_baseline(raw_text: str, label: str) -> set[str]:
    raw = json.loads(raw_text)
    if not isinstance(raw, dict) or not isinstance(raw.get("uncovered_files"), list):
        raise ValueError(f"{label}: expected JSON object with 'uncovered_files' list")
    entries: set[str] = set()
    for item in raw["uncovered_files"]:
        if not isinstance(item, str) or not item:
            raise ValueError(f"{label}: invalid baseline path {item!r}")
        if item in entries:
            raise ValueError(f"{label}: duplicate baseline path {item!r}")
        entries.add(item)
    return entries


def load_baseline(path: Path) -> set[str]:
    if not path.is_file():
        return set()
    return parse_baseline(path.read_text(encoding="utf-8"), path.as_posix())


def _git_run(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True, check=False)


def _check_baseline_growth(
    root: Path, baseline: set[str], baseline_rel: str, base_ref: str | None
) -> tuple[set[str], list[str]]:
    if base_ref is not None and not base_ref.strip():
        return set(), [
            f"{baseline_rel}: cannot read git base {base_ref!r}: empty revision\n"
            f"  fix: pass a valid local git commit to --base or omit --base"
        ]
    resolved_base = detect_base_ref(root, base_ref)
    if not resolved_base:
        return baseline, []
    commit_check = _git_run(root, "rev-parse", "--verify", f"{resolved_base}^{{commit}}")
    if commit_check.returncode != 0:
        detail = commit_check.stderr.strip() or f"git rev-parse exited with status {commit_check.returncode}"
        return set(), [
            f"{baseline_rel}: cannot read git base {resolved_base!r}: {detail}\n"
            f"  fix: pass a valid local git commit to --base or fetch the base revision before running the check"
        ]
    tree_check = _git_run(root, "ls-tree", resolved_base, "--", baseline_rel)
    if tree_check.returncode != 0:
        detail = tree_check.stderr.strip() or f"git ls-tree exited with status {tree_check.returncode}"
        return set(), [
            f"{baseline_rel}: cannot list {baseline_rel} at {resolved_base!r}: {detail}\n"
            f"  fix: ensure git can read the tree of {resolved_base!r}"
        ]
    if not tree_check.stdout.strip():
        base_baseline: set[str] = set()
    else:
        show = _git_run(root, "show", f"{resolved_base}:{baseline_rel}")
        if show.returncode != 0:
            detail = show.stderr.strip() or f"git show exited with status {show.returncode}"
            return set(), [
                f"{baseline_rel}: cannot read {resolved_base}:{baseline_rel}: {detail}\n"
                f"  fix: ensure git can read {baseline_rel} at {resolved_base!r}"
            ]
        base_baseline = parse_baseline(show.stdout, f"{resolved_base}:{baseline_rel}")
    added = baseline - base_baseline
    moves = pure_renames(root, resolved_base, added, base_baseline - baseline)
    growth_errors = [
        f"{baseline_rel}: added baseline entry {path}; baseline is strictly non-increasing\n"
        f'  fix: register "{path}" in rust_paths of {lean_verify_ci.target_file("<Name>")} '
        f"with Lean proofs instead of adding it to the baseline, or rename only the entry of a file "
        f"moved by `git mv` without a content change"
        for path in sorted(added - moves.keys())
    ]
    return (baseline & base_baseline) | moves.keys(), growth_errors


def check_all(root: Path, baseline_path: Path | None = None, base_ref: str | None = None) -> list[str]:
    try:
        targets = load_targets(root)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return [f"{lean_verify_ci.TARGETS_DIR}: cannot read targets: {exc}"]
    try:
        domain_crates = discover_domain_crates(root)
    except WorkspaceCratesError as exc:
        return [str(exc)]
    missing_src = [crate for crate in domain_crates if not (root / crate.rel_dir / "src").is_dir()]
    if not domain_crates or len(missing_src) == len(domain_crates):
        return ["crates/*-domain/src: no domain source directories found; check workspace *-domain crates"]

    resolved_baseline = baseline_path if baseline_path is not None else (root / DEFAULT_BASELINE_REL)
    try:
        baseline_rel = resolved_baseline.relative_to(root).as_posix()
    except ValueError:
        baseline_rel = DEFAULT_BASELINE_REL.as_posix()
    try:
        baseline = load_baseline(resolved_baseline)
        allowed_uncovered, errors = _check_baseline_growth(root, baseline, baseline_rel, base_ref)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        return [f"{baseline_rel}: cannot read baseline: {exc}"]

    for crate in missing_src:
        errors.append(f"{crate.rel_dir}/src: domain crate `{crate.name}` has no src/ directory")

    # One target proves many files, so its proofs are read once per run.
    proofs_by_target: dict[Target, list[tuple[str, LeanProofs]]] = {}
    for rust_path in domain_files(root, domain_crates):
        owners = [t for t in targets if rust_path in t.rust_paths]
        if not owners:
            if rust_path in allowed_uncovered:
                continue
            errors.append(
                f"{rust_path}: no target in {lean_verify_ci.TARGETS_DIR} lists this domain file in rust_paths\n"
                f'  expected: "{rust_path}" in rust_paths of {lean_verify_ci.target_file("<Name>")}, '
                f"with proofs in <Name>/Proofs.lean under its src_dir\n"
                f"  fix: add the exact path (globs do not count) to the target file that proves it, "
                f"or add a new target file {lean_verify_ci.target_file('<Name>')}"
            )
            continue
        for target in owners:
            if target not in proofs_by_target:
                proofs_by_target[target] = read_target_proofs(root, target)
            errors.extend(proof_errors(rust_path, target, proofs_by_target[target]))
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/check_domain_lean_coverage.py", allow_abbrev=False)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--baseline", type=Path, default=None)
    parser.add_argument("--base", default=None)
    args = parser.parse_args(argv)
    root = args.root.resolve()
    baseline = args.baseline.resolve() if args.baseline is not None else None
    errors = check_all(root, baseline_path=baseline, base_ref=args.base)
    for error in errors:
        print(error, file=sys.stderr)
    print(f"domain lean coverage check: {len(errors)} violations")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
