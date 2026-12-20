#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Enforce Lean Spec/Proof import isolation and complete Axioms.lean coverage (#1997)."""

from __future__ import annotations

import argparse
import posixpath
import sys
from dataclasses import dataclass
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import lean_axioms_parse as parse  # noqa: E402
import lean_proof_source  # noqa: E402
import lean_verify_ci  # noqa: E402
import quint_lean_inventory  # noqa: E402

COVERAGE_DOC_REL = Path("docs/design/quint-lean-coverage.md")
GENERATED_STEMS = frozenset({"Funs", "Types", "Generated", "Judge", "CoreTime", "HeavyQueueGuard"})
parse_public_theorems = parse.parse_public_theorems
parse_printed_axioms = parse.parse_printed_axioms


@dataclass(frozen=True)
class Violation:
    rule: str
    path: str
    message: str

    def format(self) -> str:
        return f"{self.path}: [{self.rule}] {self.message}"


@dataclass(frozen=True)
class LeanRepoIndex:
    root: Path
    all_targets: list[dict]
    all_roots: set[str]
    own_by_target: dict[str, list[tuple[str, Path]]]
    mod_to_rels: dict[str, tuple[str, ...]]
    imports_by_rel: dict[str, list[tuple[int, str]]]
    decls_by_rel: dict[str, list[parse.TheoremDecl]]
    proof_rels: set[str]


def is_spec_file(rel_path: str, target_roots: set[str]) -> bool:
    if rel_path in target_roots:
        return False
    stem = Path(rel_path).stem
    return stem in ("Spec", "Specification") or stem.endswith("Spec")


def is_proof_module_name(module: str) -> bool:
    return any(
        part in ("Proof", "Proofs", "Axioms") or part.endswith(("Proof", "Proofs")) for part in module.split(".")
    )


def is_proof_file(rel_path: str, decls: list[parse.TheoremDecl], target_roots: set[str]) -> bool:
    if is_spec_file(rel_path, target_roots):
        return False
    stem = Path(rel_path).stem
    if stem in GENERATED_STEMS or stem.endswith("External"):
        return False
    return stem in ("Proof", "Proofs", "Axioms") or stem.endswith(("Proof", "Proofs")) or bool(decls)


def _transitive_imported_rels(index: LeanRepoIndex, start_rel: str) -> set[str]:
    visited = {start_rel}
    stack = [start_rel]
    while stack:
        cur = stack.pop()
        for _, mod in index.imports_by_rel.get(cur, ()):
            for dep_rel in index.mod_to_rels.get(mod, ()):
                if dep_rel not in visited:
                    visited.add(dep_rel)
                    stack.append(dep_rel)
    return visited


def _find_proof_import_chains(index: LeanRepoIndex, spec_rel: str) -> list[tuple[int, list[str]]]:
    hits: list[tuple[int, list[str]]] = []
    for line, direct_mod in index.imports_by_rel.get(spec_rel, ()):
        direct_rels = index.mod_to_rels.get(direct_mod, ())
        if is_proof_module_name(direct_mod) or any(rel in index.proof_rels for rel in direct_rels):
            hits.append((line, [direct_mod]))
            continue
        if not direct_rels:
            continue
        queue: list[tuple[str, list[str]]] = [(rel, [direct_mod]) for rel in direct_rels]
        seen = {spec_rel, *direct_rels}
        while queue:
            cur_rel, chain = queue.pop(0)
            for _, next_mod in index.imports_by_rel.get(cur_rel, ()):
                next_rels = index.mod_to_rels.get(next_mod, ())
                next_chain = [*chain, next_mod]
                if is_proof_module_name(next_mod) or any(rel in index.proof_rels for rel in next_rels):
                    hits.append((line, next_chain))
                    queue.clear()
                    break
                for next_rel in next_rels:
                    if next_rel not in seen:
                        seen.add(next_rel)
                        queue.append((next_rel, next_chain))
    return hits


def _build_index(root: Path) -> LeanRepoIndex:
    all_targets = lean_verify_ci.load_targets(root)
    all_lean_files = parse.discover_lean_files(root)
    all_roots = {rel for target in all_targets for rel in parse.target_root_paths(target)}
    mod_to_rels = parse.build_module_map(root, all_targets)
    imports_by_rel: dict[str, list[tuple[int, str]]] = {}
    decls_by_rel: dict[str, list[parse.TheoremDecl]] = {}
    for rel, path in all_lean_files:
        code = lean_proof_source.mask_lean_source(path.read_text(encoding="utf-8"))
        imports_by_rel[rel] = parse.parse_imports(code)
        decls_by_rel[rel] = parse.parse_public_theorems(rel, code)
    proof_rels = {rel for rel, decls in decls_by_rel.items() if is_proof_file(rel, decls, all_roots)}
    own_by_target = {target["name"]: parse.target_own_files(target, all_lean_files) for target in all_targets}
    return LeanRepoIndex(
        root, all_targets, all_roots, own_by_target, mod_to_rels, imports_by_rel, decls_by_rel, proof_rels
    )


def _check_spec_isolation(index: LeanRepoIndex, targets: list[dict]) -> list[Violation]:
    violations: list[Violation] = []
    for target in targets:
        for rel, _ in index.own_by_target[target["name"]]:
            if not is_spec_file(rel, index.all_roots):
                continue
            for line, chain in _find_proof_import_chains(index, rel):
                if len(chain) == 1:
                    msg = f"line {line}: specification module imports proof/axioms module `{chain[0]}`"
                else:
                    joined = " -> ".join(chain)
                    msg = f"line {line}: specification module transitively imports proof/axioms module via `{joined}`"
                violations.append(Violation("spec-proof-isolation", rel, msg))
    return violations


def _check_single_target_axioms(index: LeanRepoIndex, target: dict) -> tuple[list[Violation], set[str]]:
    name = target["name"]
    target_decls = [decl for rel, _ in index.own_by_target[name] for decl in index.decls_by_rel.get(rel, ())]
    ax_rel_from_lean = target.get("axioms_file")
    if not ax_rel_from_lean:
        if not target_decls:
            return [], set()
        first = target_decls[0]
        msg = (
            f"target `{name}` declares {len(target_decls)} public theorem(s)/lemma(s) "
            f"(e.g. `{first.fqn}` in `{first.rel_path}:{first.line}`) but has `axioms_file: null`"
        )
        return [Violation("missing-axioms-file", lean_verify_ci.target_file(name), msg)], set()

    ax_rel = posixpath.normpath(f"tools/lean/{ax_rel_from_lean}")
    ax_path = index.root / ax_rel
    if not ax_path.is_file():
        msg = f"target `{name}` references missing axioms_file `{ax_rel}`"
        return [Violation("missing-axioms-file", lean_verify_ci.target_file(name), msg)], set()

    ax_code = lean_proof_source.mask_lean_source(ax_path.read_text(encoding="utf-8"))
    printed = parse.parse_printed_axioms(ax_code)
    imported_rels = _transitive_imported_rels(index, ax_rel)

    violations: list[Violation] = []
    reported_unimported: set[str] = set()
    for decl in target_decls:
        if decl.rel_path not in imported_rels and decl.rel_path not in reported_unimported:
            reported_unimported.add(decl.rel_path)
            msg = f"target `{name}` axioms file does not import `{decl.rel_path}` (declares `{decl.fqn}`)"
            violations.append(Violation("axioms-missing-import", ax_rel, msg))
        if decl.fqn not in printed:
            msg = (
                f"target `{name}` theorem `{decl.fqn}` declared at `{decl.rel_path}:{decl.line}` "
                f"is missing from `#print axioms`"
            )
            violations.append(Violation("missing-axiom-audit", ax_rel, msg))
    return violations, printed


def _check_target_axioms(index: LeanRepoIndex, targets: list[dict]) -> tuple[list[Violation], dict[str, set[str]]]:
    violations: list[Violation] = []
    printed_by_target: dict[str, set[str]] = {}
    for target in targets:
        target_violations, printed = _check_single_target_axioms(index, target)
        violations.extend(target_violations)
        printed_by_target[target["name"]] = printed
    return violations, printed_by_target


def _check_coverage_ref(
    index: LeanRepoIndex, owner_by_rel: dict[str, dict], printed_by_target: dict[str, set[str]], line_no: int, ref: str
) -> Violation | None:
    lean_path, theorem = ref.split("::", 1)
    target = owner_by_rel.get(lean_path)
    doc = COVERAGE_DOC_REL.as_posix()
    if target is None:
        msg = f"line {line_no}: `L`-status theorem `{lean_path}::{theorem}` is not owned by any target under tools/lean/targets/"
        return Violation("coverage-missing-axiom-audit", doc, msg)
    name = target["name"]
    ax_rel_from_lean = target.get("axioms_file")
    if not ax_rel_from_lean:
        msg = f"line {line_no}: `L`-status theorem `{lean_path}::{theorem}` belongs to target `{name}` which has `axioms_file: null`"
        return Violation("coverage-missing-axiom-audit", doc, msg)
    printed = printed_by_target.get(name, set())
    matching_fqns = [
        decl.fqn for decl in index.decls_by_rel.get(lean_path, ()) if decl.short_name == theorem or decl.fqn == theorem
    ]
    covered = any(fqn in printed for fqn in matching_fqns) if matching_fqns else (theorem in printed)
    if covered:
        return None
    msg = (
        f"line {line_no}: `L`-status theorem `{lean_path}::{theorem}` "
        f"is missing from `#print axioms` in `tools/lean/{ax_rel_from_lean}`"
    )
    return Violation("coverage-missing-axiom-audit", doc, msg)


def _check_coverage_doc(index: LeanRepoIndex, printed_by_target: dict[str, set[str]]) -> list[Violation]:
    doc_path = index.root / COVERAGE_DOC_REL
    if not doc_path.is_file():
        return []
    qnt_rows, _, _ = quint_lean_inventory.parse_coverage_doc(doc_path)
    owner_by_rel = {rel: target for target in index.all_targets for rel, _ in index.own_by_target[target["name"]]}
    violations: list[Violation] = []
    for row in qnt_rows:
        if row.status != "L":
            continue
        for ref in (tok for tok in quint_lean_inventory.BACKTICK_RE.findall(row.target) if "::" in tok):
            violation = _check_coverage_ref(index, owner_by_rel, printed_by_target, row.line_no, ref)
            if violation is not None:
                violations.append(violation)
    return violations


def check_all(root: Path, *, selected_names: set[str] | None = None) -> list[Violation]:
    index = _build_index(root)
    targets = [t for t in index.all_targets if selected_names is None or t["name"] in selected_names]
    violations = _check_spec_isolation(index, targets)
    axiom_violations, printed_by_target = _check_target_axioms(index, targets)
    violations.extend(axiom_violations)
    if selected_names is None:
        violations.extend(_check_coverage_doc(index, printed_by_target))
    return violations


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python3 scripts/check_lean_axioms_isolation.py",
        description="Enforce Lean Spec/Proof import isolation and complete Axioms.lean coverage.",
        allow_abbrev=False,
    )
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    try:
        violations = check_all(args.root.resolve())
    except ValueError as exc:
        sys.stderr.write(f"error: {exc}\n")
        return 2
    for violation in violations:
        sys.stderr.write(f"{violation.format()}\n")
    sys.stdout.write(f"lean axioms & isolation check: {len(violations)} violation(s)\n")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
