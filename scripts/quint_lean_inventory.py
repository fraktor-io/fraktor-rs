#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Inventory and merge-queue-safe consistency checker for Quint -> Lean coverage."""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

from lean_proof_source import LeanProofs, read_lean_proofs

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DOC = Path("docs/design/quint-lean-coverage.md")
QNT_SECTION_HEADINGS = ("## Quint → Lean 対応表", "## Quint -> Lean Mapping Table", "## Quint → Lean Mapping Table")
EXTRA_LEAN_SECTION_HEADINGS = ("## Quint 外の Lean 証明モジュール", "## Lean Proof Modules Outside Quint")
QNT_SECTION_HEADING = QNT_SECTION_HEADINGS[0]
EXTRA_LEAN_SECTION_HEADING = EXTRA_LEAN_SECTION_HEADINGS[0]

VALID_KINDS = frozenset({"val", "action", "def"})
EMPTY_REASONS = frozenset({"", "-", "なし", "None", "none", "N/A", "n/a", "TBD", "TODO"})
SKIP_DIRS = frozenset({"target", "node_modules", ".git", "pekko"})

BACKTICK_RE = re.compile(r"`([^`]+)`")
ISSUE_REF_RE = re.compile(r"(?:https://github\.com/fraktor-io/fraktor-rs/issues/\d+|#\d+)")
QNT_DECL_RE = re.compile(r"^\s*(?:pure\s+)?(val|action|def|run)\s+([A-Za-z_][A-Za-z0-9_]*)\b", re.MULTILINE)


@dataclass(frozen=True)
class CoverageRow:
    line_no: int
    spec_path: str
    kind: str
    symbol: str
    status: str
    target: str
    note: str


@dataclass(frozen=True)
class ExtraLeanRow:
    line_no: int
    lean_path: str
    theorem: str
    rust_target: str
    note: str


@dataclass(frozen=True)
class Inventory:
    all_qnt: tuple[str, ...]
    qv_specs: tuple[str, ...]
    lean_theorems: dict[str, tuple[str, ...]]


def strip_qnt_comments(text: str) -> str:
    without_block = re.sub(
        r"/\*.*?\*/", lambda m: "\n" * m.group(0).count("\n") if "\n" in m.group(0) else " ", text, flags=re.DOTALL
    )
    return re.sub(r"//[^\n]*", "", without_block)


def extract_qnt_symbols(path: Path) -> set[tuple[str, str]]:
    cleaned = strip_qnt_comments(path.read_text(encoding="utf-8"))
    return {(m.group(1), m.group(2)) for m in QNT_DECL_RE.finditer(cleaned)}


def scan_inventory(root: Path) -> Inventory:
    all_qnt = tuple(
        sorted(
            p.relative_to(root).as_posix()
            for p in root.rglob("*.qnt")
            if not (SKIP_DIRS & set(p.relative_to(root).parts))
        )
    )
    qv_specs: set[str] = set()
    qv_dir = root / "quint-verify"
    if qv_dir.is_dir():
        for jf in sorted(qv_dir.glob("*.json")):
            spec = json.loads(jf.read_text(encoding="utf-8")).get("spec")
            if isinstance(spec, str) and spec:
                qv_specs.add(spec)
    lean_theorems: dict[str, tuple[str, ...]] = {}
    lean_dir = root / "tools/lean"
    if lean_dir.is_dir():
        for lf in sorted(lean_dir.rglob("*.lean")):
            thms = read_lean_proofs(lf).theorems
            if thms:
                lean_theorems[lf.relative_to(root).as_posix()] = thms
    return Inventory(all_qnt=all_qnt, qv_specs=tuple(sorted(qv_specs)), lean_theorems=lean_theorems)


def _split_md_row(line: str) -> list[str]:
    stripped = line.strip().removeprefix("|").removesuffix("|")
    return [cell.strip() for cell in stripped.split("|")]


def _unquote_code(cell: str) -> str:
    match = BACKTICK_RE.fullmatch(cell.strip())
    return match.group(1) if match else cell.strip()


def _parse_section_tables(
    text: str, headings: tuple[str, ...], expected_cols: int
) -> tuple[list[tuple[int, list[str]]], list[str]]:
    in_section = found_section = header_seen = False
    rows: list[tuple[int, list[str]]] = []
    errors: list[str] = []
    for line_no, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if stripped.startswith("## "):
            if in_section:
                break
            if stripped in headings:
                in_section = found_section = True
            continue
        if not in_section or not stripped.startswith("|"):
            continue
        cells = _split_md_row(stripped)
        if cells and all(re.fullmatch(r":?-{3,}:?", cell) for cell in cells):
            header_seen = True
            continue
        if not header_seen:
            continue
        if len(cells) != expected_cols:
            errors.append(f"line {line_no}: expected {expected_cols} columns, got {len(cells)}")
            continue
        rows.append((line_no, cells))
    heading_label = " / ".join(headings)
    if not found_section:
        errors.append(f"missing required section: {heading_label}")
    elif not rows:
        errors.append(f"section has no data rows: {heading_label}")
    return rows, errors


def parse_coverage_doc(doc_path: Path) -> tuple[list[CoverageRow], list[ExtraLeanRow], list[str]]:
    text = doc_path.read_text(encoding="utf-8")
    raw_qnt, qnt_errors = _parse_section_tables(text, QNT_SECTION_HEADINGS, 6)
    raw_extra, extra_errors = _parse_section_tables(text, EXTRA_LEAN_SECTION_HEADINGS, 4)
    qnt_rows = [
        CoverageRow(n, _unquote_code(c[0]), _unquote_code(c[1]), _unquote_code(c[2]), c[3], c[4], c[5])
        for n, c in raw_qnt
    ]
    extra_rows = [ExtraLeanRow(n, _unquote_code(c[0]), _unquote_code(c[1]), c[2], c[3]) for n, c in raw_extra]
    return qnt_rows, extra_rows, [*qnt_errors, *extra_errors]


def _validate_lean_ref(
    root: Path, line_no: int, lean_path: str, theorem: str, lean_cache: dict[str, LeanProofs]
) -> list[str]:
    full = root / lean_path
    if not full.is_file():
        return [f"line {line_no}: Lean file not found: {lean_path}"]
    if lean_path not in lean_cache:
        lean_cache[lean_path] = read_lean_proofs(full)
    proofs = lean_cache[lean_path]
    if theorem not in proofs.theorems:
        return [f"line {line_no}: Lean theorem not found: {lean_path}::{theorem}"]
    if proofs.forbidden:
        return [f"line {line_no}: Lean file contains {', '.join(proofs.forbidden)}: {lean_path}::{theorem}"]
    return []


def _validate_rust_paths(root: Path, line_no: int, cell: str, label: str) -> list[str]:
    refs = [token for token in BACKTICK_RE.findall(cell) if "/" in token]
    if not refs:
        return [f"line {line_no}: {label} requires at least one backticked path"]
    return [f"line {line_no}: Rust/tool path not found: {ref}" for ref in refs if not (root / ref).exists()]


def _validate_status_l(
    root: Path, row: CoverageRow, lean_cache: dict[str, LeanProofs], seen_lean: set[tuple[str, str]]
) -> list[str]:
    refs = [token for token in BACKTICK_RE.findall(row.target) if "::" in token]
    if not refs:
        return [f"line {row.line_no}: status L requires `tools/lean/...lean::theorem` reference"]
    errors: list[str] = []
    for ref in refs:
        lean_path, theorem = ref.split("::", 1)
        key = (lean_path, theorem)
        if key in seen_lean:
            errors.append(f"line {row.line_no}: duplicate Lean entry: {lean_path}::{theorem}")
        else:
            seen_lean.add(key)
        errors.extend(_validate_lean_ref(root, row.line_no, lean_path, theorem, lean_cache))
    return errors


def _validate_status_p(
    root: Path, row: CoverageRow, _lean_cache: dict[str, LeanProofs], _seen_lean: set[tuple[str, str]]
) -> list[str]:
    errors = _validate_rust_paths(root, row.line_no, row.target, "status P")
    if not ISSUE_REF_RE.search(row.note):
        errors.append(f"line {row.line_no}: status P requires issue reference (#N or URL)")
    return errors


def _validate_status_m(
    _root: Path, row: CoverageRow, _lean_cache: dict[str, LeanProofs], _seen_lean: set[tuple[str, str]]
) -> list[str]:
    if row.note in EMPTY_REASONS:
        return [f"line {row.line_no}: status M requires non-empty rationale"]
    return []


def _validate_status_question(
    _root: Path, row: CoverageRow, _lean_cache: dict[str, LeanProofs], _seen_lean: set[tuple[str, str]]
) -> list[str]:
    if not ISSUE_REF_RE.search(row.note):
        return [f"line {row.line_no}: status ? requires issue reference (#N or URL)"]
    return []


STATUS_VALIDATORS = {
    "L": _validate_status_l,
    "P": _validate_status_p,
    "M": _validate_status_m,
    "?": _validate_status_question,
}


def _validate_qnt_row(
    root: Path,
    row: CoverageRow,
    qnt_cache: dict[str, set[tuple[str, str]]],
    lean_cache: dict[str, LeanProofs],
    seen_lean: set[tuple[str, str]],
) -> list[str]:
    errors: list[str] = []
    if row.kind not in VALID_KINDS:
        errors.append(f"line {row.line_no}: invalid kind '{row.kind}'")
    spec_file = root / row.spec_path
    if not spec_file.is_file():
        errors.append(f"line {row.line_no}: .qnt file not found: {row.spec_path}")
    elif row.kind in VALID_KINDS:
        symbols = qnt_cache.setdefault(row.spec_path, extract_qnt_symbols(spec_file))
        if (row.kind, row.symbol) not in symbols:
            errors.append(f"line {row.line_no}: symbol '{row.kind} {row.symbol}' not found in {row.spec_path}")
    validator = STATUS_VALIDATORS.get(row.status)
    if validator is None:
        errors.append(f"line {row.line_no}: invalid status '{row.status}'")
    else:
        errors.extend(validator(root, row, lean_cache, seen_lean))
    return errors


def check_coverage(
    root: Path, doc_path: Path, strict_unregistered: bool = False, max_p: int | None = None
) -> tuple[list[str], dict[str, int]]:
    qnt_rows, extra_rows, errors = parse_coverage_doc(doc_path)
    qnt_cache: dict[str, set[tuple[str, str]]] = {}
    lean_cache: dict[str, LeanProofs] = {}

    seen_qnt: set[tuple[str, str, str]] = set()
    seen_lean: set[tuple[str, str]] = set()
    for row in qnt_rows:
        key = (row.spec_path, row.kind, row.symbol)
        if key in seen_qnt:
            errors.append(f"line {row.line_no}: duplicate Quint entry: {row.spec_path} {row.kind} {row.symbol}")
        else:
            seen_qnt.add(key)
        errors.extend(_validate_qnt_row(root, row, qnt_cache, lean_cache, seen_lean))

    for row in extra_rows:
        key = (row.lean_path, row.theorem)
        if key in seen_lean:
            errors.append(f"line {row.line_no}: duplicate Lean entry: {row.lean_path}::{row.theorem}")
        else:
            seen_lean.add(key)
        errors.extend(_validate_lean_ref(root, row.line_no, row.lean_path, row.theorem, lean_cache))
        errors.extend(_validate_rust_paths(root, row.line_no, row.rust_target, "extra Lean row"))

    inventory = scan_inventory(root)
    unregistered_qv = sorted(set(inventory.qv_specs) - {row.spec_path for row in qnt_rows})
    if strict_unregistered:
        errors.extend(f"strict: quint-verify spec not registered in coverage table: {spec}" for spec in unregistered_qv)

    counts = {
        "qnt_rows": len(qnt_rows),
        "extra_lean_rows": len(extra_rows),
        "L": sum(1 for r in qnt_rows if r.status == "L"),
        "P": sum(1 for r in qnt_rows if r.status == "P"),
        "M": sum(1 for r in qnt_rows if r.status == "M"),
        "?": sum(1 for r in qnt_rows if r.status == "?"),
        "repo_qnt": len(inventory.all_qnt),
        "repo_qv_specs": len(inventory.qv_specs),
        "repo_lean_theorems": sum(len(v) for v in inventory.lean_theorems.values()),
        "unregistered_qv_specs": len(unregistered_qv),
    }
    if max_p is not None and counts["P"] > max_p:
        errors.append(f"status P count {counts['P']} exceeds --max-p baseline {max_p}")
    return errors, counts


def print_report(root: Path, doc_path: Path) -> int:
    inventory = scan_inventory(root)
    qnt_rows, extra_rows, parse_errors = parse_coverage_doc(doc_path) if doc_path.is_file() else ([], [], [])
    unregistered_qv = sorted(set(inventory.qv_specs) - {row.spec_path for row in qnt_rows})
    print(f"repo .qnt files: {len(inventory.all_qnt)}")
    print(f"quint-verify specs: {len(inventory.qv_specs)}")
    print(f"tools/lean theorem files: {len(inventory.lean_theorems)}")
    print(f"tools/lean theorems/lemmas: {sum(len(v) for v in inventory.lean_theorems.values())}")
    print(f"coverage rows: {len(qnt_rows)} (extra Lean rows: {len(extra_rows)})")
    print(f"unregistered quint-verify specs: {len(unregistered_qv)}")
    for err in parse_errors:
        print(f"parse error: {err}", file=sys.stderr)
    return 1 if parse_errors else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--check", type=Path, nargs="?", const=DEFAULT_DOC)
    parser.add_argument("--strict-unregistered", action="store_true")
    parser.add_argument("--max-p", type=int, default=None)
    parser.add_argument("--report", action="store_true")
    args = parser.parse_args(argv)

    root = args.root.resolve()
    doc = args.check if args.check is not None else DEFAULT_DOC
    doc_path = doc if doc.is_absolute() else root / doc
    if args.report:
        return print_report(root, doc_path)
    if not doc_path.is_file():
        print(f"error: coverage doc not found: {doc_path}", file=sys.stderr)
        return 1

    errors, counts = check_coverage(root, doc_path, strict_unregistered=args.strict_unregistered, max_p=args.max_p)
    for err in errors:
        print(f"error: {err}", file=sys.stderr)
    print(
        f"quint-lean coverage: rows={counts['qnt_rows']} "
        f"(L={counts['L']}, P={counts['P']}, M={counts['M']}, ?={counts['?']}), "
        f"extra_lean={counts['extra_lean_rows']}, repo_qv={counts['repo_qv_specs']}, "
        f"unregistered_qv={counts['unregistered_qv_specs']}, errors={len(errors)}"
    )
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
