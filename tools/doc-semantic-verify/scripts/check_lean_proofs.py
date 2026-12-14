#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify Lean 4 proof hygiene and 3-way vocabulary parity (VOCAB_CONTRACT_3WAY).

Checks:
1. Zero `sorry` and zero `omega` occurrences in Lean sources (outside comments/strings).
2. `#print axioms` for every declared theorem is a subset of
   {propext, Classical.choice, Quot.sound}.
3. Exact 3-way enum parity across LinkML (`doc_semantics.yaml`), Closed JSON Schema
   (`doc_semantics.schema.json`), and Lean 4 (`Syntax.lean` + `JsonLoader.lean`).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import yaml

TOOL_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_LEAN_DIR = TOOL_ROOT / "lean"
DEFAULT_LINKML_PATH = TOOL_ROOT / "schema" / "doc_semantics.yaml"
DEFAULT_JSON_SCHEMA_PATH = TOOL_ROOT / "schema" / "doc_semantics.schema.json"

ALLOWED_AXIOMS: frozenset[str] = frozenset({"propext", "Classical.choice", "Quot.sound"})

CONTRACT_ENUMS: tuple[str, ...] = (
    "Lang",
    "Provenance",
    "Polarity",
    "DeonticModality",
    "AllowedPredicate",
    "HierarchyRelation",
    "DropReason",
)

SKIP_DIR_NAMES: frozenset[str] = frozenset({".lake", ".aeneas"})
IDENT_RE = re.compile(r"\b[^\W\d][\w']*(?![\w'])")
CHAR_LITERAL_RE = re.compile(r"'(?:\\(?:x[0-9A-Fa-f]{2}|u[0-9A-Fa-f]{4}|.)|[^'\\\n])'")
RAW_STRING_START_RE = re.compile(r'r(#+)"')
ATTR_BLOCK_RE = re.compile(r"@\[[^\]]*\]")
THEOREM_RE = re.compile(
    r"^[ \t]*((?:(?:@\[[^\]]*\]|(?:private|protected|noncomputable|unsafe|partial|scoped|local)\b)[ \t]*)*)"
    r"(?:theorem|lemma)[ \t]+([^\W\d][\w']*(?:\.[^\W\d][\w']*)*)(?![\w'])",
    re.MULTILINE,
)
AXIOMS_LIST_RE = re.compile(r"^'(.+)' depends on axioms:\s*\[([^\]]*)\]\s*$")
AXIOMS_NONE_RE = re.compile(r"^'(.+)' does not depend on any axioms\s*$")


def mask_lean_source(text: str, *, mask_strings: bool = True) -> str:
    """Replace Lean comments (`-- ...`, `/- ... -/`) and optionally string literals with spaces."""
    out: list[str] = []
    idx = 0
    length = len(text)
    block_depth = 0
    in_line_comment = False
    in_string = False

    while idx < length:
        ch = text[idx]
        nxt = text[idx + 1] if idx + 1 < length else ""
        if in_line_comment:
            if ch == "\n":
                in_line_comment = False
                out.append("\n")
            else:
                out.append(" ")
            idx += 1
        elif block_depth > 0:
            if ch == "/" and nxt == "-":
                block_depth += 1
                out.extend((" ", " "))
                idx += 2
            elif ch == "-" and nxt == "/":
                block_depth -= 1
                out.extend((" ", " "))
                idx += 2
            else:
                out.append("\n" if ch == "\n" else " ")
                idx += 1
        elif in_string:
            if ch == "\\" and idx + 1 < length:
                out.extend((" ", " ") if mask_strings else (ch, nxt))
                idx += 2
            elif ch == '"':
                in_string = False
                out.append(" " if mask_strings else ch)
                idx += 1
            else:
                out.append("\n" if (mask_strings and ch == "\n") else (" " if mask_strings else ch))
                idx += 1
        elif ch == "-" and nxt == "-":
            in_line_comment = True
            out.extend((" ", " "))
            idx += 2
        elif ch == "/" and nxt == "-":
            block_depth = 1
            out.extend((" ", " "))
            idx += 2
        elif ch == "'" and not (idx > 0 and (text[idx - 1].isalnum() or text[idx - 1] in ("_", "'"))):
            char_match = CHAR_LITERAL_RE.match(text, idx)
            if char_match:
                span = char_match.end() - idx
                out.append(" " * span if mask_strings else char_match.group(0))
                idx = char_match.end()
            else:
                out.append(ch)
                idx += 1
        elif ch == "r" and not (idx > 0 and (text[idx - 1].isalnum() or text[idx - 1] in ("_", "'"))):
            raw_match = RAW_STRING_START_RE.match(text, idx)
            if raw_match:
                closing = '"' + raw_match.group(1)
                close_pos = text.find(closing, raw_match.end())
                end_pos = length if close_pos == -1 else close_pos + len(closing)
                segment = text[idx:end_pos]
                if mask_strings:
                    out.append("".join("\n" if c == "\n" else " " for c in segment))
                else:
                    out.append(segment)
                idx = end_pos
            else:
                out.append(ch)
                idx += 1
        elif ch == '"':
            in_string = True
            out.append(" " if mask_strings else ch)
            idx += 1
        else:
            out.append(ch)
            idx += 1
    return "".join(out)


def find_forbidden_tokens(text: str, forbidden: frozenset[str]) -> list[tuple[str, int]]:
    """Return `(token, line_no)` for every bare forbidden token outside comments/strings."""
    masked = mask_lean_source(text)
    hits: list[tuple[str, int]] = []
    for match in IDENT_RE.finditer(masked):
        token = match.group(0)
        if token in forbidden:
            line_no = masked.count("\n", 0, match.start()) + 1
            hits.append((token, line_no))
    return hits


def discover_lean_files(lean_dir: Path) -> list[Path]:
    """Return all `.lean` files under `lean_dir`, excluding `.lake` and `.aeneas`."""
    files = [path for path in lean_dir.rglob("*.lean") if path.is_file() and not (SKIP_DIR_NAMES & set(path.parts))]
    return sorted(files)


def check_sorry_and_omega(lean_dir: Path) -> list[str]:
    """Fail-closed check ensuring zero `sorry` and zero `omega` across all Lean files."""
    forbidden = frozenset({"sorry", "omega"})
    errors: list[str] = []
    for path in discover_lean_files(lean_dir):
        rel = path.relative_to(lean_dir).as_posix()
        text = path.read_text(encoding="utf-8")
        for token, line_no in find_forbidden_tokens(text, forbidden):
            errors.append(f"{rel}:{line_no}: forbidden Lean token `{token}` detected")
    return errors


def discover_theorems(lean_dir: Path) -> list[str]:
    """Collect fully-qualified `DocSemanticVerify.<name>` theorems from non-private declarations."""
    names: list[str] = []
    for path in discover_lean_files(lean_dir):
        if path.name == "lakefile.lean":
            continue
        masked = mask_lean_source(path.read_text(encoding="utf-8"))
        for match in THEOREM_RE.finditer(masked):
            modifiers = ATTR_BLOCK_RE.sub(" ", match.group(1)).split()
            if "private" in modifiers:
                continue
            names.append(f"DocSemanticVerify.{match.group(2)}")
    return sorted(set(names))


def parse_print_axioms_output(stdout: str, expected_theorems: list[str]) -> list[str]:
    """Validate `#print axioms` output against ALLOWED_AXIOMS and expected theorem list."""
    seen: dict[str, set[str]] = {}
    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        none_match = AXIOMS_NONE_RE.match(line)
        if none_match:
            seen[none_match.group(1)] = set()
            continue
        list_match = AXIOMS_LIST_RE.match(line)
        if list_match:
            axioms = {item.strip() for item in list_match.group(2).split(",") if item.strip()}
            seen[list_match.group(1)] = axioms

    errors: list[str] = []
    for theorem in expected_theorems:
        if theorem not in seen:
            errors.append(f"missing `#print axioms` output for theorem `{theorem}`")
            continue
        extra = sorted(seen[theorem] - ALLOWED_AXIOMS)
        if extra:
            errors.append(f"theorem `{theorem}` depends on disallowed axioms: {', '.join(extra)}")
    return errors


def _has_lean_heavy_queue_ticket() -> bool:
    ticket = os.environ.get("HEAVY_QUEUE_HELD")
    if not ticket:
        return False
    ticket_path = Path(ticket)
    started_path = Path(f"{ticket}.started")
    if not (ticket_path.is_file() and started_path.is_file()):
        return False
    text = ticket_path.read_text(encoding="utf-8", errors="ignore")
    return '"kind": "lean"' in text or '"exclusive": true' in text


def _build_lean_command(lean_cmd: list[str]) -> list[str]:
    in_ci = os.environ.get("CI") == "true" or os.environ.get("GITHUB_ACTIONS") == "true"
    if in_ci or _has_lean_heavy_queue_ticket():
        return lean_cmd
    hq = shutil.which("heavy-queue")
    if hq:
        return [hq, "run", "--kind", "lean", "--", *lean_cmd]
    return lean_cmd


def check_axioms(lean_dir: Path) -> list[str]:
    """Build the Lean library, run `lake env lean` on a `#print axioms` probe, and enforce ALLOWED_AXIOMS."""
    theorems = discover_theorems(lean_dir)
    if not theorems:
        return ["no public theorems found to verify axioms"]

    try:
        build_cmd = _build_lean_command(["lake", "build"])
        build_proc = subprocess.run(build_cmd, cwd=str(lean_dir), capture_output=True, text=True, check=False)
    except FileNotFoundError as exc:
        return [f"`lake build` failed before axiom probe: {exc}"]
    if build_proc.returncode != 0:
        detail = (build_proc.stderr or build_proc.stdout).strip()
        return [f"`lake build` failed before axiom probe (exit {build_proc.returncode}): {detail}"]

    probe_lines = ["import DocSemanticVerify", ""] + [f"#print axioms {name}" for name in theorems]
    with tempfile.NamedTemporaryFile("w", suffix=".lean", encoding="utf-8", delete=False) as handle:
        handle.write("\n".join(probe_lines) + "\n")
        probe_path = Path(handle.name)

    try:
        cmd = _build_lean_command(["lake", "env", "lean", str(probe_path)])
        proc = subprocess.run(cmd, cwd=str(lean_dir), capture_output=True, text=True, check=False)
    except FileNotFoundError as exc:
        return [f"`lake env lean` axiom probe failed: {exc}"]
    finally:
        probe_path.unlink(missing_ok=True)

    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        return [f"`lake env lean` axiom probe failed (exit {proc.returncode}): {detail}"]
    return parse_print_axioms_output(proc.stdout, theorems)


def extract_linkml_enums(linkml_path: Path) -> dict[str, set[str]]:
    """Parse LinkML `enums.<Name>.permissible_values` keys."""
    data: dict[str, Any] = yaml.safe_load(linkml_path.read_text(encoding="utf-8")) or {}
    enums = data.get("enums", {})
    result: dict[str, set[str]] = {}
    for name in CONTRACT_ENUMS:
        entry = enums.get(name, {})
        values = entry.get("permissible_values", {}) if isinstance(entry, dict) else {}
        result[name] = set(values.keys())
    return result


def extract_json_schema_enums(schema_path: Path) -> dict[str, set[str]]:
    """Parse Closed JSON Schema `$defs.<Name>.enum` values."""
    data: dict[str, Any] = json.loads(schema_path.read_text(encoding="utf-8"))
    defs = data.get("$defs", {})
    result: dict[str, set[str]] = {}
    for name in CONTRACT_ENUMS:
        entry = defs.get(name, {})
        values = entry.get("enum", []) if isinstance(entry, dict) else []
        result[name] = set(values)
    return result


def extract_lean_syntax_enums(syntax_text: str) -> dict[str, set[str]]:
    """Extract inductive constructor names for each contract enum from `Syntax.lean`."""
    masked = mask_lean_source(syntax_text)
    result: dict[str, set[str]] = {}
    for name in CONTRACT_ENUMS:
        pattern = re.compile(rf"inductive\s+{re.escape(name)}\s+where\s*\n(.*?)(?:\n\s*deriving\b|\n\n|\Z)", re.DOTALL)
        match = pattern.search(masked)
        if not match:
            result[name] = set()
            continue
        body = match.group(1)
        ctors = re.findall(r"^\s*\|\s*([A-Za-z_][A-Za-z0-9_']*)\b", body, re.MULTILINE)
        result[name] = set(ctors)
    return result


def extract_lean_jsonloader_enums(loader_text: str) -> dict[str, set[str]]:
    """Extract matched JSON string literals from `instance : FromJson <Enum>` in `JsonLoader.lean`."""
    uncommented = mask_lean_source(loader_text, mask_strings=False)
    result: dict[str, set[str]] = {}
    for name in CONTRACT_ENUMS:
        pattern = re.compile(
            rf"instance\s*:\s*FromJson\s+{re.escape(name)}\s+where\s*\n(.*?)(?=\ninstance\s*:|\ndef\s+|\nend\s+|\Z)",
            re.DOTALL,
        )
        match = pattern.search(uncommented)
        if not match:
            result[name] = set()
            continue
        body = match.group(1)
        literals = re.findall(r'^\s*\|\s*"([^"]+)"\s*=>\s*\.ok\b', body, re.MULTILINE)
        result[name] = set(literals)
    return result


def check_vocab_contract_3way(linkml_path: Path, schema_path: Path, syntax_path: Path, loader_path: Path) -> list[str]:
    """Verify exact vocabulary equality across LinkML, JSON Schema, Lean Syntax, and Lean FromJson."""
    linkml_enums = extract_linkml_enums(linkml_path)
    schema_enums = extract_json_schema_enums(schema_path)
    syntax_enums = extract_lean_syntax_enums(syntax_path.read_text(encoding="utf-8"))
    loader_enums = extract_lean_jsonloader_enums(loader_path.read_text(encoding="utf-8"))

    errors: list[str] = []
    for name in CONTRACT_ENUMS:
        expected = linkml_enums[name]
        if not expected:
            errors.append(f"VOCAB_CONTRACT_3WAY: LinkML enum `{name}` is empty or missing")
            continue
        for label, actual in (
            ("JSON Schema", schema_enums[name]),
            ("Lean Syntax.lean", syntax_enums[name]),
            ("Lean JsonLoader.lean", loader_enums[name]),
        ):
            if actual != expected:
                missing = sorted(expected - actual)
                extra = sorted(actual - expected)
                errors.append(f"VOCAB_CONTRACT_3WAY mismatch for `{name}` in {label}: missing={missing}, extra={extra}")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify Lean 4 proof hygiene and 3-way vocabulary parity.")
    parser.add_argument("--lean-dir", type=Path, default=DEFAULT_LEAN_DIR)
    parser.add_argument("--linkml", type=Path, default=DEFAULT_LINKML_PATH)
    parser.add_argument("--schema", type=Path, default=DEFAULT_JSON_SCHEMA_PATH)
    parser.add_argument("--skip-axioms", action="store_true", help="Skip `#print axioms` check via `lake env lean`")
    args = parser.parse_args(argv)

    lean_dir = args.lean_dir.resolve()
    syntax_path = lean_dir / "DocSemanticVerify" / "Syntax.lean"
    loader_path = lean_dir / "DocSemanticVerify" / "JsonLoader.lean"

    errors: list[str] = []
    errors.extend(check_sorry_and_omega(lean_dir))
    errors.extend(check_vocab_contract_3way(args.linkml, args.schema, syntax_path, loader_path))
    if not args.skip_axioms:
        errors.extend(check_axioms(lean_dir))

    if errors:
        for err in errors:
            sys.stderr.write(f"ERROR: {err}\n")
        return 1

    axioms_status = "skipped" if args.skip_axioms else "std3"
    sys.stdout.write(f"check_lean_proofs: OK (sorry=0, omega=0, axioms={axioms_status}, VOCAB_CONTRACT_3WAY=exact)\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
