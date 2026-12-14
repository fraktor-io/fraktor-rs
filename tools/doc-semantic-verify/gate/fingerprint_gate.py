#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Independent Layer 3 fingerprint gate for bilingual documentation IR.

Strict independence boundary: this module never imports ast_parser, nlp, or any
extractor module. It validates raw JSON IR files Fail-Closed using only the
Python standard library and the committed Closed JSON Schema.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import sys
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path, PurePosixPath
from typing import Any

ALLOWED_DOC_PREFIXES: tuple[str, ...] = ("website/docs/common/", "website/docs/user/", "website/docs/dev/")

EVIDENCE_COLLECTIONS: tuple[str, ...] = ("claims", "hierarchy_edges", "parity_warnings", "dropped_diagnostics")

DEFAULT_SCHEMA_PATH = Path(__file__).resolve().parent.parent / "schema" / "doc_semantics.schema.json"


class GateError(Exception):
    """Fail-Closed error raised when an IR fails any fingerprint gate check."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(f"{code}: {message}")


@dataclass(frozen=True)
class GateResult:
    """Summary returned when an IR passes all fingerprint gate checks."""

    ok: bool
    sources: dict[str, str]
    checked_quotes: int


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise GateError("GATE_DUPLICATE_JSON_KEY", f"Duplicate JSON key detected: {key!r}")
        obj[key] = value
    return obj


def parse_json_no_duplicate_keys(raw_json: str) -> Any:
    """Parse JSON text while rejecting duplicate keys and preserving decimal precision."""
    try:
        return json.loads(raw_json, object_pairs_hook=_reject_duplicate_keys, parse_float=Decimal)
    except GateError:
        raise
    except json.JSONDecodeError as exc:
        raise GateError("GATE_INVALID_JSON", f"Malformed JSON input: {exc}") from exc


def _resolve_ref(ref: str, root_schema: dict[str, Any]) -> dict[str, Any]:
    prefix = "#/$defs/"
    if not ref.startswith(prefix):
        raise GateError("GATE_SCHEMA_VIOLATION", f"Unsupported schema $ref: {ref}")
    def_name = ref[len(prefix) :]
    defs = root_schema.get("$defs", {})
    if def_name not in defs:
        raise GateError("GATE_SCHEMA_VIOLATION", f"Unknown schema definition: {def_name}")
    return defs[def_name]


def _is_json_integer(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return True
    if isinstance(value, Decimal):
        return value.is_finite() and value == value.to_integral_value()
    return isinstance(value, float) and math.isfinite(value) and value.is_integer()


_JSON_TYPE_VALIDATORS: dict[str, Callable[[Any], bool]] = {
    "object": lambda value: isinstance(value, dict),
    "array": lambda value: isinstance(value, list),
    "string": lambda value: isinstance(value, str),
    "integer": _is_json_integer,
    "boolean": lambda value: isinstance(value, bool),
    "null": lambda value: value is None,
}


def _matches_json_type(value: Any, expected: str) -> bool:
    checker = _JSON_TYPE_VALIDATORS.get(expected)
    return checker(value) if checker is not None else False


def _validate_object_node(
    instance: dict[str, Any], schema: dict[str, Any], root_schema: dict[str, Any], path: str
) -> None:
    for req in schema.get("required", []):
        if req not in instance:
            raise GateError("GATE_SCHEMA_VIOLATION", f"{path}: missing required property {req!r}")
    props = schema.get("properties", {})
    if schema.get("additionalProperties") is False:
        for key in instance:
            if key not in props:
                raise GateError("GATE_SCHEMA_VIOLATION", f"{path}: unexpected property {key!r}")
    for key, val in instance.items():
        if key in props:
            _validate_node(val, props[key], root_schema, f"{path}/{key}")


def _validate_scalar_constraints(instance: Any, schema: dict[str, Any], path: str) -> None:
    if "enum" in schema and instance not in schema["enum"]:
        raise GateError("GATE_SCHEMA_VIOLATION", f"{path}: value {instance!r} not in allowed enum {schema['enum']}")
    if isinstance(instance, str):
        min_len = schema.get("minLength")
        if min_len is not None and len(instance) < min_len:
            raise GateError("GATE_SCHEMA_VIOLATION", f"{path}: string length {len(instance)} < minLength {min_len}")
        pattern = schema.get("pattern")
        if pattern is not None and re.search(pattern, instance) is None:
            raise GateError("GATE_SCHEMA_VIOLATION", f"{path}: string {instance!r} does not match pattern {pattern!r}")
    if _is_json_integer(instance):
        minimum = schema.get("minimum")
        if minimum is not None and instance < minimum:
            raise GateError("GATE_SCHEMA_VIOLATION", f"{path}: integer {instance} < minimum {minimum}")


def _validate_node(instance: Any, schema: dict[str, Any], root_schema: dict[str, Any], path: str) -> None:
    if "$ref" in schema:
        _validate_node(instance, _resolve_ref(schema["$ref"], root_schema), root_schema, path)
        return
    expected_type = schema.get("type")
    if expected_type is not None:
        allowed = [expected_type] if isinstance(expected_type, str) else list(expected_type)
        if not any(_matches_json_type(instance, item) for item in allowed):
            raise GateError(
                "GATE_SCHEMA_VIOLATION", f"{path}: expected type {expected_type}, got {type(instance).__name__}"
            )
    _validate_scalar_constraints(instance, schema, path)
    if isinstance(instance, dict):
        _validate_object_node(instance, schema, root_schema, path)
    elif isinstance(instance, list):
        min_items = schema.get("minItems")
        if min_items is not None and len(instance) < min_items:
            raise GateError("GATE_SCHEMA_VIOLATION", f"{path}: array length {len(instance)} < minItems {min_items}")
        item_schema = schema.get("items")
        if item_schema is not None:
            for idx, item in enumerate(instance):
                _validate_node(item, item_schema, root_schema, f"{path}[{idx}]")


def validate_closed_schema(instance: Any, schema: dict[str, Any]) -> None:
    """Validate an IR instance against the committed Closed JSON Schema."""
    _validate_node(instance, schema, schema, "$")


def _normalize_declared_rel_path(rel_path: str) -> str:
    if not rel_path or rel_path.startswith(("/", "\\")):
        raise GateError("GATE_PATH_ESCAPE", f"Absolute or empty path is forbidden: {rel_path!r}")
    posix = rel_path.replace("\\", "/")
    parts = PurePosixPath(posix).parts
    if ".." in parts:
        raise GateError("GATE_PATH_ESCAPE", f"Parent directory traversal is forbidden: {rel_path!r}")
    return posix


def _enforce_allowed_scope(norm_rel: str) -> None:
    if not any(norm_rel.startswith(prefix) for prefix in ALLOWED_DOC_PREFIXES):
        raise GateError(
            "GATE_SCOPE_VIOLATION", f"Path {norm_rel!r} is outside allowlisted website/docs/{{common,user,dev}}/ scope"
        )


def resolve_allowed_file(repo_root_real: str, rel_path: str) -> tuple[str, str]:
    """Resolve a path inside repo_root via realpath and enforce allowlisted doc scope."""
    declared_posix = _normalize_declared_rel_path(rel_path)
    candidate = os.path.join(repo_root_real, *PurePosixPath(declared_posix).parts)
    if not os.path.exists(candidate):
        raise GateError("GATE_PATH_ESCAPE", f"Referenced file does not exist: {rel_path!r}")
    resolved = os.path.realpath(candidate)
    try:
        common = os.path.commonpath([repo_root_real, resolved])
    except ValueError as exc:
        raise GateError("GATE_PATH_ESCAPE", f"Path escapes repository boundary: {rel_path!r}") from exc
    if common != repo_root_real or resolved == repo_root_real or not os.path.isfile(resolved):
        raise GateError("GATE_PATH_ESCAPE", f"Path escapes repository boundary: {rel_path!r} -> {resolved!r}")
    resolved_rel = os.path.relpath(resolved, repo_root_real).replace(os.sep, "/")
    _enforce_allowed_scope(declared_posix)
    _enforce_allowed_scope(resolved_rel)
    return resolved, resolved_rel


def _verify_sources(ir: dict[str, Any], repo_root_real: str) -> tuple[dict[str, str], dict[str, bytes]]:
    verified_digests: dict[str, str] = {}
    verified_bytes: dict[str, bytes] = {}
    for src in ir["sources"]:
        real_path, norm_rel = resolve_allowed_file(repo_root_real, src["path"])
        raw_bytes = Path(real_path).read_bytes()
        actual_sha = hashlib.sha256(raw_bytes).hexdigest()
        if actual_sha != src["sha256"]:
            raise GateError(
                "GATE_SHA256_MISMATCH",
                f"SHA-256 mismatch for {src['path']!r}: expected {src['sha256']}, got {actual_sha}",
            )
        verified_digests[norm_rel] = actual_sha
        verified_bytes[norm_rel] = raw_bytes
    return verified_digests, verified_bytes


_PHYSICAL_LINE_BREAK_RE = re.compile(r"\r\n|\n|\r")


@dataclass
class _EvidenceCheckContext:
    repo_root_real: str
    verified_bytes: dict[str, bytes]
    line_cache: dict[str, list[str]]


def _split_physical_lines(text: str) -> list[str]:
    """Split text strictly on physical file line endings (CRLF, LF, CR)."""
    if not text:
        return []
    if text.endswith("\r\n"):
        trimmed = text[:-2]
    elif text.endswith(("\n", "\r")):
        trimmed = text[:-1]
    else:
        trimmed = text
    return _PHYSICAL_LINE_BREAK_RE.split(trimmed)


def _verify_evidence_item(col_name: str, item: dict[str, Any], ctx: _EvidenceCheckContext) -> None:
    if col_name == "claims" and item["provenance"] == "ledger" and item["is_proved"] is not False:
        raise GateError("GATE_LEDGER_PROVED_FORBIDDEN", f"Ledger claim {item['id']!r} illegally sets is_proved=true")
    evidence = item["evidence"]
    _, norm_rel = resolve_allowed_file(ctx.repo_root_real, evidence["file"])
    if norm_rel not in ctx.verified_bytes:
        raise GateError(
            "GATE_UNFINGERPRINTED_EVIDENCE_FILE",
            f"{col_name}[{item['id']}]: evidence file {evidence['file']!r} is not declared in fingerprinted sources",
        )
    if norm_rel not in ctx.line_cache:
        ctx.line_cache[norm_rel] = _split_physical_lines(ctx.verified_bytes[norm_rel].decode("utf-8"))
    lines = ctx.line_cache[norm_rel]
    raw_line = evidence["line"]
    if raw_line < 1 or raw_line > len(lines):
        raise GateError(
            "GATE_LINE_OUT_OF_RANGE",
            f"{col_name}[{item['id']}]: line {raw_line} out of range (1..{len(lines)}) in {evidence['file']!r}",
        )
    line_no = int(raw_line)
    quote = evidence["quote"]
    if "\n" in quote or "\r" in quote or quote not in lines[line_no - 1]:
        raise GateError(
            "GATE_QUOTE_MISMATCH", f"{col_name}[{item['id']}]: quote not found verbatim on {evidence['file']}:{line_no}"
        )


def run_fingerprint_gate(
    ir_path: Path | str, schema_path: Path | str = DEFAULT_SCHEMA_PATH, repo_root: Path | str | None = None
) -> GateResult:
    """Run all Fail-Closed fingerprint gate checks against an IR JSON file."""
    root = Path(repo_root) if repo_root is not None else Path.cwd()
    repo_root_real = os.path.realpath(str(root))
    raw_json = Path(ir_path).read_text(encoding="utf-8")
    ir = parse_json_no_duplicate_keys(raw_json)
    schema = parse_json_no_duplicate_keys(Path(schema_path).read_text(encoding="utf-8"))
    validate_closed_schema(ir, schema)
    verified_digests, verified_bytes = _verify_sources(ir, repo_root_real)

    ctx = _EvidenceCheckContext(repo_root_real=repo_root_real, verified_bytes=verified_bytes, line_cache={})
    checked_quotes = 0
    for col_name in EVIDENCE_COLLECTIONS:
        for item in ir.get(col_name, []):
            _verify_evidence_item(col_name, item, ctx)
            checked_quotes += 1

    return GateResult(ok=True, sources=verified_digests, checked_quotes=checked_quotes)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Independent Fail-Closed fingerprint gate for bilingual doc IR.")
    parser.add_argument("ir_path", help="Path to the DocumentPairIR JSON file")
    parser.add_argument("--schema", default=str(DEFAULT_SCHEMA_PATH), help="Path to doc_semantics.schema.json")
    parser.add_argument("--repo-root", default=None, help="Repository root directory (defaults to CWD)")
    args = parser.parse_args(argv)
    try:
        result = run_fingerprint_gate(args.ir_path, args.schema, args.repo_root)
    except GateError as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    payload = {"ok": result.ok, "sources": result.sources, "checked_quotes": result.checked_quotes}
    sys.stdout.write(json.dumps(payload, ensure_ascii=False) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
