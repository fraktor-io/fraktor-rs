#!/usr/bin/env python3
"""Structural ledger guard for launches without PyYAML (issue #463 B1).

Shared by record_already_green and ledger_case_targets. Rejects a ledger
this fallback cannot read: a column-0 value continuation, an anchor, alias
or merge, a broken flow or quote, tab indentation, a duplicate node id, or
an unknown top-level key.
"""

import re
from pathlib import Path

from ledger_case_fields import NOT_COUNTED, OUTSIDE

TOP_LEVEL_KEYS = frozenset(("nodes", "retired", "version", "meta", "schema"))
FLOW_DELTAS = {"[": (1, 0), "]": (-1, 0), "{": (0, 1), "}": (0, -1)}
_ALIAS = re.compile(r"(?<![A-Za-z0-9_])[&*][A-Za-z0-9_]")
_MERGE = re.compile(r"<<\s*:")


def _blank_yaml_scalars(line):
    """Replace the contents of quoted scalars with spaces for a token scan."""
    out = []
    quote = None
    i = 0
    while i < len(line):
        ch = line[i]
        if quote is not None:
            if quote == '"' and ch == "\\":
                out.append("  ")
                i += 2
                continue
            if ch == quote:
                quote = None
                out.append(ch)
            else:
                out.append(" ")
            i += 1
            continue
        if ch in ("'", '"'):
            quote = ch
            out.append(ch)
            i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _target_row_text(text, node_id):
    """Split the ledger text into the blocks of the rows with this id."""
    blocks = []
    current = None
    for line in text.splitlines():
        if re.match(r"- ", line):
            if current is not None:
                blocks.append("\n".join(current))
            current = [line] if line[2:].strip() == f"id: {node_id}" else None
        elif re.match(r"[^ \t#]", line):
            if current is not None:
                blocks.append("\n".join(current))
                current = None
        elif current is not None:
            current.append(line)
    if current is not None:
        blocks.append("\n".join(current))
    return blocks


def check_without_pyyaml(ledger_path, node_id):
    """Return a rejection detail for a ledger read without PyYAML, or None."""
    try:
        text = Path(ledger_path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        return f"{ledger_path}: the ledger cannot be re-checked without PyYAML: {error}"
    problems = []
    square = 0
    curly = 0
    ids = set()
    for number, line in enumerate(text.splitlines(), 1):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        leading = line[: len(line) - len(line.lstrip())]
        if "\t" in leading:
            problems.append(f"line {number}: tab indentation")
        if line[:1] not in (" ", "\t", "-", "#"):
            key = line.split(":", 1)[0].strip()
            if key not in TOP_LEVEL_KEYS:
                problems.append(f"line {number}: unsupported top-level line")
        if line.startswith("- id:"):
            value = line[len("- id:") :].strip()
            if value in ids:
                problems.append(f"line {number}: duplicate node id {value}")
            ids.add(value)
        scanned = _blank_yaml_scalars(line)
        if _MERGE.search(scanned) or _ALIAS.search(scanned):
            problems.append(f"line {number}: anchor, alias or merge")
        for ch in scanned:
            delta = FLOW_DELTAS.get(ch)
            if delta is None:
                continue
            square += delta[0]
            curly += delta[1]
            if square < 0 or curly < 0:
                problems.append(f"line {number}: unbalanced flow collection")
                square = curly = 0
                break
    if square != 0 or curly != 0:
        problems.append("the document has an unclosed flow collection")
    if problems:
        return f"{ledger_path}: the ledger cannot be re-checked without PyYAML: " + "; ".join(problems[:3])
    blocks = _target_row_text(text, node_id)
    if len(blocks) != 1:
        return f"{node_id}: the ledger has {len(blocks)} rows with this id"
    if any(key in blocks[0] for key in (OUTSIDE, NOT_COUNTED, "carried")):
        return "the ledger cannot be re-checked without PyYAML"
    return None
