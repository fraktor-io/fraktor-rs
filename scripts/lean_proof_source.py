#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check Lean evidence source with a lexer shared by the static gates.

Qualified and quoted identifiers are name tokens. Bare `sorry` and `admit`,
`sorryAx` even inside a qualified name, and axiom declarations fail the gate.
Use a qualified function name for projections whose receiver is an expression.

Check the holes of the direct interpolations listed in INTERPOLATED_PREFIXES.
Other quoted strings fail if an unescaped brace is left open or encloses
a proof keyword. Use a raw string for literal braces in those cases. The
lexer reads each source file independently of imports and Lean scopes.
Lean Verify checks compiled proofs and their axiom dependencies.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

# Lean's isLetterLike and isSubScriptAlnum in Init/Meta/Defs.lean.
LETTER = (
    r"A-Za-z_\u0391-\u039f\u03a1-\u03a2\u03a4-\u03a9\u03b1-\u03ba\u03bc-\u03fb"
    r"\u1f00-\u1ffe\u2100-\u214f\U0001d49c-\U0001d59f\u00c0-\u00d6\u00d8-\u00f6\u00f8-\u017f"
)
CONTINUATION = LETTER + r"0-9'!?\u2080-\u2089\u2090-\u209c\u1d62-\u1d6a\u2c7c"
NAME_PART = rf"(?:[{LETTER}][{CONTINUATION}]*|«[^»]*»)"
NAME = rf"{NAME_PART}(?:\.{NAME_PART})*"
NAME_PART_RE = re.compile(NAME_PART)
NAME_RE = re.compile(rf"`?{NAME}")
TOKEN_RE = re.compile(
    rf"""(?P<line>--)|(?P<block>/-)|r(?P<hashes>\#*)"|(?P<string>")
    |(?P<char>'(?:\\(?:x[0-9a-fA-F]{{2}}|.)|[^\\'\n])')
    |(?P<name>{NAME_RE.pattern})|(?P<brace>[{{}}])""",
    re.VERBOSE,
)
THEOREM_RE = re.compile(
    rf"^[ \t]*(?:@\[[^\]]*\]\s*)*(?:(?:public|private|protected|noncomputable|nonrec)\s+)*"
    rf"(?:theorem|lemma)\s+({NAME})",
    re.MULTILINE,
)
AXIOM_SIGNATURE_RE = re.compile(rf"\s+{NAME}\s*(?=[:(\[{{⦃]|\.\{{)")
INTERPOLATED_PREFIXES = {"s!", "m!", "f!", "println!", "dbg_trace", "throwError"}
AMBIGUOUS_INTERPOLATION = "ambiguous string interpolation"
POSSIBLE_PROOF_RE = re.compile(rf"(?<![{CONTINUATION}])(?:sorryAx|sorry|admit|axiom)(?![{CONTINUATION}])")


@dataclass(frozen=True)
class LeanProofs:
    theorems: tuple[str, ...]
    forbidden: tuple[str, ...]


def _blank(code: list[str], start: int, end: int) -> None:
    code[start:end] = (char if char == "\n" else " " for char in code[start:end])


def _block_end(text: str, start: int) -> int:
    depth = 1
    index = start
    while index < len(text) and depth:
        if text.startswith("/-", index):
            depth += 1
            index += 2
        elif text.startswith("-/", index):
            depth -= 1
            index += 2
        else:
            index += 1
    return index


def _mask_string(text: str, code: list[str], markers: set[str], start: int, interpolated: bool) -> int:
    index = segment = brace_start = start
    braces = 0
    while index < len(text) and text[index] != '"':
        if text[index] == "\\":
            index += 2
            continue
        if text[index] == "{":
            if interpolated:
                _blank(code, segment, index)
                index = segment = _mask_code(text, code, markers, index + 1, in_hole=True)
                continue
            if braces == 0:
                brace_start = index + 1
            braces += 1
        elif text[index] == "}" and braces:
            braces -= 1
            if braces == 0 and POSSIBLE_PROOF_RE.search(text, brace_start, index):
                markers.add(AMBIGUOUS_INTERPOLATION)
        index += 1
    if braces:
        markers.add(AMBIGUOUS_INTERPOLATION)
    _blank(code, segment, min(index, len(text)))
    return min(index + 1, len(text))


def _mask_code(text: str, code: list[str], markers: set[str], index: int = 0, in_hole: bool = False) -> int:
    depth = 0
    previous = None
    while token := TOKEN_RE.search(text, index):
        start, index = token.span()
        match token.lastgroup:
            case "line":
                end = text.find("\n", index)
                index = len(text) if end < 0 else end
                _blank(code, start, index)
                continue
            case "block":
                index = _block_end(text, index)
                _blank(code, start, index)
                continue
            case "hashes":
                closing = '"' + token["hashes"]
                end = text.find(closing, index)
                _blank(code, index, len(text) if end < 0 else end)
                index = len(text) if end < 0 else end + len(closing)
            case "string":
                interpolated = (
                    previous is not None
                    and previous[0] in INTERPOLATED_PREFIXES
                    and not "".join(code[previous.end() : start]).strip()
                )
                index = _mask_string(text, code, markers, index, interpolated)
            case "char":
                _blank(code, start + 1, index - 1)
            case "name" if "«" in token[0]:
                code[start:index] = token[0].replace("\n", " ")
            case "brace" if in_hole:
                if token[0] == "}" and depth == 0:
                    return index
                depth += 1 if token[0] == "{" else -1
        previous = token
    return len(text)


def _add_forbidden_markers(code: str, markers: set[str]) -> None:
    for token in NAME_RE.finditer(code):
        name = token[0]
        if "sorryAx" in name and any(part in {"sorryAx", "«sorryAx»"} for part in NAME_PART_RE.findall(name)):
            markers.add("sorryAx")
        elif name in {"sorry", "admit"}:
            markers.add(name)
        elif name == "axiom" and code[token.start() - 1 : token.start()] != ".":
            if AXIOM_SIGNATURE_RE.match(code, token.end()):
                markers.add(name)


def mask_lean_source(text: str) -> str:
    """Return `text` with Lean comments, string literals, and char literals blanked."""
    masked = list(text)
    markers: set[str] = set()
    _mask_code(text, masked, markers)
    return "".join(masked)


def read_lean_proofs(path: Path) -> LeanProofs:
    text = path.read_text(encoding="utf-8")
    masked = list(text)
    markers: set[str] = set()
    _mask_code(text, masked, markers)
    code = "".join(masked)
    _add_forbidden_markers(code, markers)
    return LeanProofs(tuple(dict.fromkeys(THEOREM_RE.findall(code))), tuple(sorted(markers)))
