#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Rust module tree and static `#[cfg(...)]` helpers for check_typed_actor_context_tests.py (#335)."""

from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from ignored_tests_scan import items, mask, matching_paren, unescape  # noqa: E402

MOD_DECL = re.compile(r"\b(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+([A-Za-z_]\w*)\s*([;{])")
ATTR_CFG = re.compile(r"#\s*!?\s*\[\s*cfg\s*\(")
OUTER_CFG = re.compile(r"#\s*\[\s*cfg\s*\(")
INNER_ATTR_START = re.compile(r"\s*#\s*!\s*\[")
OUTER_ATTR_START = re.compile(r"\s*#\s*\[")
PATH_ATTR_MASKED = re.compile(r"#\s*\[\s*path\s*=")
PATH_ATTR = re.compile(r'#\s*\[\s*path\s*=\s*(?:r(#*)"(.*?)"\1|"((?:[^"\\]|\\.)*)")\s*\]', re.DOTALL)
BLOCK_HEAD = re.compile(
    r"(?:'[A-Za-z_]\w*\s*:\s*)?(?:(?:pub(?:\s*\([^)]*\))?\s+)?(?:(?:async|const|default|extern|unsafe)\s+)*"
    r"(?:fn|mod|impl|struct|enum|trait|union|if|match|loop|while|for|unsafe)\b|"
    r"(?:async\s+(?:move\s+)?|const\s*|extern\s*|(?:[A-Za-z_]\w*\s*::\s*)*[A-Za-z_]\w*\s*!\s*(?:[A-Za-z_]\w*\s*)?)?\{)"
)
LET_HEAD = re.compile(r"let\b")
PATTERN_GATE = re.compile(r"(?:'[A-Za-z_]\w*\s*:\s*)?(?:(for)\b|(?:if|while)\s+(let)\b)")
ELSE_NEXT = re.compile(r"\s*else\b")
WORD = re.compile(r"\w+")
GROUP_PAIRS = {"(": "()", "[": "[]", "{": "{}"}
EXPRESSION_KEYWORDS = frozenset({"if", "match", "while", "in", "let", "return"})
BLOCK_MODIFIERS = frozenset({"async", "move", "unsafe"})


def matching_brace(text: str, open_pos: int, pair: str = "{}") -> int:
    """Return the index of the `pair[1]` matching `pair[0]` at `open_pos`, or len(text) - 1."""
    depth = 0
    for index in range(open_pos, len(text)):
        char = text[index]
        if char == pair[0]:
            depth += 1
        elif char == pair[1]:
            depth -= 1
            if depth == 0:
                return index
    return len(text) - 1


def top_level_items(body: str) -> list[tuple[int, str]]:
    """Return `(offset, text)` segments at brace depth 0 inside a Rust block."""
    segments: list[tuple[int, str]] = []
    depth = 0
    seg_start = 0
    for index, char in enumerate(body):
        if char == "{":
            if depth == 0:
                segments.append((seg_start, body[seg_start:index]))
            depth += 1
        elif char == "}":
            depth = max(0, depth - 1)
            if depth == 0:
                seg_start = index + 1
    if depth == 0 and seg_start < len(body):
        segments.append((seg_start, body[seg_start:]))
    return segments


def _matching_open_bracket(text: str, close_pos: int) -> int | None:
    depth = 0
    for index in range(close_pos, -1, -1):
        char = text[index]
        if char == "]":
            depth += 1
        elif char == "[":
            depth -= 1
            if depth == 0:
                return index
    return None


def preceding_attributes_start(masked: str, pos: int) -> int:
    """Walk backwards across contiguous outer `#[...]` attributes before `pos`."""
    start = pos
    cursor = pos - 1
    while cursor >= 0:
        while cursor >= 0 and masked[cursor].isspace():
            cursor -= 1
        if cursor < 0 or masked[cursor] != "]":
            break
        open_bracket = _matching_open_bracket(masked, cursor)
        if open_bracket is None:
            break
        hash_pos = open_bracket - 1
        while hash_pos >= 0 and masked[hash_pos].isspace():
            hash_pos -= 1
        if hash_pos < 0 or masked[hash_pos] != "#":
            break
        if masked[hash_pos + 1 : open_bracket].strip() == "!":
            break
        start = hash_pos
        cursor = hash_pos - 1
    return start


def eval_cfg_predicate(predicate: str) -> bool | None:
    """Evaluate a masked `cfg(...)` predicate to True/False when statically known, else None."""
    expr = predicate.strip()
    if expr.endswith(","):
        expr = expr[:-1].rstrip()
    if expr == "true":
        return True
    if expr == "false":
        return False
    open_paren = expr.find("(")
    if open_paren < 0 or not expr.endswith(")"):
        return None
    op = expr[:open_paren].strip()
    if op not in {"all", "any", "not"} or matching_paren(expr, open_paren) != len(expr) - 1:
        return None
    inner = expr[open_paren + 1 : -1].strip()
    if not inner:
        return True if op == "all" else (False if op == "any" else None)
    arg_starts = items(inner, 0, len(inner))
    arg_ends = [start - 1 for start in arg_starts[1:]] + [len(inner)]
    args = [inner[start:end].strip() for start, end in zip(arg_starts, arg_ends) if inner[start:end].strip()]
    values = [eval_cfg_predicate(arg) for arg in args]
    if op == "not":
        return (not values[0]) if len(values) == 1 and values[0] is not None else None
    if op == "all":
        if any(value is False for value in values):
            return False
        return True if all(value is True for value in values) else None
    if any(value is True for value in values):
        return True
    return False if all(value is False for value in values) else None


def is_cfg_disabled(attr_block: str) -> bool:
    """Return True if any `#[cfg(...)]` or `#![cfg(...)]` attribute in `attr_block` is statically false."""
    for match in ATTR_CFG.finditer(attr_block):
        open_paren = match.end() - 1
        close_paren = matching_paren(attr_block, open_paren)
        if close_paren is not None and eval_cfg_predicate(attr_block[open_paren + 1 : close_paren]) is False:
            return True
    return False


def _resolve_child_module(base_dir: Path, mod_name: str) -> Path | None:
    for candidate in (base_dir / f"{mod_name}.rs", base_dir / mod_name / "mod.rs"):
        if candidate.is_file():
            return candidate
    return None


def _iter_top_level_mods(masked: str, start: int, end: int) -> list[tuple[str, str, int, int, int]]:
    """Return `(name, delimiter, attr_start, brace_open, brace_close)` per depth-0 `mod` in `masked[start:end]`."""
    body = masked[start:end]
    decls: list[tuple[str, str, int, int, int]] = []
    for seg_start, seg_text in top_level_items(body):
        seg_end = seg_start + len(seg_text)
        chunk = body[seg_start : seg_end + 1] if seg_end < len(body) and body[seg_end] == "{" else seg_text
        for match in MOD_DECL.finditer(chunk):
            mod_start = start + seg_start + match.start()
            attr_start = preceding_attributes_start(masked, mod_start)
            brace_open = (start + seg_start + match.end() - 1) if match.group(2) == "{" else -1
            brace_close = matching_brace(masked, brace_open) if brace_open >= 0 else -1
            decls.append((match.group(1), match.group(2), attr_start, brace_open, brace_close))
    return decls


def _explicit_path(masked: str, source: str, attr_start: int, attr_end: int) -> str | None:
    path_match = PATH_ATTR_MASKED.search(masked, attr_start, attr_end)
    explicit = PATH_ATTR.match(source, path_match.start()) if path_match else None
    if explicit is None:
        return None
    return explicit.group(2) if explicit.group(3) is None else unescape(explicit.group(3))


def _collect_child_modules(
    masked: str, source: str, start: int, end: int, base_dir: Path, path_base: Path
) -> list[Path]:
    """Resolve `mod` children; inline `#[path]` values are relative to the file or enclosing inline module dir."""
    children: list[Path] = []
    for mod_name, delimiter, attr_start, brace_open, brace_close in _iter_top_level_mods(masked, start, end):
        if delimiter == ";":
            child = _resolve_child_module(base_dir, mod_name)
            if child is not None:
                children.append(child)
        else:
            explicit = _explicit_path(masked, source, attr_start, brace_open)
            child_dir = path_base / explicit if explicit is not None else base_dir / mod_name
            children.extend(_collect_child_modules(masked, source, brace_open + 1, brace_close, child_dir, child_dir))
    return children


def expand_test_modules(root_files: list[Path]) -> list[Path]:
    """Expand registered integration test roots to include active out-of-line `mod <name>;` children."""
    visited: set[Path] = set()
    queue: list[tuple[Path, bool]] = [(path, True) for path in root_files]
    while queue:
        current, is_crate_root = queue.pop(0)
        if current in visited or not current.is_file():
            continue
        visited.add(current)
        base_dir = current.parent if (is_crate_root or current.name == "mod.rs") else current.parent / current.stem
        source = current.read_text(encoding="utf-8")
        masked = blank_cfg_disabled_code(mask(source))
        for child in _collect_child_modules(masked, source, 0, len(masked), base_dir, current.parent):
            if child not in visited:
                queue.append((child, False))
    return sorted(visited)


def inner_cfg_disabled(masked: str, start: int = 0) -> bool:
    """Return True if the leading inner `#![...]` attributes at `start` include a statically false `cfg`."""
    cursor = start
    while match := INNER_ATTR_START.match(masked, cursor):
        close = matching_brace(masked, match.end() - 1, "[]")
        if is_cfg_disabled(masked[match.start() : close + 1]):
            return True
        cursor = close + 1
    return False


def _skip_outer_attributes(masked: str, pos: int) -> int:
    while match := OUTER_ATTR_START.match(masked, pos):
        pos = matching_brace(masked, match.end() - 1, "[]") + 1
    while pos < len(masked) and masked[pos].isspace():
        pos += 1
    return pos


def _is_assignment(masked: str, index: int) -> bool:
    return masked[index] == "=" and masked[index + 1 : index + 2] not in ("=", ">") and masked[index - 1] not in "=!<>"


def _opens_generics(masked: str, index: int) -> bool:
    """Return True if `<` at `index` follows `::` (spaces allowed) or an identifier, not a number or an operator."""
    word_start = index
    while word_start > 0 and (masked[word_start - 1].isalnum() or masked[word_start - 1] == "_"):
        word_start -= 1
    before = index - 1
    while before > 0 and masked[before].isspace():
        before -= 1
    return masked.startswith("::", before - 1) or (word_start < index and not masked[word_start].isdigit())


def _closing_pipe(masked: str, opening: int) -> int:
    """Return the `|` closing a closure parameter list opened at `opening`, skipping nested groups, or -1."""
    index = opening + 1
    while index < len(masked) and masked[index] not in "|)]};":
        index = matching_brace(masked, index, GROUP_PAIRS[masked[index]]) + 1 if masked[index] in "([{" else index + 1
    return index if index < len(masked) and masked[index] == "|" else -1


def _attributed_end(masked: str, attr_end: int) -> int:
    """Return the exclusive end of the item, statement, or block an outer attribute ending at `attr_end` applies to.

    A depth-0 brace group is the body only outside generics, past a `for .. in` / `if let .. =` pattern, and not in
    expression position (after a keyword such as `if` or `match`, or an operator), so condition, scrutinee, pattern,
    and const-generic braces stay in the header. A match arm ends at the block after `=>`.
    """
    start = _skip_outer_attributes(masked, attr_end)
    block_like = BLOCK_HEAD.match(masked, start) is not None
    comma_ends = not block_like and not LET_HEAD.match(masked, start)
    gate_match = PATTERN_GATE.match(masked, start) if block_like else None
    gate = None if gate_match is None else ("in" if gate_match.group(1) else "=")
    generics, expression, arrow, index = 0, not block_like, False, start
    while index < len(masked):
        char, previous = masked[index], masked[index - 1]
        after_arrow, arrow = arrow, False
        if char.isspace():
            arrow = after_arrow
        elif word := WORD.match(masked, index):
            gate = None if word.group() == gate == "in" else gate
            if word.group() not in BLOCK_MODIFIERS:
                expression = word.group() in EXPRESSION_KEYWORDS
            index = word.end()
            continue
        elif char in ")]}":
            return index
        elif char == ";" or (char == "," and comma_ends and not generics):
            return index + 1
        elif char in "([" or (char == "{" and not after_arrow and (generics or gate or expression or not block_like)):
            index, expression = matching_brace(masked, index, GROUP_PAIRS[char]), False
        elif char == "{":
            close = matching_brace(masked, index)
            if not (block_like and ELSE_NEXT.match(masked, close + 1)):
                return close + 1
            index, expression = close, False
        elif masked.startswith("||", index):
            index, expression = index + 1, True
        elif char == "|" and expression and (closing_pipe := _closing_pipe(masked, index)) >= 0:
            index = closing_pipe
        elif char == "<" and _opens_generics(masked, index):
            generics += 1
        elif char == ">" and previous not in "-=" and generics:
            generics, expression = generics - 1, False
        elif char == "=" and masked.startswith("=>", index) and not block_like:
            arrow, index = True, index + 1
        elif char not in ":'":
            gate = None if gate == "=" and _is_assignment(masked, index) else gate
            expression = char != "?" and not (char == "!" and previous.isalnum())
        index += 1
    return len(masked)


def _disabled_spans(masked: str) -> list[tuple[int, int]]:
    spans: list[tuple[int, int]] = []
    for match in OUTER_CFG.finditer(masked):
        attr_close = matching_brace(masked, masked.index("[", match.start()), "[]")
        if is_cfg_disabled(masked[match.start() : attr_close + 1]):
            spans.append((preceding_attributes_start(masked, match.start()), _attributed_end(masked, attr_close + 1)))
    for match in MOD_DECL.finditer(masked):
        if match.group(2) == "{" and inner_cfg_disabled(masked, match.end()):
            spans.append((match.end() - 1, matching_brace(masked, match.end() - 1) + 1))
    return spans


def blank_cfg_disabled_code(masked: str) -> str:
    """Blank statically cfg-disabled files, modules, items, statements, and blocks, preserving character offsets."""
    spans = [(0, len(masked))] if inner_cfg_disabled(masked) else _disabled_spans(masked)
    chars = list(masked)
    for start, end in spans:
        for index in range(start, end):
            if chars[index] != "\n":
                chars[index] = " "
    return "".join(chars)
