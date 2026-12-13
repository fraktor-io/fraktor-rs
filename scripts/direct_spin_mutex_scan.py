#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Rust source scanner for direct `spin::Mutex` / `MutexGuard` occurrences (#1979)."""

from __future__ import annotations

import re
from bisect import bisect_right
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

SPIN_MUTEX_TYPES = frozenset({"Mutex", "MutexGuard"})
USE_STMT_RE = re.compile(r"\b(?:pub(?:\s*\([^)]*\))?\s+)?use\s+([^;]+);")
IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
RUST_KEYWORDS = frozenset(
    {
        "as",
        "async",
        "await",
        "break",
        "const",
        "continue",
        "crate",
        "dyn",
        "else",
        "enum",
        "extern",
        "false",
        "fn",
        "for",
        "if",
        "impl",
        "in",
        "let",
        "loop",
        "match",
        "mod",
        "move",
        "mut",
        "pub",
        "ref",
        "return",
        "static",
        "struct",
        "trait",
        "true",
        "type",
        "unsafe",
        "use",
        "where",
        "while",
        "yield",
    }
)


@dataclass(frozen=True)
class Occurrence:
    line: int
    token: str


@dataclass(frozen=True)
class SpinImports:
    root_aliases: frozenset[str]
    mutex_mod_aliases: frozenset[str]
    type_names: frozenset[str]


def is_test_file(relative: Path) -> bool:
    name = relative.name
    return name == "tests.rs" or name.endswith(("_test.rs", "_tests.rs")) or "tests" in relative.parts[:-1]


def _blank_preserving_newlines(chunk: str) -> str:
    return "".join("\n" if ch == "\n" else " " for ch in chunk)


def _skip_quoted_string(text: str, pos: int) -> int:
    index = pos + 1
    length = len(text)
    while index < length:
        ch = text[index]
        if ch == "\\":
            index += 2
            continue
        if ch == '"':
            return index + 1
        index += 1
    return length


def _skip_raw_string(text: str, pos: int) -> int | None:
    start = pos + 1 if text.startswith("br", pos) else pos
    if start >= len(text) or text[start] != "r":
        return None
    if start > 0 and pos == start and (text[start - 1].isalnum() or text[start - 1] == "_"):
        return None
    index = start + 1
    hashes = 0
    while index < len(text) and text[index] == "#":
        hashes += 1
        index += 1
    if index >= len(text) or text[index] != '"':
        return None
    closing = '"' + ("#" * hashes)
    end = text.find(closing, index + 1)
    return len(text) if end == -1 else end + len(closing)


def _skip_char_literal(text: str, pos: int) -> int | None:
    length = len(text)
    if pos + 1 < length and text[pos + 1] == "\\":
        end = text.find("'", pos + 3)
        return length if end == -1 else end + 1
    if pos + 2 < length and text[pos + 2] == "'":
        return pos + 3
    return None


def _skip_comment(text: str, pos: int) -> int | None:
    if not text.startswith(("//", "/*"), pos):
        return None
    length = len(text)
    if text[pos + 1] == "/":
        end = text.find("\n", pos)
        return length if end == -1 else end
    depth = 0
    index = pos
    while index < length:
        if text.startswith("/*", index):
            depth += 1
            index += 2
        elif text.startswith("*/", index):
            depth -= 1
            index += 2
            if depth == 0:
                return index
        else:
            index += 1
    return length


def strip_comments_and_literals(text: str) -> str:
    """Replaces Rust comments and literals with spaces while keeping line numbers intact."""
    out: list[str] = []
    index = 0
    length = len(text)
    while index < length:
        comment_end = _skip_comment(text, index)
        if comment_end is not None:
            out.append(_blank_preserving_newlines(text[index:comment_end]))
            index = comment_end
            continue
        ch = text[index]
        literal_end: int | None = None
        if ch == '"':
            literal_end = _skip_quoted_string(text, index)
        elif ch == "b" and index + 1 < length and text[index + 1] == '"':
            literal_end = _skip_quoted_string(text, index + 1)
        elif ch == "r" or text.startswith("br", index):
            literal_end = _skip_raw_string(text, index)
        elif ch == "'":
            literal_end = _skip_char_literal(text, index)
        if literal_end is not None:
            out.append(_blank_preserving_newlines(text[index:literal_end]))
            index = literal_end
            continue
        out.append(ch)
        index += 1
    return "".join(out)


def _split_top_level(text: str) -> list[str]:
    parts: list[str] = []
    depth = 0
    start = 0
    for index, ch in enumerate(text):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth = max(0, depth - 1)
        elif ch == "," and depth == 0:
            item = text[start:index].strip()
            if item:
                parts.append(item)
            start = index + 1
    tail = text[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def _expand_use_tree(prefix: list[str], tree: str) -> list[tuple[list[str], str | None]]:
    tree = tree.strip()
    if not tree:
        return []
    brace = tree.find("{")
    if brace != -1 and tree.endswith("}"):
        head = tree[:brace].strip().rstrip(":")
        sub_prefix = prefix + [seg.strip() for seg in head.split("::") if seg.strip()]
        inner = tree[brace + 1 : -1]
        expanded: list[tuple[list[str], str | None]] = []
        for item in _split_top_level(inner):
            expanded.extend(_expand_use_tree(sub_prefix, item))
        return expanded
    alias: str | None = None
    if " as " in tree:
        tree, alias_part = tree.rsplit(" as ", 1)
        alias = alias_part.strip()
    segs = [seg.strip() for seg in tree.strip().lstrip(":").split("::") if seg.strip()]
    if segs == ["self"]:
        return [(prefix, alias)]
    return [(prefix + segs, alias)]


def _extract_use_imports(body: str) -> SpinImports:
    root_aliases: set[str] = set()
    mutex_mod_aliases: set[str] = set()
    type_names: set[str] = set()
    for path, alias in _expand_use_tree([], body):
        if not path or path[0] != "spin" or alias == "_":
            continue
        rest = path[1:]
        if rest == []:
            if alias and IDENT_RE.match(alias):
                root_aliases.add(alias)
        elif rest == ["*"]:
            type_names.update(SPIN_MUTEX_TYPES)
            mutex_mod_aliases.add("mutex")
        elif rest == ["mutex", "*"]:
            type_names.update(SPIN_MUTEX_TYPES)
        elif rest == ["mutex"]:
            target = alias or "mutex"
            if IDENT_RE.match(target):
                mutex_mod_aliases.add(target)
        elif rest in (["Mutex"], ["MutexGuard"], ["mutex", "Mutex"], ["mutex", "MutexGuard"]):
            target = alias or rest[-1]
            if IDENT_RE.match(target):
                type_names.add(target)
    return SpinImports(frozenset(root_aliases), frozenset(mutex_mod_aliases), frozenset(type_names))


def _brace_spans(stripped: str) -> list[tuple[int, int]]:
    stack: list[int] = []
    spans: list[tuple[int, int]] = []
    for index, ch in enumerate(stripped):
        if ch == "{":
            stack.append(index)
        elif ch == "}" and stack:
            spans.append((stack.pop(), index + 1))
    return spans


def _enclosing_span(spans: list[tuple[int, int]], pos: int, length: int) -> tuple[int, int]:
    best = (0, length)
    for start, end in spans:
        if start <= pos < end and (end - start) < (best[1] - best[0]):
            best = (start, end)
    return best


def parse_scoped_spin_imports(stripped: str) -> tuple[list[tuple[int, int, SpinImports]], str]:
    """Extracts spin mutex imports with their enclosing brace scopes and blanks `use` statements."""
    spans = _brace_spans(stripped)
    scoped: list[tuple[int, int, SpinImports]] = []
    length = len(stripped)

    def _consume(match: re.Match[str]) -> str:
        imp = _extract_use_imports(match.group(1).strip())
        if imp.root_aliases or imp.mutex_mod_aliases or imp.type_names:
            start, end = _enclosing_span(spans, match.start(), length)
            scoped.append((start, end, imp))
        return _blank_preserving_newlines(match.group(0))

    without_uses = USE_STMT_RE.sub(_consume, stripped)
    return scoped, without_uses


def _union_imports(scoped: list[tuple[int, int, SpinImports]], pos: int | None = None) -> SpinImports:
    roots: set[str] = set()
    mods: set[str] = set()
    types: set[str] = set()
    for start, end, imp in scoped:
        if pos is None or start <= pos < end:
            roots.update(imp.root_aliases)
            mods.update(imp.mutex_mod_aliases)
            types.update(imp.type_names)
    return SpinImports(frozenset(roots), frozenset(mods), frozenset(types))


def parse_spin_imports(stripped: str) -> tuple[SpinImports, str]:
    """Extracts spin mutex imports and returns the source with `use` statements blanked out."""
    scoped, without_uses = parse_scoped_spin_imports(stripped)
    return _union_imports(scoped), without_uses


def _build_occurrence_patterns(imports: SpinImports) -> tuple[re.Pattern[str], re.Pattern[str] | None]:
    roots = "|".join(re.escape(name) for name in sorted({"spin", *imports.root_aliases}))
    mod_parts = [f"(?:{roots})\\s*::\\s*(?:mutex\\s*::\\s*)?(?:Mutex|MutexGuard)"]
    if imports.mutex_mod_aliases:
        mods = "|".join(re.escape(name) for name in sorted(imports.mutex_mod_aliases))
        mod_parts.append(f"(?:{mods})\\s*::\\s*(?:Mutex|MutexGuard)")
    qualified = re.compile(r"(?<![A-Za-z0-9_])(?:::\s*)?(?:" + "|".join(mod_parts) + r")\b")
    bare: re.Pattern[str] | None = None
    if imports.type_names:
        names = "|".join(re.escape(name) for name in sorted(imports.type_names))
        bare = re.compile(r"(?<![A-Za-z0-9_:.])(?:" + names + r")\b")
    return qualified, bare


def _prev_non_ws(text: str, pos: int) -> int:
    index = pos - 1
    while index >= 0 and text[index].isspace():
        index -= 1
    return index


def _is_member_or_path_tail(text: str, start: int, match_text: str) -> bool:
    prev = _prev_non_ws(text, start)
    if prev < 0:
        return False
    if match_text.startswith("::"):
        if not (text[prev].isalnum() or text[prev] == "_"):
            return False
        word_start = prev
        while word_start > 0 and (text[word_start - 1].isalnum() or text[word_start - 1] == "_"):
            word_start -= 1
        return text[word_start : prev + 1] not in RUST_KEYWORDS
    return text[prev] == "." or (prev >= 1 and text[prev - 1 : prev + 1] == "::")


def _qualified_in_scope(token: str, active: SpinImports) -> bool:
    head = token.lstrip(":").split("::", 1)[0].strip()
    return head == "spin" or head in active.root_aliases or head in active.mutex_mod_aliases


def _line_starts(text: str) -> list[int]:
    starts = [0]
    pos = text.find("\n")
    while pos != -1:
        starts.append(pos + 1)
        pos = text.find("\n", pos + 1)
    return starts


def count_direct_spin_mutex(
    text: str, excluded_lines: Counter[str] | None = None
) -> tuple[list[Occurrence], Counter[str]]:
    """Counts non-excluded direct `spin::Mutex` / `MutexGuard` occurrences in Rust source."""
    stripped = strip_comments_and_literals(text)
    scoped, body = parse_scoped_spin_imports(stripped)
    qualified_re, bare_re = _build_occurrence_patterns(_union_imports(scoped))
    remaining = Counter(excluded_lines) if excluded_lines else Counter()
    starts = _line_starts(body)
    raw_lines = text.splitlines()

    raw_matches: list[tuple[int, int, str]] = []
    for match in qualified_re.finditer(body):
        if _is_member_or_path_tail(body, match.start(), match.group(0)):
            continue
        if _qualified_in_scope(match.group(0), _union_imports(scoped, match.start())):
            raw_matches.append((match.start(), match.end(), match.group(0)))
    if bare_re is not None:
        for match in bare_re.finditer(body):
            if any(start <= match.start() < end for start, end, _ in raw_matches):
                continue
            if _is_member_or_path_tail(body, match.start(), match.group(0)):
                continue
            if match.group(0) in _union_imports(scoped, match.start()).type_names:
                raw_matches.append((match.start(), match.end(), match.group(0)))

    by_line: dict[int, list[tuple[int, str]]] = {}
    for start, _, token in raw_matches:
        line_no = bisect_right(starts, start)
        by_line.setdefault(line_no, []).append((start, " ".join(token.split())))

    occurrences: list[Occurrence] = []
    for line_no in sorted(by_line):
        trimmed = raw_lines[line_no - 1].strip() if line_no <= len(raw_lines) else ""
        if remaining.get(trimmed, 0) > 0:
            remaining[trimmed] -= 1
            continue
        for _, token in sorted(by_line[line_no]):
            occurrences.append(Occurrence(line=line_no, token=token))

    unmatched = Counter({line: count for line, count in remaining.items() if count > 0})
    return occurrences, unmatched
