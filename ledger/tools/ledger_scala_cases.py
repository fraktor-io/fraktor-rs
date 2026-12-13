#!/usr/bin/env python3
"""Scala original case parsing for the ledger checks (issue #225, #1846).

Reads the ``"heading" must { ... }`` and ``"case" in { ... }`` grammar the
ledger covers. A file this parser cannot account for in full is unreadable:
read_scala_cases returns no case set and names the first construct it could
not read, so the caller reports the file instead of comparing a partial or
empty case set (#1846: a file whose every case is ``s"..." in new Setup {``
used to pass as zero cases).
"""

import re
from pathlib import Path
from typing import NamedTuple

_SCALA_CASE = re.compile(r'^\s*(?:it\s+should\s+)?"([^"]*)"(?:\s+taggedAs\b[^{]*?)?\s+in\s*\{')
_SCALA_HEADING = re.compile(r'^\s*"([^"]*)"\s+must\s*\{')
_SCALA_RESIDUAL = re.compile(r"\b(?:in|must)\s*\{")
# A string literal followed by a case or heading keyword, after the strings are blanked:
# `"..." in <anything>`, and `"..." must|should|when|can {`. Any prefix (`s"`, `it should "`)
# and any body (`in new Setup {`, `in pending`) is a declaration this finds.
_SCALA_DECLARATION = re.compile(r'"\s+(?:taggedAs\b[^{]*?\s+)?(?:in\b|(?:must|should|when|can)\s*\{)')


def _strip_scala_line(line, in_block):
    out = []
    i = 0
    in_string = False
    while i < len(line):
        if in_block:
            end = line.find("*/", i)
            if end < 0:
                return "".join(out), True
            i = end + 2
            in_block = False
            continue
        ch = line[i]
        if in_string:
            out.append(ch)
            if ch == "\\" and i + 1 < len(line):
                out.append(line[i + 1])
                i += 2
                continue
            if ch == '"':
                in_string = False
            i += 1
            continue
        if ch == '"':
            in_string = True
            out.append(ch)
            i += 1
            continue
        if ch == "/" and i + 1 < len(line) and line[i + 1] == "*":
            in_block = True
            i += 2
            continue
        if ch == "/" and i + 1 < len(line) and line[i + 1] == "/":
            break
        out.append(ch)
        i += 1
    return "".join(out), in_block


def _blank_scala_strings(text):
    out = []
    in_string = False
    i = 0
    while i < len(text):
        ch = text[i]
        if in_string:
            if ch == "\\":
                i += 2
                continue
            if ch == '"':
                in_string = False
                out.append('"')
            i += 1
            continue
        if ch == '"':
            in_string = True
            out.append('"')
            i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


_CHAR_LITERAL = re.compile(r"'(?:\\.|[^'\\\n])'")
_AFTER_TRIPLE = re.compile(r"(?:taggedAs\b|in\b|(?:must|should|when|can)\s*\{)")


def _skip_blank_and_comments(text, i):
    """The index of the first character at or after i that is neither white space nor in a comment."""
    while i < len(text):
        if text[i].isspace():
            i += 1
        elif text.startswith("//", i):
            end = text.find("\n", i)
            i = len(text) if end < 0 else end
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            i = len(text) if end < 0 else end + 2
        else:
            break
    return i


def _open_interpolation(text, start, end):
    """Whether an interpolated expression `${` opened in text[start:end] is still open at end
    (`$$` is a literal `$`).

    Then the `\"\"\"` at end is a string inside the expression, not the close of the outer
    string. Braces inside the expression's own string and character literals are not counted.
    """
    i = start
    while True:
        i = text.find("$", i, end)
        if i < 0:
            return False
        if text.startswith("$$", i):
            i += 2
            continue
        if not text.startswith("${", i):
            i += 1
            continue
        depth, j = 0, i + 1
        while j < end:
            if text[j] == '"':
                j = _plain_string_end(text, j, end)
                continue
            char = _CHAR_LITERAL.match(text, j, end)
            if char:
                j = char.end()
                continue
            depth += {"{": 1, "}": -1}.get(text[j], 0)
            j += 1
            if depth == 0:
                break
        if depth > 0:
            return True
        i = j


def _plain_string_end(text, i, end):
    """The index just past the plain string literal that opens at text[i] (bounded by end)."""
    j = i + 1
    while j < end and text[j] not in '"\n':
        j += 2 if text[j] == "\\" else 1
    return min(j + 1, end)


def _blank_triple_quoted(text):
    """Replace each triple-quoted string by an empty one, keeping its line breaks.

    One pass tells comments, character literals, plain strings and triple-quoted
    strings apart, so a triple quote inside a comment or a plain string is not a
    delimiter. Returns (text, None), or (text, reason) when a triple-quoted string is
    not closed or a case or heading keyword follows it, comments between them
    included (the parser does not read such a name).
    """
    out = []
    i = 0
    while i < len(text):
        if text.startswith("//", i):
            end = text.find("\n", i)
            end = len(text) if end < 0 else end
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            end = len(text) if end < 0 else end + 2
        elif text.startswith('"""', i):
            close = text.find('"""', i + 3)
            if close < 0:
                return text, f"line {text.count(chr(10), 0, i) + 1}: a triple-quoted string that is not closed"
            while text.startswith('"', close + 3):
                close += 1
            interpolated = i > 0 and (text[i - 1].isalnum() or text[i - 1] in "_$")
            if interpolated and _open_interpolation(text, i + 3, close):
                return text, (
                    f"line {text.count(chr(10), 0, i) + 1}: a triple-quoted string inside an interpolated expression"
                )
            if _AFTER_TRIPLE.match(text, _skip_blank_and_comments(text, close + 3)):
                return text, (
                    f"line {text.count(chr(10), 0, i) + 1}: a case or heading named by a triple-quoted string"
                )
            out.append('""' + "\n" * text.count("\n", i, close))
            i = close + 3
            continue
        elif text[i] == '"':
            end = _plain_string_end(text, i, len(text))
        elif char := _CHAR_LITERAL.match(text, i):
            end = char.end()
        else:
            end = i + 1
        out.append(text[i:end])
        i = end
    return "".join(out), None


class ScalaCases(NamedTuple):
    """The cases of a Scala original, or why the file cannot be read.

    cases is a set of (heading, name) when unreadable is None, else None.
    """

    cases: set | None
    unreadable: str | None


def _unreadable(reason):
    return ScalaCases(None, reason)


def read_scala_cases(path, *, require_heading=False):
    """Return the ScalaCases of a Scala original.

    heading is "<text> must" inside a `"text" must {` block and None for
    heading-less cases. The file is unreadable when any declaration uses a
    grammar this parser does not cover (triple-quoted or interpolated strings,
    a heading other than ``must``, a case body other than ``in {``, several
    declarations on one line, helpers with ``in {``, duplicate cases, ...),
    when no case is declared at all (the cases are inherited or generated), and
    with ``require_heading`` when a case lies outside a heading block.
    """
    if Path(path).suffix != ".scala":
        return _unreadable("not a Scala file")
    try:
        text = Path(path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        return _unreadable(f"the file cannot be read: {error}")
    text, triple_unreadable = _blank_triple_quoted(text)
    if triple_unreadable is not None:
        return _unreadable(triple_unreadable)
    found = []
    depth = 0
    stack = []  # (heading, parent_depth)
    in_block = False
    for number, raw in enumerate(text.splitlines(), start=1):
        line, in_block = _strip_scala_line(raw, in_block)
        stripped = line.strip()
        blanked = _blank_scala_strings(line)
        rest = blanked.strip()
        work = stripped
        while rest.startswith("}"):
            depth -= 1
            while stack and depth <= stack[-1][1]:
                stack.pop()
            rest = rest[1:].lstrip()
            work = work[1:].lstrip() if work.startswith("}") else work
        heading_match = _SCALA_HEADING.match(work)
        case_match = _SCALA_CASE.match(work)
        matched = heading_match or case_match
        declarations = len(_SCALA_DECLARATION.findall(rest))
        if declarations > (1 if matched else 0):
            return _unreadable(f"line {number}: a declaration this parser does not read: {raw.strip()}")
        if not matched and (work.startswith('"') or re.match(r"it\s+should\s+\"", work)):
            return _unreadable(f"line {number}: a declaration this parser does not read: {raw.strip()}")
        residual = rest[matched.end() :] if matched else rest
        if _SCALA_RESIDUAL.search(residual):
            return _unreadable(f"line {number}: a declaration this parser does not read: {raw.strip()}")
        if heading_match:
            if stack:
                return _unreadable(f"line {number}: a nested heading")
            stack.append((f"{heading_match.group(1)} must", depth))
        elif case_match:
            heading = stack[-1][0] if stack else None
            if heading is None and require_heading:
                return _unreadable(f"line {number}: a case outside a heading block")
            found.append((heading, case_match.group(1)))
        depth += rest.count("{") - rest.count("}")
        while stack and depth <= stack[-1][1]:
            stack.pop()
    if len(set(found)) != len(found):
        return _unreadable("a case declared twice")
    return _counted(found)


def _counted(found):
    """The cases read from a file. A file that declares none is unreadable: its cases are
    inherited (a TCK verification), generated, or it is not a Spec at all."""
    if not found:
        return _unreadable("no case is declared in the file (inherited or generated cases are not counted)")
    return ScalaCases(set(found), None)
