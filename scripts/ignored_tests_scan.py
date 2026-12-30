#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Finds the `#[ignore]` attributes of Rust source and their reasons (#1557).

Split out of scripts/check_ignored_tests.py, which judges the reasons.
Attributes are found after comments and string literals are blanked out, so
`#[ignore]` written in either does not count, and one after `#[test]` on the
same line does. An issue is a reason's `#N`, or a link to an issue or PR of
the checked repository.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

DEFAULT_REPOSITORY = "fraktor-io/fraktor-rs"
ATTRIBUTE = re.compile(r"#\[\s*(?:r#)?(ignore|cfg_attr)\b")
STRING = r'(?:"((?:[^"\\]|\\.)*)"|r(#*)"(.*?)"\2)'
STRING_LITERAL = re.compile(STRING, re.DOTALL)
ATTRIBUTE_NAME = re.compile(r"\s*(?:r#)?([A-Za-z_][\w:]*)")
ESCAPE = re.compile(r"\\(?:x([0-9a-fA-F]{2})|u\{([0-9a-fA-F_]{1,8})\}|\n\s*|(.))", re.DOTALL)
SIMPLE_ESCAPES = {"n": "\n", "t": "\t", "r": "\r", "0": "\0", "\\": "\\", "'": "'", '"': '"'}
RAW_STRING_START = re.compile(r"(?<![\w])[bc]?r(#*)\"")
CHAR_LITERAL = re.compile(r"'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]{1,6}\}|.)|[^\\'\n])'")
# Where a comment or literal can start, and the ends and starts of a nested block comment.
LEX_START = re.compile(r"""//|/\*|[bc]?r\#*"|["']""")
BLOCK_COMMENT_MARKER = re.compile(r"/\*|\*/")
NOT_NEWLINE = re.compile(r"[^\n]")
LOCAL_REF = re.compile(r"(?<![\w/&])#(\d+)\b")
URL_REF = re.compile(r"(?i:github\.com)/([\w.-]+/[\w.-]+)/(?:issues|pull)/(\d+)\b")


@dataclass(frozen=True)
class Ignore:
    path: str
    line: int
    reason: str | None
    # Whether a `cfg_attr` applies the ignore, so only some builds skip the test.
    conditional: bool = False

    def key(self) -> tuple[str | None, bool]:
        """What makes two ignores of a file the same ignore, wherever they stand."""
        return self.reason, self.conditional

    def issues(self, repository: str = DEFAULT_REPOSITORY) -> tuple[int, ...]:
        if not self.reason:
            return ()
        numbers = {int(match[1]) for match in LOCAL_REF.finditer(self.reason)}
        numbers |= {int(match[2]) for match in URL_REF.finditer(self.reason) if match[1].lower() == repository.lower()}
        return tuple(sorted(numbers))


def mask(text: str, strings: bool = True) -> str:
    """Blank out comments, and string and char literals unless `strings` is false, keeping every offset and newline."""
    out = list(text)

    def blank(start: int, end: int) -> None:
        out[start:end] = NOT_NEWLINE.sub(" ", text[start:end])

    index, size = 0, len(text)
    while index < size:
        literal = False
        if text.startswith("//", index):
            end = text.find("\n", index)
            end = size if end < 0 else end
        elif text.startswith("/*", index):
            depth, end = 0, size
            for marker in BLOCK_COMMENT_MARKER.finditer(text, index):
                depth += 1 if marker[0] == "/*" else -1
                if depth == 0:
                    end = marker.end()
                    break
        elif raw := RAW_STRING_START.match(text, index):
            close = text.find('"' + raw[1], raw.end())
            end = size if close < 0 else close + 1 + len(raw[1])
            literal = True
        elif text[index] == '"':
            end = index + 1
            while end < size and text[end] != '"':
                end += 2 if text[end] == "\\" else 1
            end = min(end + 1, size)
            literal = True
        elif text[index] == "'" and (char := CHAR_LITERAL.match(text, index)):
            end = char.end()
            literal = True
        else:
            following = LEX_START.search(text, index + 1)
            index = following.start() if following else size
            continue
        if strings or not literal:
            blank(index, end)
        index = end
    return "".join(out)


def matching_paren(masked: str, start: int) -> int | None:
    depth = 0
    for index in range(start, len(masked)):
        if masked[index] == "(":
            depth += 1
        elif masked[index] == ")":
            depth -= 1
            if depth == 0:
                return index
    return None


def skip_space(bare: str, position: int) -> int:
    while position < len(bare) and bare[position].isspace():
        position += 1
    return position


def unescape(body: str) -> str:
    def replace(match: re.Match) -> str:
        if match[1]:
            return chr(int(match[1], 16))
        if match[2]:
            return chr(int(match[2].replace("_", ""), 16))
        if match[3] is None:
            return ""
        return SIMPLE_ESCAPES.get(match[3], match[0])

    return ESCAPE.sub(replace, body)


def reason_at(text: str, bare: str, position: int) -> str | None:
    """The reason after `ignore` at `position`: `= "..."`, with comments around `=` skipped and escapes decoded."""
    position = skip_space(bare, position)
    if bare[position : position + 1] != "=":
        return None
    match = STRING_LITERAL.match(text, skip_space(bare, position + 1))
    if match is None:
        return None
    return unescape(match[1]) if match[1] is not None else match[3]


def items(masked: str, start: int, end: int) -> list[int]:
    """The start offsets of the comma-separated items of `masked[start:end]`."""
    starts, depth = [start], 0
    for index in range(start, end):
        if masked[index] in "([{":
            depth += 1
        elif masked[index] in ")]}":
            depth -= 1
        elif masked[index] == "," and depth == 0:
            starts.append(index + 1)
    return starts


def cfg_attr_reasons(text: str, masked: str, bare: str, opening: int) -> list[str | None]:
    """The reasons of the `ignore` attributes a `cfg_attr(predicate, attr, ...)` applies, nested ones too."""
    closing = matching_paren(masked, opening)
    if closing is None:
        return []
    reasons = []
    for start in items(masked, opening + 1, closing)[1:]:
        name = ATTRIBUTE_NAME.match(masked, start)
        if name is None:
            continue
        if name[1] == "ignore":
            reasons.append(reason_at(text, bare, name.end()))
        elif name[1] == "cfg_attr":
            inner = skip_space(masked, name.end())
            if masked[inner : inner + 1] == "(":
                reasons += cfg_attr_reasons(text, masked, bare, inner)
    return reasons


def scan_text(path: str, text: str) -> list[Ignore]:
    masked, bare = mask(text), mask(text, strings=False)
    found = []
    for attribute in ATTRIBUTE.finditer(masked):
        line = text.count("\n", 0, attribute.start()) + 1
        if attribute[1] == "ignore":
            found.append(Ignore(path, line, reason_at(text, bare, attribute.end())))
            continue
        opening = skip_space(masked, attribute.end())
        if masked[opening : opening + 1] == "(":
            found += [
                Ignore(path, line, reason, conditional=True) for reason in cfg_attr_reasons(text, masked, bare, opening)
            ]
    return found
