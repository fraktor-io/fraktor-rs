# SPDX-License-Identifier: Apache-2.0
"""Finds where a package's Rust sources define the execution host symbols
(#999), for scripts/check_execution_host_definers.py.

Every `.rs` file under the package's directory is read, whether a target
compiles it or not; the modules are not resolved. A file under `tests/`,
`benches/` or `examples/` is test code. Elsewhere, only a `cfg` in the file
itself that holds only in tests makes an item, an inline module or the
whole file (`#![cfg(test)]`) test code. The sources are read as tokens, not
compiled: comments and string contents never count, and the body of a
`macro_rules!` never counts."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

# Any name of the two symbols counts, under the port's ABI tag, a former one,
# or a crate version, as the names had before #3295.
PREFIXES = ("__fraktor_actor_port_execution_host_", "__fraktor_actor_port_context_id_")

MACRO = "define_execution_host"

OPEN = {"(": ")", "[": "]", "{": "}"}

SPACE_CHARACTERS = r"\s\u200e\u200f\ufeff"
# Keep Unicode identifiers together without depending on a Unicode version.
NON_ASCII_IDENTIFIER_CHAR = rf"[^\x00-\x7f{SPACE_CHARACTERS}]"
IDENTIFIER = rf"(?:[A-Za-z_]|{NON_ASCII_IDENTIFIER_CHAR})(?:[A-Za-z0-9_]|{NON_ASCII_IDENTIFIER_CHAR})*"

TOKEN = re.compile(
    rf"""(?P<space>[{SPACE_CHARACTERS}]+)
    |(?P<line>//[^\n]*)
    |(?P<raw>[bc]?r(?P<hashes>\#*)"(?:.|\n)*?"(?P=hashes))
    |(?P<str>[bc]?"(?:\\.|[^"\\])*")
    |(?P<char>b?'(?:\\(?:x[0-9a-fA-F]{{2}}|u\{{[0-9a-fA-F]+\}}|.)|[^\\'\n])')
    |(?P<lifetime>'{IDENTIFIER})
    |(?P<ident>(?:r\#)?{IDENTIFIER})
    |(?P<num>[0-9][A-Za-z0-9_.]*)
    |(?P<punct>->|.)""",
    re.VERBOSE | re.DOTALL,
)

STRING_ESCAPE = re.compile(r"\\(?:x([0-7][0-9a-fA-F])|u\{((?:[0-9a-fA-F]_*){1,6})\}|(\n[ \t\n\r]*)|(.))", re.DOTALL)

SIMPLE_ESCAPES = {"0": "\0", "n": "\n", "r": "\r", "t": "\t", "\\": "\\", '"': '"', "'": "'"}


@dataclass(frozen=True)
class Token:
    kind: str
    text: str
    line: int


def tokens_of(text: str) -> list[Token]:
    """The tokens of Rust source, without comments, whitespace and lifetimes."""
    found, at, line = [], 0, 1
    while at < len(text):
        if text.startswith("/*", at):
            depth, end = 0, at
            while end < len(text):
                if text.startswith("/*", end):
                    depth, end = depth + 1, end + 2
                elif text.startswith("*/", end):
                    depth, end = depth - 1, end + 2
                    if depth == 0:
                        break
                else:
                    end += 1
        else:
            match = TOKEN.match(text, at)
            kind = match.lastgroup if match.lastgroup != "hashes" else "raw"
            end = match.end()
            if kind in ("raw", "str"):
                found.append(Token("str", match.group(), line))
            elif kind in ("ident", "num", "punct"):
                found.append(Token(kind, match.group(), line))
        line += text.count("\n", at, end)
        at = end
    return found


def decode_escape(match: re.Match[str]) -> str:
    ascii_hex, unicode_hex, continuation, simple = match.groups()
    if ascii_hex is not None:
        return chr(int(ascii_hex, 16))
    if unicode_hex is not None:
        codepoint = int(unicode_hex.replace("_", ""), 16)
        if codepoint <= 0x10FFFF and not 0xD800 <= codepoint <= 0xDFFF:
            return chr(codepoint)
        return match[0]
    if continuation is not None:
        return ""
    return SIMPLE_ESCAPES.get(simple, match[0])


def string_value(text: str) -> str:
    """The value of a Rust string literal."""
    body = text.lstrip("bc")
    if body.startswith("r"):
        hashes = len(body) - len(body[1:].lstrip("#")) - 1
        return body[2 + hashes : len(body) - 1 - hashes]
    return STRING_ESCAPE.sub(decode_escape, body[1:-1])


def matching(tokens: list[Token]) -> dict[int, int]:
    """The index of the closing delimiter of each opening one."""
    pairs, stack = {}, []
    for index, token in enumerate(tokens):
        if token.kind != "punct":
            continue
        if token.text in OPEN:
            stack.append(index)
        elif token.text in OPEN.values() and stack:
            pairs[stack.pop()] = index
    return pairs


def implies_test(tokens: list[Token]) -> bool:
    """Whether a cfg predicate's tokens hold only when `test` does."""

    def parse(at: int) -> tuple[bool, int]:
        name = tokens[at].text
        if at + 1 < len(tokens) and tokens[at + 1].text == "(":
            values, at = [], at + 2
            while tokens[at].text != ")":
                value, at = parse(at)
                values.append(value)
                at += tokens[at].text == ","
            if name == "all":
                return any(values), at + 1
            if name == "any":
                return bool(values) and all(values), at + 1
            return False, at + 1
        at += 1
        if at < len(tokens) and tokens[at].text == "=":
            return False, at + 2
        return name == "test", at

    try:
        return parse(0)[0] if tokens else False
    except IndexError:
        return False


def cfg_implies_test(tokens: list[Token]) -> bool:
    """Whether an attribute's tokens, between the brackets, are a `cfg` that
    holds only in tests."""
    return len(tokens) > 2 and tokens[0].text == "cfg" and tokens[1].text == "(" and implies_test(tokens[2:-1])


def defines_at(tokens: list[Token], at: int, pairs: dict[int, int]) -> bool:
    """Whether the token at `at` begins a definition of the host symbols."""
    token = tokens[at]
    following = tokens[at + 1] if at + 1 < len(tokens) else None
    if token.text == MACRO and following is not None and following.text == "!":
        return True
    if token.text == "export_name" and at + 2 < len(tokens) and tokens[at + 2].kind == "str":
        return tokens[at + 1].text == "=" and string_value(tokens[at + 2].text).startswith(PREFIXES)
    if token.text == "fn" and following is not None and following.text.startswith(PREFIXES):
        step = item_header_end(tokens, at, len(tokens), pairs)
        return step < len(tokens) and tokens[step].text == "{"
    return False


def linked_names(text: str) -> list[tuple[str, str]]:
    """The attribute and the value of each `link_name` and `export_name` of a
    host symbol, in macro bodies too."""
    tokens, found = tokens_of(text), []
    for at in range(len(tokens) - 2):
        if tokens[at].text in ("link_name", "export_name") and tokens[at + 1].text == "=":
            name = string_value(tokens[at + 2].text) if tokens[at + 2].kind == "str" else ""
            if name.startswith(PREFIXES):
                found.append((tokens[at].text, name))
    return found


def item_header_end(tokens: list[Token], at: int, end: int, pairs: dict[int, int]) -> int:
    """The opening brace of the body, the terminating semicolon, or `end`."""
    in_function, angles = False, 0
    while at < end:
        text = tokens[at].text
        if text == ";":
            return at
        if text == "{" and not angles:
            macro_brace = in_function and tokens[at - 1].text == "!" and tokens[at - 2].kind == "ident"
            if not macro_brace:
                return at
        if text == "fn" and at + 1 < end and tokens[at + 1].kind == "ident":
            in_function = True
        elif in_function and text == "<":
            angles += 1
        elif text == ">" and angles:
            angles -= 1
        at = pairs.get(at, at) + 1
    return end


def item_end(tokens: list[Token], at: int, end: int, pairs: dict[int, int]) -> int:
    """The index after the item that starts at `at`."""
    last = item_header_end(tokens, at, end, pairs)
    if last == end:
        return end
    if tokens[last].text == "{":
        return pairs.get(last, end - 1) + 1
    return last + 1


class SourceFile:
    """One file's definitions, each with whether only tests compile it."""

    def __init__(self, text: str, test: bool) -> None:
        self.tokens = tokens_of(text)
        self.pairs = matching(self.tokens)
        self.definitions: list[tuple[int, bool]] = []
        self.items(0, len(self.tokens), test)

    def items(self, at: int, end: int, test: bool) -> None:
        tokens, pending, lines = self.tokens, False, []
        while at < end:
            if tokens[at].text == "#":
                inner = at + 1 < end and tokens[at + 1].text == "!"
                bracket = at + 1 + inner
                close = self.pairs.get(bracket, bracket)
                gated = cfg_implies_test(tokens[bracket + 1 : close])
                found = [
                    tokens[step].line for step in range(bracket + 1, close) if defines_at(tokens, step, self.pairs)
                ]
                if inner:
                    test = test or gated
                    self.definitions += [(line, test) for line in found]
                else:
                    pending, lines = pending or gated, lines + found
                at = close + 1
                continue
            last = item_end(tokens, at, end, self.pairs)
            self.definitions += [(line, test or pending) for line in lines]
            self.item(at, last, test or pending)
            pending, lines, at = False, [], last

    def item(self, at: int, end: int, test: bool) -> None:
        tokens = self.tokens
        step = at
        while step < end:
            if tokens[step].text == "macro_rules" and step + 3 < end:
                step = self.pairs.get(step + 3, step + 3) + 1
                continue
            if tokens[step].text == "{" and step in self.pairs:
                # The items and statements of a body or an inline module keep
                # their own cfgs.
                self.items(step + 1, self.pairs[step], test)
                step = self.pairs[step] + 1
                continue
            if defines_at(tokens, step, self.pairs):
                self.definitions.append((tokens[step].line, test))
            step += 1


TEST_FOLDERS = ("tests", "benches", "examples")


def rust_files(directory: Path) -> list[Path]:
    """The `.rs` files of the package: under its directory, outside `target/`
    and outside any directory that holds a package of its own."""
    found = []
    for path in sorted(directory.rglob("*.rs")):
        between = path.relative_to(directory).parents
        folders = [directory / parent for parent in between if parent != Path(".")]
        if "target" in path.relative_to(directory).parts or any((folder / "Cargo.toml").exists() for folder in folders):
            continue
        found.append(path)
    return found


def definitions_in_package(directory: Path) -> tuple[list[str], list[str]]:
    """Where the package's sources define the host symbols outside test code,
    and where in test code, as `path:line` relative to the package."""
    product, test_only = [], []
    for path in rust_files(directory):
        relative = path.relative_to(directory)
        source = SourceFile(path.read_text(encoding="utf-8"), relative.parts[0] in TEST_FOLDERS)
        for line, only_in_tests in source.definitions:
            (test_only if only_in_tests else product).append(f"{relative.as_posix()}:{line}")
    return sorted(set(product)), sorted(set(test_only))
