#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Evaluate the subset of GitHub Actions expressions that the workflows use for triggers.

Covers literals, property paths, `!`, `&&`, `||`, comparisons, parentheses,
`contains` and `format`, with GitHub's loose equality and truthiness.
"""

from __future__ import annotations

import json
import math
import re

TOKEN = re.compile(
    r"\s*(?:(?P<num>\d+(?:\.\d+)?)|(?P<str>'(?:[^']|'')*')|(?P<op>&&|\|\||==|!=|<=|>=|[!()<>.,\[\]])"
    r"|(?P<name>[A-Za-z_][A-Za-z0-9_-]*))"
)
COMPARISONS = ("==", "!=", "<", ">", "<=", ">=")


def tokenize(text: str) -> list[tuple[str, str]]:
    tokens, pos, text = [], 0, text.strip()
    while pos < len(text):
        match = TOKEN.match(text, pos)
        if not match or match.end() == pos:
            raise ValueError(f"cannot read expression at {text[pos : pos + 20]!r}")
        kind = match.lastgroup
        tokens.append((kind, match.group(kind)))
        pos = match.end()
    return tokens


def truthy(value) -> bool:
    if isinstance(value, float) and math.isnan(value):
        return False
    return value not in (None, False, 0, "")


def to_number(value) -> float:
    if value is None:
        return 0.0
    if isinstance(value, bool):
        return float(value)
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip()) if value.strip() else 0.0
        except ValueError:
            return math.nan
    return math.nan


def loose_equal(left, right) -> bool:
    if isinstance(left, str) and isinstance(right, str):
        return left.casefold() == right.casefold()
    if isinstance(left, (dict, list)) or isinstance(right, (dict, list)):
        return left is right
    return to_number(left) == to_number(right)


def compare(op: str, left, right) -> bool:
    if op == "==":
        return loose_equal(left, right)
    if op == "!=":
        return not loose_equal(left, right)
    a, b = to_number(left), to_number(right)
    return {"<": a < b, ">": a > b, "<=": a <= b, ">=": a >= b}[op]


def contains(search, item) -> bool:
    if isinstance(search, list):
        return any(loose_equal(element, item) for element in search)
    text = "" if search is None else str(search)
    return str(item).casefold() in text.casefold()


def format_text(template: str, *args) -> str:
    return re.sub(r"\{(\d+)\}", lambda m: "" if args[int(m.group(1))] is None else str(args[int(m.group(1))]), template)


FUNCTIONS = {"contains": contains, "format": format_text, "fromJSON": json.loads}


class Parser:
    def __init__(self, text: str, context: dict):
        self.tokens = tokenize(text)
        self.pos = 0
        self.context = context

    def peek(self) -> str | None:
        return self.tokens[self.pos][1] if self.pos < len(self.tokens) else None

    def take(self, expected: str | None = None) -> tuple[str, str]:
        token = self.tokens[self.pos]
        if expected is not None and token[1] != expected:
            raise ValueError(f"expected {expected!r}, found {token[1]!r}")
        self.pos += 1
        return token

    def parse(self):
        value = self.parse_or()
        if self.pos != len(self.tokens):
            raise ValueError(f"unexpected {self.peek()!r}")
        return value

    def parse_or(self):
        value = self.parse_and()
        while self.peek() == "||":
            self.take()
            right = self.parse_and()
            value = value if truthy(value) else right
        return value

    def parse_and(self):
        value = self.parse_unary()
        while self.peek() == "&&":
            self.take()
            right = self.parse_unary()
            value = right if truthy(value) else value
        return value

    def parse_unary(self):
        if self.peek() == "!":
            self.take()
            return not truthy(self.parse_unary())
        value = self.parse_primary()
        if self.peek() in COMPARISONS:
            op = self.take()[1]
            return compare(op, value, self.parse_primary())
        return value

    def parse_primary(self):
        kind, text = self.take()
        if text == "(":
            value = self.parse_or()
            self.take(")")
            return value
        if kind == "num":
            return float(text)
        if kind == "str":
            return text[1:-1].replace("''", "'")
        if text in ("true", "false", "null"):
            return {"true": True, "false": False, "null": None}[text]
        if text in FUNCTIONS and self.peek() == "(":
            return FUNCTIONS[text](*self.parse_arguments())
        return self.parse_path(self.context.get(text))

    def parse_arguments(self) -> list:
        self.take("(")
        args = [] if self.peek() == ")" else [self.parse_or()]
        while self.peek() == ",":
            self.take()
            args.append(self.parse_or())
        self.take(")")
        return args

    def parse_path(self, value):
        while self.peek() in (".", "["):
            if self.take()[1] == ".":
                value = member(value, self.take()[1])
            else:
                value = member(value, self.parse_or())
                self.take("]")
        return value


def member(value, key):
    if isinstance(value, dict):
        return value.get(key)
    if isinstance(value, list) and isinstance(key, (int, float)) and 0 <= int(key) < len(value):
        return value[int(key)]
    return None


def evaluate(expression: str, context: dict):
    """Evaluate `expression`, with or without its `${{ }}` wrapper, in `context`."""
    text = expression.strip()
    if text.startswith("${{") and text.endswith("}}"):
        text = text[3:-2]
    return Parser(text, context).parse()
