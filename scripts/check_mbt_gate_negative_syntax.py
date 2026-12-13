# SPDX-License-Identifier: Apache-2.0
"""Read Rust token groups, bindings, and functions used by the negative replay gate."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass

from bug_pr_mbt_routes import CLOSERS, OPENERS, closing_index, rust_identifier

RustPath = tuple[str, ...]
ASSERT_ARGUMENTS = {"assert": 1, "assert_eq": 2, "assert_ne": 2, "assert_matches": 2}


def generic_end(tokens: list[str], start: int) -> int | None:
    """Find the end of an angle-delimited Rust type list."""
    depth = 1
    cursor = start + 1
    while cursor < len(tokens):
        token = tokens[cursor]
        if token in OPENERS:
            end = closing_index(tokens, cursor)
            if end is None:
                return None
            cursor = end
        elif token == "<":
            depth += 1
        elif token == ">" and tokens[cursor - 1] != "-":
            depth -= 1
            if depth == 0:
                return cursor
        cursor += 1
    return None


def closure_parameters_end(tokens: list[str], opening: int) -> int | None:
    if opening and tokens[opening - 1] not in {"(", "{", "[", ",", "=", ">", ";", "move", "return", "async"}:
        return None
    end = next_symbol(tokens, opening + 1, {"|", ";", "=", *CLOSERS}, types=True)
    return end if tokens[end : end + 1] == ["|"] else None


def next_symbol(tokens: list[str], start: int, symbols: set[str], *, types: bool = False) -> int:
    """Find a delimiter outside groups and generic arguments."""
    while start < len(tokens) and tokens[start] not in symbols:
        token = tokens[start]
        end = closing_index(tokens, start) if token in OPENERS else None
        if token == "<":
            angle_end = generic_end(tokens, start)
            if angle_end is not None and (
                types
                or tokens[max(0, start - 2) : start] == [":", ":"]
                or tokens[angle_end + 1 : angle_end + 3] == [":", ":"]
            ):
                end = angle_end
        elif token == "|":
            end = closure_parameters_end(tokens, start)
        start = (end if end is not None else start) + 1
    return start


def argument_spans(body: list[str], start: int, stop: int, *, types: bool = False) -> Iterator[range]:
    while start < stop:
        end = min(next_symbol(body, start, {",", *CLOSERS}, types=types), stop)
        yield range(start, end)
        start = end + 1


def ungroup(body: list[str], span: range) -> range:
    """Remove grouping parentheses while preserving tuple parentheses."""
    start, end = span.start, span.stop
    while body[start : start + 1] == ["("] and closing_index(body, start) == end - 1:
        inner = range(start + 1, end - 1)
        if not inner or next_symbol(body, inner.start, {",", ")"}) != inner.stop:
            break
        start, end = inner.start, inner.stop
    return range(start, end)


def assertion_operands(body: list[str]) -> Iterator[tuple[str, range, list[range]]]:
    for index, token in enumerate(body):
        macro = token.removeprefix("debug_")
        arguments = ASSERT_ARGUMENTS.get(macro)
        if not arguments or index + 2 >= len(body) or body[index + 1] != "!" or body[index + 2] not in OPENERS:
            continue
        if (end := closing_index(body, index + 2)) is not None:
            operands = argument_spans(body, index + 3, end)
            yield macro, range(index + 3, end), [operand for _, operand in zip(range(arguments), operands)]


def type_annotation(tokens: list[str]) -> int:
    index = 0
    while (index := next_symbol(tokens, index, {":"})) < len(tokens):
        if tokens[index : index + 2] != [":", ":"]:
            break
        index += 2
    return index


def pattern_names(pattern: list[str]) -> tuple[str, ...]:
    """Extract bindings from an identifier, tuple, or struct pattern."""
    if not pattern:
        return ()
    if pattern[0] in {"&", "ref", "mut"}:
        return pattern_names(pattern[1:])
    name = rust_identifier(pattern[0])
    if len(pattern) == 1 and name.isidentifier() and name != "_":
        return (name,)
    opening = next_symbol(pattern, 0, set(OPENERS))
    if opening == len(pattern) or closing_index(pattern, opening) != len(pattern) - 1:
        return ()
    names = []
    for field in argument_spans(pattern, opening + 1, len(pattern) - 1):
        member = pattern[field.start : field.stop]
        if pattern[opening] == "{" and (colon := type_annotation(member)) < len(member):
            member = member[colon + 1 :]
        names.extend(pattern_names(member))
    return tuple(names)


def error_pattern_names(pattern: list[str]) -> tuple[str, ...]:
    span = ungroup(pattern, range(len(pattern)))
    pattern = pattern[span.start : span.stop]
    opening = next_symbol(pattern, 0, {"("})
    if opening and pattern[opening - 1] == "Err" and closing_index(pattern, opening) == len(pattern) - 1:
        return pattern_names(pattern[opening + 1 : -1])
    return ()


def call_name_index(body: list[str], opening: int) -> int:
    """Find the name before the argument list, skipping an optional turbofish."""
    before = index = opening - 1
    if index >= 0 and body[index] == ">":
        depth = 1
        while index > 0 and depth:
            index -= 1
            depth += (body[index] == ">" and body[index - 1] != "-") - (body[index] == "<")
        if index >= 3 and body[index - 2 : index] == [":", ":"]:
            return index - 3
    return before


def call_path(body: list[str], index: int) -> RustPath:
    path = [rust_identifier(body[index])]
    while index >= 3 and body[index - 2 : index] == [":", ":"] and rust_identifier(body[index - 3]).isidentifier():
        index -= 3
        path.append(rust_identifier(body[index]))
    return tuple(reversed(path))


@dataclass(frozen=True)
class Binding:
    names: tuple[str, ...]
    value_end: int | None
    error_pattern: bool = False
    reassign: bool = False


def let_binding(body: list[str], start: int) -> tuple[int, Binding] | None:
    separator = next_symbol(body, start + 1, {"=", ";", "}"}, types=True)
    declaration = body[start + 1 : separator]
    pattern = declaration[: type_annotation(declaration)]
    error_names = error_pattern_names(pattern)
    names = error_names or pattern_names(pattern)
    if not names or separator == len(body):
        return None
    if body[separator] != "=":
        return separator, Binding(names, None)
    condition = start > 0 and body[start - 1] in {"if", "while"}
    delimiters = {"{", "}"} if condition else {";", "}"}
    if error_names and not condition:
        delimiters.add("else")
    value_end = next_symbol(body, separator + 1, delimiters)
    bind_at = value_end
    if body[value_end : value_end + 1] == ["else"]:
        bind_at = next_symbol(body, value_end + 1, {";", "}"})
    return bind_at, Binding(names, value_end, bool(error_names))


def reassignment(body: list[str], index: int) -> tuple[int, Binding] | None:
    name = rust_identifier(body[index])
    if not name.isidentifier() or (index and body[index - 1] not in {"{", ";", "}"}):
        return None
    if body[index + 1 : index + 2] != ["="] or body[index + 2 : index + 3] in (["="], [">"]):
        return None
    end = next_symbol(body, index + 2, {";", "}"})
    return end, Binding((name,), end, reassign=True)


def match_arms(body: list[str], opening: int) -> Iterator[tuple[int, int, tuple[str, ...]]]:
    """Yield error bindings and the span of each guard and arm."""
    current = opening + 1
    while current < len(body) and body[current] != "}":
        arrow = current
        while (arrow := next_symbol(body, arrow, {"=", "}"})) < len(body):
            if body[arrow] == "}":
                return
            if body[arrow + 1 : arrow + 2] == [">"]:
                break
            arrow += 1
        if arrow == len(body):
            return
        guard = next_symbol(body, current, {"if", "="})
        end = next_symbol(body, arrow + 2, {",", "}"})
        if body[arrow + 2 : arrow + 3] == ["{"]:
            close = closing_index(body, arrow + 2)
            if close is not None:
                end = close + 1
        if names := error_pattern_names(body[current:guard]):
            yield guard, end, names
        current = end + (body[end : end + 1] == [","])


@dataclass(frozen=True)
class ClosureSpan:
    parameters: tuple[tuple[str, ...], ...]
    body: range
    end: int


def closure_span(body: list[str], start: int) -> ClosureSpan | None:
    if (params_end := closure_parameters_end(body, start)) is None:
        return None
    opening = params_end + 1
    if body[opening : opening + 2] == ["-", ">"]:
        opening = next_symbol(body, opening + 2, {"{", ",", ";", *CLOSERS}, types=True)
    parts = (body[span.start : span.stop] for span in argument_spans(body, start + 1, params_end, types=True))
    parameters = tuple(pattern_names(part[: type_annotation(part)]) for part in parts)
    if body[opening : opening + 1] == ["{"] and (end := closing_index(body, opening)) is not None:
        return ClosureSpan(parameters, range(opening + 1, end), end + 1)
    end = next_symbol(body, opening, {",", ";", *CLOSERS})
    return ClosureSpan(parameters, range(opening, end), end)


def deferred_item_end(body: list[str], start: int) -> int | None:
    """Locate async blocks and nested functions, which do not run on declaration."""
    token = body[start]
    if token == "fn" and body[start + 1 : start + 2] != ["("]:
        opening = next_symbol(body, start + 1, {"{", ";", "}"}, types=True)
    elif token == "async" and body[start + 1 : start + 2] in (["{"], ["move"]):
        opening = start + (2 if body[start + 1] == "move" else 1)
    else:
        return None
    if body[opening : opening + 1] == ["{"] and (end := closing_index(body, opening)) is not None:
        return end + 1
    return None


def if_branches(body: list[str], start: int) -> tuple[range, range | None] | None:
    opening = next_symbol(body, start + 1, {"{", ";", *CLOSERS})
    if body[opening : opening + 1] != ["{"] or (end := closing_index(body, opening)) is None:
        return None
    if opening == start + 1 and body[end + 1 : end + 2] == ["{"]:
        opening = end + 1
        if (end := closing_index(body, opening)) is None:
            return None
    then = range(opening, end + 1)
    if body[then.stop : then.stop + 1] != ["else"]:
        return then, None
    other = then.stop + 1
    if body[other : other + 1] == ["{"] and (close := closing_index(body, other)) is not None:
        return then, range(other, close + 1)
    if body[other : other + 1] == ["if"] and (nested := if_branches(body, other)) is not None:
        return then, range(other, (nested[1] or nested[0]).stop)
    return then, None
