# SPDX-License-Identifier: Apache-2.0
"""Check negative MBT trace loads and replay assertions (#2237, #2260) with no external dependencies.
Path-sensitive alias analysis and constant folding (such as if false) are outside this check.
It excludes complex block conditions and assertions that discard the comparison result."""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from itertools import count
from pathlib import Path, PurePosixPath
from posixpath import normpath

from bug_pr_mbt_routes import (
    CLOSERS,
    OPENERS,
    closing_index,
    rust_identifier,
    rust_module_items,
    rust_test_path,
    rust_tokens,
)
from check_mbt_gate_negative_flow import Observation, ReplayValues, Value, is_named_replay, parameter_values
from check_mbt_gate_negative_syntax import (
    RustPath,
    argument_spans,
    call_name_index,
    call_path,
    next_symbol,
    pattern_names,
    type_annotation,
    ungroup,
)
from check_mbt_gate_scan import ReplayEntry, Violation, fail

QUINT_RUNNER = ("quint_connect", "runner", "run_test")
MBT_HELPERS = {
    "run_mbt",
    "run_mbt_with_step",
    "replay_mbt",
    "assert_rejects_mutants",
    "assert_rejects_mutants_at",
    "assert_rejects_mutants_at_with_start",
    "assert_rejects_mutants_with_start",
    "assert_rejects_run_mutants",
}
INCLUDE_MACROS = {"include_str", "include_bytes"}
FILE_READERS = {("std", "fs", "read"), ("std", "fs", "read_to_string"), ("std", "fs", "File", "open")}
RUST_ESCAPE = re.compile(
    r"""\\(?:u\{(?P<unicode>(?:[0-9a-fA-F]_*){1,6})\}|x(?P<hex>[0-7][0-9a-fA-F])"""
    r"""|\r?\n[ \t\r\n]*|(?P<simple>[nrt0\\"']))"""
)
ESCAPE_VALUES = {"n": "\n", "r": "\r", "t": "\t", "0": "\0", "\\": "\\", '"': '"', "'": "'"}


def use_paths(tokens: list[str]) -> Iterator[tuple[str, RustPath]]:
    """Expand grouped Rust imports into local names and paths."""
    groups: list[list[str]] = []
    leaf: list[str] = []
    for token in (*tokens, ","):
        if token == "{":
            groups.append(leaf)
            leaf = []
        elif token in {",", "}"}:
            if leaf:
                path = tuple(part for group in groups for part in group) + tuple(leaf)
                if len(path) > 2 and path[-2] == "as":
                    yield path[-1], path[:-2]
                else:
                    yield path[-1], path
            leaf = []
            if token == "}":
                groups.pop()
        elif token != ":":
            leaf.append(token)


def rust_references(tokens: list[str]) -> Iterator[tuple[RustPath, bool]]:
    """Yield paths and whether they are called or passed as callbacks."""
    index = 0
    while index < len(tokens):
        start = index
        index += 1
        name = rust_identifier(tokens[start])
        if not name.isidentifier() or (start and tokens[start - 1] in {".", ":"}):
            continue
        path = [name]
        while tokens[index : index + 2] == [":", ":"] and index + 2 < len(tokens):
            segment = rust_identifier(tokens[index + 2])
            if not segment.isidentifier():
                break
            path.append(segment)
            index += 3
        called = tokens[index : index + 1] == ["("] or tokens[index : index + 3] == [":", ":", "<"]
        callback = start > 0 and tokens[start - 1] in {"(", ","} and tokens[index : index + 1] in ([","], [")"])
        yield tuple(path), called or callback


def relative_path(scope: RustPath, path: RustPath) -> RustPath:
    while path[:1] == ("super",):
        scope, path = scope[:-1], path[1:]
    if path[:1] == ("crate",):
        return path[1:]
    if path and path[0] in {"quint_connect", "std"}:
        return path
    return scope + (path[1:] if path[:1] == ("self",) else path)


def is_quint_runner(path: RustPath) -> bool:
    return path == QUINT_RUNNER or (
        bool(path) and path[-1] in MBT_HELPERS and any(module in path[:-1] for module in ("tests", "mbt_support_test"))
    )


@dataclass
class RustFunction:
    parameters: tuple[tuple[str, ...], ...]
    body: list[str]


def rust_function(tokens: list[str], start: int) -> RustFunction | None:
    opening = next_symbol(tokens, start, {"(", "{", ";"}, types=True)
    if tokens[opening : opening + 1] != ["("] or (closing := closing_index(tokens, opening)) is None:
        return None
    body_start = next_symbol(tokens, closing + 1, {"{", ";"}, types=True)
    if tokens[body_start : body_start + 1] != ["{"] or (end := closing_index(tokens, body_start)) is None:
        return None
    patterns = (tokens[span.start : span.stop] for span in argument_spans(tokens, opening + 1, closing, types=True))
    parameters = tuple(pattern_names(pattern[: type_annotation(pattern)]) for pattern in patterns)
    return RustFunction(parameters, tokens[body_start + 1 : end])


@dataclass
class ReplaySource:
    functions: dict[RustPath, RustFunction]
    constants: dict[RustPath, list[str]]
    imports: dict[RustPath, RustPath]
    globs: dict[RustPath, list[RustPath]]

    @classmethod
    def parse(cls, source: str) -> ReplaySource:
        tokens = list(rust_tokens(source))
        parsed = cls({}, {}, {}, {})
        for scope, index in rust_module_items(tokens, {"fn", "const", "static", "use"}):
            scope = tuple(map(rust_identifier, scope))
            name = rust_identifier(tokens[index + 1])
            kind = tokens[index]
            if kind == "use":
                end = next_symbol(tokens, index + 1, {";"})
                for alias, path in use_paths(tokens[index + 1 : end]):
                    path = tuple(map(rust_identifier, path))
                    if alias == "*":
                        parsed.globs.setdefault(scope, []).append(relative_path(scope, path[:-1]))
                    else:
                        parsed.imports[(*scope, rust_identifier(alias))] = path
            elif kind == "fn":
                if function := rust_function(tokens, index + 2):
                    parsed.functions.setdefault((*scope, name), function)
            elif tokens[index + 2 : index + 3] == [":"]:
                start = next_symbol(tokens, index + 3, {"=", ";"})
                if tokens[start : start + 1] == ["="]:
                    end = next_symbol(tokens, start + 1, {";"})
                    parsed.constants[(*scope, name)] = tokens[start + 1 : end]
        return parsed

    def test_path(self, test: str) -> RustPath | None:
        registered = rust_test_path(test)
        return next(
            (registered[start:] for start in range(len(registered)) if registered[start:] in self.functions), None
        )

    def lookup(self, local: RustPath, visited: set[RustPath]) -> RustPath | None:
        if not local or local in visited:
            return None
        visited.add(local)
        if local in self.functions or local in self.constants or local in FILE_READERS or is_quint_runner(local):
            return local
        scope, name = local[:-1], local[-1]
        for end in range(len(local), 0, -1):
            alias = local[:end]
            imported = self.imports.get(alias)
            if imported and (alias == local or alias not in visited):
                visited.add(alias)
                target = relative_path(alias[:-1], (*imported, *local[end:]))
                return self.lookup(target, visited) or target
        for module in self.globs.get(scope, ()):
            if found := self.lookup((*module, name), visited):
                return found
        return None

    def resolve(self, scope: RustPath, path: RustPath) -> RustPath:
        local = relative_path(scope, path)
        return self.lookup(local, set()) or local

    def reachable(self, test: RustPath) -> tuple[dict[RustPath, list[str]], bool]:
        """Return the test and referenced helpers/constants, plus any Quint runner call."""
        pending = [(test, self.functions[test].body)]
        bodies: dict[RustPath, list[str]] = {}
        calls_quint = False
        while pending:
            path, body = pending.pop()
            if path in bodies:
                continue
            bodies[path] = body
            scope = path[:-1]
            for referenced, called in rust_references(body):
                resolved = self.resolve(scope, referenced)
                target = self.constants.get(resolved)
                if target is None and called and resolved in self.functions:
                    target = self.functions[resolved].body
                if target is not None:
                    pending.append((resolved, target))
                elif called and is_quint_runner(resolved):
                    calls_quint = True
        return bodies, calls_quint


def checks_only_replay_status(source: ReplaySource, test: RustPath) -> bool:
    ids = count()
    active: set[RustPath] = set()

    def new_replay() -> int:
        return next(ids)

    def observe(path: RustPath, arguments: tuple[Value, ...]) -> Observation:
        if path in active:
            return Observation()
        function = source.functions[path]

        def result_of(reference: RustPath, arguments: tuple[Value, ...]) -> Observation:
            target = source.resolve(path[:-1], reference)
            if target in source.functions:
                return observe(target, arguments)
            if is_quint_runner(target) or (target and is_named_replay(target[-1])):
                return Observation.replay(new_replay())
            return Observation()

        initial = parameter_values(function.parameters, arguments)
        active.add(path)
        try:
            return ReplayValues(function.body, initial, result_of, new_replay).scan()
        finally:
            active.remove(path)

    run = observe(test, ())
    return bool(run.statuses - run.comparisons)


def fixture_paths(entry: ReplayEntry) -> set[PurePosixPath]:
    listed = entry.data.get("fixtures")
    paths = [entry.data.get("fixture"), *(listed if isinstance(listed, list) else [])]
    return {PurePosixPath(normpath(path)) for path in paths if isinstance(path, str) and path}


def decode_escape(match: re.Match[str]) -> str:
    if digits := match["unicode"] or match["hex"]:
        return chr(int(digits.replace("_", ""), 16))
    return ESCAPE_VALUES.get(match["simple"], "")


def fixture_literal(tokens: list[str]) -> str | None:
    """Read a Rust string token whose value is a path."""
    if len(tokens) != 1:
        return None
    prefix, quote, rest = tokens[0].partition('"')
    value, closing_quote, _ = rest.rpartition('"')
    if not quote or not closing_quote:
        return None
    if prefix.startswith("r") and not prefix[1:].strip("#"):
        return value
    if prefix:
        return None
    try:
        return RUST_ESCAPE.sub(decode_escape, value)
    except ValueError:
        return None


def file_argument(source: ReplaySource, scope: RustPath, tokens: list[str]) -> str | None:
    """Follow constant references in their definition scopes to a fixture path."""
    visited: set[RustPath] = set()
    while True:
        span = ungroup(tokens, range(len(tokens)))
        tokens = tokens[span.start : span.stop]
        if tokens[:1] == ["&"]:
            tokens = tokens[1:]
        if not tokens:
            return None
        if (value := fixture_literal(tokens)) is not None:
            return value
        reference = call_path(tokens, len(tokens) - 1)
        if not reference[-1].isidentifier() or len(tokens) != 3 * len(reference) - 2:
            return None
        path = source.resolve(scope, reference)
        if path in visited or path not in source.constants:
            return None
        visited.add(path)
        scope, tokens = path[:-1], source.constants[path]


def is_file_reader(source: ReplaySource, scope: RustPath, body: list[str], opening: int) -> bool:
    index = call_name_index(body, opening)
    if index < 0 or body[index - 1 : index] == ["."] or not rust_identifier(body[index]).isidentifier():
        return False
    return source.resolve(scope, call_path(body, index)) in FILE_READERS


def read_paths(source: ReplaySource, scope: RustPath, body: list[str]) -> Iterator[tuple[PurePosixPath, bool]]:
    for opening, token in enumerate(body):
        include = (
            opening >= 2
            and token in OPENERS
            and (body[opening - 1] == "!" and rust_identifier(body[opening - 2]) in INCLUDE_MACROS)
        )
        if not include and (token != "(" or not is_file_reader(source, scope, body, opening)):
            continue
        end = next_symbol(body, opening + 1, {",", *CLOSERS})
        tokens = body[opening + 1 : end]
        value = fixture_literal(tokens) if include else file_argument(source, scope, tokens)
        if value:
            yield PurePosixPath(value), include


def fixture_references(
    entry: ReplayEntry, source: ReplaySource, bodies: dict[RustPath, list[str]]
) -> set[PurePosixPath]:
    expected = fixture_paths(entry)
    directory = PurePosixPath(entry.data["source"]).parent
    referenced: set[PurePosixPath] = set()
    for path, body in bodies.items():
        for value, include in read_paths(source, path[:-1], body):
            source_relative = PurePosixPath(normpath((directory / value).as_posix()))
            if include:
                referenced.add(source_relative)
                continue
            candidates = expected.intersection({PurePosixPath(normpath(value.as_posix())), source_relative})
            if not candidates and len(value.parts) == 1:
                candidates = {path for path in expected if path.name == value.name}
            if len(candidates) == 1:
                referenced.update(candidates)
    return referenced


def trace_guidance(
    entry: ReplayEntry, source: ReplaySource, bodies: dict[RustPath, list[str]], calls_quint: bool
) -> str:
    if entry.data.get("mode") == "quint-connect" and not calls_quint:
        runner = "::".join(QUINT_RUNNER)
        return f"call `{runner}` or a Quint replay helper"
    if entry.data.get("mode") == "fixture":
        missing = fixture_paths(entry) - fixture_references(entry, source, bodies)
        if missing:
            files = ", ".join(f"`{name}`" for name in sorted(missing))
            return f"read {files} in the test or a called helper"
    return ""


def check_negative_replay(entry: ReplayEntry, source: ReplaySource, violations: list[Violation]) -> None:
    test = entry.data.get("test")
    if not isinstance(test, str) or not test:
        return
    location = f"`{test}` in `{entry.data['source']}`"
    if (path := source.test_path(test)) is None:
        fail(violations, "DEAD_REGISTRATION", entry.path, f"test path {location} could not be resolved")
        return
    bodies, calls_quint = source.reachable(path)
    if guidance := trace_guidance(entry, source, bodies, calls_quint):
        fail(violations, "NEGATIVE_CONTROL_MISSING_TRACE", entry.path, f"{location} must {guidance}")
        return
    if checks_only_replay_status(source, path):
        fail(
            violations,
            "NEGATIVE_CONTROL_STATUS_ONLY",
            entry.path,
            f"{location} checks only `.is_err()` or `.is_ok()`. "
            "Compare the first diverging step or the difference returned by replay.",
        )


def check_negative_replays(root: Path, replays: dict[str, ReplayEntry], violations: list[Violation]) -> None:
    """Check the Rust functions selected by the negative replay registrations."""
    sources: dict[str, ReplaySource] = {}
    for entry in replays.values():
        source = entry.data.get("source")
        if entry.data.get("role") != "negative" or not isinstance(source, str) or not source:
            continue
        if source not in sources:
            path = root / source
            if not path.is_file():
                continue
            sources[source] = ReplaySource.parse(path.read_text(encoding="utf-8"))
        check_negative_replay(entry, sources[source], violations)
