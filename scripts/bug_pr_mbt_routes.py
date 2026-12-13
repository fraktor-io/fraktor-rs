#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The content of an MBT route in one snapshot, for bug_pr_mbt.py (#924).

A route is a target row of the MBT registry with the replay it names
(scripts/mbt_registry.py). Its content is the `run` declaration in the module of its
`.qnt`, the fixture entry keyed by that `run`, and the body of the replay's
Rust test, found by its full libtest name against the inline mods of its
file, each as comment-free tokens. A row without `run` has only its
Rust replay.
"""

import json
import re
from dataclasses import dataclass, replace
from unicodedata import normalize

import mbt_registry

QUINT_TOKENS = re.compile(r'//[^\n]*|/\*[\s\S]*?\*/|"(?:\\.|[^"\\])*"|[A-Za-z_][A-Za-z_0-9]*|\S')
QUINT_DECLARATIONS = {
    "run",
    "val",
    "def",
    "action",
    "pure",
    "var",
    "const",
    "import",
    "export",
    "temporal",
    "assume",
    "type",
}
RUST_TOKENS = re.compile(
    r"//[^\n]*|/\*"
    r'|[bc]?r(#*)"[\s\S]*?"\1'
    r'|[bc]?"(?:\\[\s\S]|[^"\\])*"'
    r"|b?'(?:\\.|[^\\'])'"
    r"|'[A-Za-z_][A-Za-z_0-9]*"
    r"|r#|[A-Za-z_][A-Za-z_0-9]*|\S"
)
RUST_BLOCK_COMMENT_MARKERS = re.compile(r"/\*|\*/")
OPENERS = {"(": ")", "[": "]", "{": "}"}
CLOSERS = set(OPENERS.values())


def closing_index(tokens, start):
    depth = 0
    for position in range(start, len(tokens)):
        if tokens[position] in OPENERS:
            depth += 1
        elif tokens[position] in CLOSERS:
            depth -= 1
            if depth == 0:
                return position
    return None


def quint_module(source, module):
    """Return the comment-free tokens of `module <module> { ... }` from its brace, or None."""
    tokens = [token for token in QUINT_TOKENS.findall(source) if not token.startswith(("//", "/*"))]
    depth = 0
    for index, token in enumerate(tokens):
        if depth == 0 and token == "module" and tokens[index + 1 : index + 3] == [module, "{"]:
            end = closing_index(tokens, index + 2)
            return None if end is None else tokens[index + 2 : end + 1]
        if token in OPENERS:
            depth += 1
        elif token in CLOSERS:
            depth -= 1
    return None


def quint_run(source, module, run):
    """Return the tokens of `run <run>` in `module`, up to the next declaration, or None."""
    body = quint_module(source, module) or []
    depth, collected = 0, None
    for index, token in enumerate(body):
        if depth == 1:
            if collected is not None and token in QUINT_DECLARATIONS:
                return collected
            if collected is None and token == "run" and body[index + 1 : index + 2] == [run]:
                collected = []
        if token in OPENERS:
            depth += 1
        elif token in CLOSERS:
            depth -= 1
            if depth == 0:
                return collected
        if collected is not None:
            collected.append(token)
    return collected


class AmbiguousTest(ValueError):
    """More than one function of the file can carry the full test name."""


def rust_block_comment_end(source, start):
    depth = 1
    for marker in RUST_BLOCK_COMMENT_MARKERS.finditer(source, start):
        depth += 1 if marker[0] == "/*" else -1
        if depth == 0:
            return marker.end()
    return len(source)


def rust_identifier_end(source, position):
    while position < len(source) and ("_" + source[position]).isidentifier():
        position += 1
    return position


def rust_tokens(source):
    position = 0
    while match := RUST_TOKENS.search(source, position):
        token = match[0]
        position = match.end()
        if token == "/*":
            position = rust_block_comment_end(source, position)
        elif not token.startswith("//"):
            if token == "r#" or token.isidentifier():
                position = rust_identifier_end(source, position)
                token = source[match.start() : position]
            yield token


def rust_module_items(tokens, kinds):
    """Yield the inline module path and token index of each module-level item of the requested kinds."""
    scopes = []
    for index, token in enumerate(tokens):
        if token == "{":
            inline_mod = index >= 2 and tokens[index - 2] == "mod"
            scopes.append(tokens[index - 1] if inline_mod else None)
        elif token == "}" and scopes:
            scopes.pop()
        elif token in kinds and index + 1 < len(tokens) and None not in scopes:
            yield tuple(scopes), index


def rust_test_functions(tokens):
    """Yield the in-file mod path, name, and signature offset of each module-level function."""
    for scope, index in rust_module_items(tokens, {"fn"}):
        yield scope, tokens[index + 1], index + 2


def rust_identifier(spelling):
    return normalize("NFC", spelling.removeprefix("r#"))


def rust_test_path(test):
    """Return the test's path components with Rust identifier spelling normalized."""
    return tuple(map(rust_identifier, test.split("::")))


@dataclass(frozen=True)
class RustTest:
    path: tuple[str, ...]
    body: list[str]


def rust_test(source, test):
    """Resolve a full libtest name to an in-file path and comment-free body tokens.

    The file's own module path is not known, so the function's in-file mod path and name
    must be the whole of `test` or end it at a `::` boundary.
    """
    tokens = list(rust_tokens(source))
    test_path = rust_test_path(test)
    matches = []
    for mods, name, after in rust_test_functions(tokens):
        path = rust_test_path("::".join((*mods, name)))
        if test_path[-len(path) :] != path:
            continue
        start = next((position for position in range(after, len(tokens)) if tokens[position] in ("{", ";")), None)
        if start is None or tokens[start] == ";":
            continue
        end = closing_index(tokens, start)
        if end is not None:
            matches.append(RustTest(path, tokens[start : end + 1]))
    if len(matches) > 1:
        paths = ", ".join("::".join(match.path) for match in matches)
        raise AmbiguousTest(f"`{test}` に合う関数が複数ある: {paths}")
    return matches[0] if matches else None


def fixture_entry(source, run):
    try:
        value = json.loads(source)
    except json.JSONDecodeError:
        return None
    if not isinstance(value, dict) or run not in value:
        return None
    return json.dumps(value[run], sort_keys=True)


@dataclass(frozen=True)
class Route:
    target: str
    issue: int
    spec: str
    module: str
    run: str | None
    fixture: str | None
    source: str | None
    test: str | None
    replay: str | None = None


def catalog_routes(snapshot):
    """Read the targets and replays of one snapshot as routes keyed by target ID."""
    if not mbt_registry.exists(snapshot, mbt_registry.TARGETS_FILE, mbt_registry.TARGETS_DIR, mbt_registry.RETIRED_DIR):
        return {}
    try:
        targets = mbt_registry.load_targets(snapshot)["targets"]
        replays = mbt_registry.load_replays(snapshot)
        routes = {}
        for name, row in targets.items():
            spec_replays = replays.get(row["spec"], {})
            replay = spec_replays[row["replay"]] if row.get("replay") in spec_replays else {}
            routes[name] = Route(
                target=name,
                issue=int(row["issue"]),
                spec=row["spec"],
                module=row["module"],
                run=row.get("run"),
                fixture=replay.get("fixture"),
                source=replay.get("source"),
                test=replay.get("test"),
                replay=row.get("replay"),
            )
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        raise ValueError(f"{snapshot.commit} の MBT の登録を読めない: {error!r}") from error
    return routes


def replay_key(source, route):
    """Identify a replay by its source file and the function resolved inside it."""
    if source is None or route.test is None:
        return None
    try:
        replay = rust_test(source, route.test)
    except AmbiguousTest:
        return None
    return None if replay is None else (route.source, replay.path)


def route_parts(snapshot, route, with_rust):
    """The content of the route in one snapshot, per kind. A row without `run` has only its Rust replay."""
    parts = {}
    if route.run is not None:
        spec = snapshot.read(route.spec)
        parts["spec"] = None if spec is None else quint_run(spec, route.module, route.run)
        fixture = None if route.fixture is None else snapshot.read(route.fixture)
        parts["fixture"] = None if fixture is None else fixture_entry(fixture, route.run)
    if with_rust:
        source = None if route.source is None or route.test is None else snapshot.read(route.source)
        try:
            replay = None if source is None else rust_test(source, route.test)
            parts["rust"] = None if replay is None else replay.body
        except AmbiguousTest as error:
            parts["rust"] = error
    return parts


def route_location(route):
    name = route.module if route.run is None else f"{route.module}::{route.run}"
    return f"`{route.spec}` の `{name}`"


PART_LABELS = {
    "spec": lambda route: route_location(route),
    "fixture": lambda route: f"`{route.fixture}` の `{route.run}`",
    "rust": lambda route: f"`{route.source}` の `{route.test}`",
}


def route_evidence(base, head, route, base_route, shared):
    """List the parts of the route whose content the diff adds or changes."""
    spec = head.read(route.spec)
    if route.run is None:
        present = spec is not None and quint_module(spec, route.module) is not None
    else:
        present = spec is not None and quint_run(spec, route.module, route.run) is not None
    if not present:
        return [], f"head に {route_location(route)} がない"
    after = route_parts(head, route, with_rust=not shared)
    before = route_parts(base, base_route, with_rust=not shared)
    ambiguous = next((part for part in (*after.values(), *before.values()) if isinstance(part, AmbiguousTest)), None)
    evidence = [
        PART_LABELS[kind](route)
        for kind, content in after.items()
        if content is not None
        and not isinstance(content, AmbiguousTest)
        and not isinstance(before.get(kind), AmbiguousTest)
        and content != before.get(kind)
    ]
    if not evidence and ambiguous is not None:
        return [], f"`{route.source}` の {ambiguous}"
    return evidence, None


def base_route_of(route, base_row, renames, base):
    """The head route read in base: its own run, key and test, with each file traced to its base path."""

    def base_path(key):
        path = getattr(route, key)
        if path is None or path in renames:
            return renames.get(path, path)
        if base_row is not None and getattr(base_row, key) is not None and base.read(path) is None:
            return getattr(base_row, key)
        return path

    return replace(route, **{key: base_path(key) for key in ("spec", "fixture", "source")})


def route_match_kind(name, route, test_paths):
    """Return 'specific' for target/run/module::run, 'broad' for replay/test, or None."""
    stem = name[:-5] if name.endswith(".json") else name
    qualified_run = f"{route.module}::{route.run}" if route.run else None
    if stem in (route.target, route.run, qualified_run):
        return "specific"
    if stem == route.replay:
        return "broad"
    test_name = rust_test_path(name)
    if bool(test_name) and test_paths.get(route.target, ())[-len(test_name) :] == test_name:
        return "broad"
    return None


def collect_claim_matches(issue, names, routes, test_paths):
    """Group matched routes for `issue` into specific matches and uncovered broad token groups."""
    specific_routes, broad_groups, other_issues = [], [], set()
    seen_specific = set()
    for name in names:
        broad_for_name = []
        for route in routes.values():
            kind = route_match_kind(name, route, test_paths)
            if kind is None:
                continue
            if route.issue != issue:
                other_issues.add(f"#{route.issue}")
            elif kind == "specific" and route.target not in seen_specific:
                seen_specific.add(route.target)
                specific_routes.append(route)
            elif kind == "broad":
                broad_for_name.append(route)
        if broad_for_name:
            broad_groups.append(broad_for_name)
    uncovered = [group for group in broad_groups if not any(route.target in seen_specific for route in group)]
    return specific_routes, uncovered, other_issues
