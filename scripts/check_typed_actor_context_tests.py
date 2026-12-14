#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check that every public typed ActorContext method has an ActorTestKit test (#2039).

Extracts every public entry point from
`crates/fraktor-actor-typed/src/context/actor_context.rs`:
- every `pub fn` in `impl ... dyn ActorContext<...>`, and
- every `fn` in `pub trait ActorContext<...>` not delegated to by one of those
  `dyn ActorContext` methods.

Then scans the registered Rust integration tests under
`crates/fraktor-testkit-typed/tests/` that run on `ActorTestKit` (excluding
`#[ignore]` tests and `BehaviorTestKit`-only tests) and verifies each entry
point is called on a context receiver (`ctx`, `context`, `*_ctx`, `*_context`,
or `ActorContext::method`). Any missing method fails with its name and where to
add the test.
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from ignored_tests_scan import mask, scan_text  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
ACTOR_CONTEXT_REL = Path("crates/fraktor-actor-typed/src/context/actor_context.rs")
TESTKIT_CARGO_REL = Path("crates/fraktor-testkit-typed/Cargo.toml")
TESTKIT_TESTS_REL = Path("crates/fraktor-testkit-typed/tests")
SUGGESTED_TEST_FILE = "crates/fraktor-testkit-typed/tests/actor_context_real_system_test.rs"

TRAIT_HEADER = re.compile(r"\bpub\s+trait\s+ActorContext\b")
DYN_IMPL_HEADER = re.compile(r"\bimpl\b[^{};]*\bdyn\s+ActorContext\b[^{};]*\{")
FN_DECL = re.compile(r"\b(?:pub(?:\s*\([^)]*\))?\s+)?(?:async\s+)?(?:unsafe\s+)?fn\s+([A-Za-z_]\w*)\s*(?:<|\()")
PUB_FN_DECL = re.compile(r"\bpub\s+(?:async\s+)?(?:unsafe\s+)?fn\s+([A-Za-z_]\w*)\s*(?:<|\()")
SELF_CALL = re.compile(r"\bself\s*\.\s*([A-Za-z_]\w*)\s*(?:::<|\()")
TEST_ENTRY_PATH = re.compile(r'^\s*path\s*=\s*"([^"]+)"\s*$')
AUTOTESTS_FALSE = re.compile(r"^\s*autotests\s*=\s*false\s*(?:#.*)?$")
OUT_OF_LINE_MOD = re.compile(r"\b(?:pub(?:\s*\([^)]*\))?\s+)?mod\s+([A-Za-z_]\w*)\s*;")
ATTR_TEST = re.compile(r"#\[\s*(?:core::prelude::v\d::|std::prelude::v\d::)?test\s*\]")
FN_START = re.compile(r"\b(?:async\s+)?fn\s+[A-Za-z_]\w*\s*(?:<|\()")
FN_NAMED = re.compile(r"\b(?:async\s+)?(?:unsafe\s+)?fn\s+([A-Za-z_]\w*)\s*(?:<|\()")
CALL_REF = re.compile(r"\b([A-Za-z_]\w*)\s*(?:::<|\()")
FN_ARG_REF = re.compile(r"[(,]\s*(?:[A-Za-z_]\w*::)*([A-Za-z_]\w*)\s*(?=[,)])")
LOCAL_BINDING = re.compile(r"\blet\s+(?:mut\s+)?([A-Za-z_]\w*)\b")
ACTOR_TEST_KIT = re.compile(r"\bActorTestKit\s*::")
BEHAVIOR_TEST_KIT = re.compile(r"\bBehaviorTestKit\b")


@dataclass(frozen=True)
class ActorContextSurface:
    """Public methods extracted from actor_context.rs."""

    trait_methods: tuple[str, ...]
    dyn_methods: tuple[str, ...]
    delegated_trait_methods: frozenset[str]

    @property
    def required_methods(self) -> tuple[str, ...]:
        """Every public entry point that must be called in an ActorTestKit test."""
        direct = [name for name in self.trait_methods if name not in self.delegated_trait_methods]
        return tuple(direct + list(self.dyn_methods))


def matching_brace(text: str, open_pos: int) -> int:
    """Return the index of the `}` matching `{` at `open_pos`, or len(text) - 1."""
    depth = 0
    for index in range(open_pos, len(text)):
        char = text[index]
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return index
    return len(text) - 1


def top_level_items(body: str) -> list[tuple[int, str]]:
    """Return `(offset, text)` segments at brace depth 0 inside a trait or impl body."""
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


def _extract_trait_methods(masked: str) -> list[str]:
    trait_match = TRAIT_HEADER.search(masked)
    if not trait_match:
        return []
    brace_open = masked.find("{", trait_match.end())
    if brace_open < 0:
        return []
    body = masked[brace_open + 1 : matching_brace(masked, brace_open)]
    return [fn_match.group(1) for _offset, segment in top_level_items(body) for fn_match in FN_DECL.finditer(segment)]


def _extract_dyn_impl_methods(masked: str, trait_set: set[str]) -> tuple[list[str], set[str]]:
    dyn_methods: list[str] = []
    delegated: set[str] = set()
    for impl_match in DYN_IMPL_HEADER.finditer(masked):
        brace_open = impl_match.end() - 1
        body = masked[brace_open + 1 : matching_brace(masked, brace_open)]
        for offset, segment in top_level_items(body):
            for fn_match in PUB_FN_DECL.finditer(segment):
                dyn_methods.append(fn_match.group(1))
                fn_brace = body.find("{", offset + fn_match.end())
                if fn_brace < 0:
                    continue
                fn_body = body[fn_brace + 1 : matching_brace(body, fn_brace)]
                delegated.update(call.group(1) for call in SELF_CALL.finditer(fn_body) if call.group(1) in trait_set)
    return dyn_methods, delegated


def extract_surface(source: str) -> ActorContextSurface:
    """Extract trait methods, `dyn ActorContext` pub methods, and delegations."""
    masked = mask(source)
    trait_methods = _extract_trait_methods(masked)
    dyn_methods, delegated = _extract_dyn_impl_methods(masked, set(trait_methods))
    return ActorContextSurface(
        trait_methods=tuple(trait_methods), dyn_methods=tuple(dyn_methods), delegated_trait_methods=frozenset(delegated)
    )


def _resolve_child_module(parent: Path, is_crate_root: bool, mod_name: str) -> Path | None:
    """Resolve an out-of-line `mod <mod_name>;` declaration relative to `parent`."""
    base_dir = parent.parent if (is_crate_root or parent.name == "mod.rs") else parent.parent / parent.stem
    for candidate in (base_dir / f"{mod_name}.rs", base_dir / mod_name / "mod.rs"):
        if candidate.is_file():
            return candidate
    return None


def _expand_test_modules(root_files: list[Path]) -> list[Path]:
    """Expand registered integration test roots to include out-of-line `mod <name>;` children."""
    visited: set[Path] = set()
    queue: list[tuple[Path, bool]] = [(path, True) for path in root_files]
    while queue:
        current, is_crate_root = queue.pop(0)
        if current in visited or not current.is_file():
            continue
        visited.add(current)
        masked = mask(current.read_text(encoding="utf-8"))
        for match in OUT_OF_LINE_MOD.finditer(masked):
            child = _resolve_child_module(current, is_crate_root, match.group(1))
            if child is not None and child not in visited:
                queue.append((child, False))
    return sorted(visited)


def registered_test_files(root: Path) -> list[Path]:
    """Return Rust integration test files Cargo discovers under crates/fraktor-testkit-typed/tests/."""
    cargo_toml = root / TESTKIT_CARGO_REL
    tests_dir = root / TESTKIT_TESTS_REL
    if not cargo_toml.is_file():
        return sorted(tests_dir.rglob("*.rs")) if tests_dir.is_dir() else []

    crate_dir = cargo_toml.parent
    files: list[Path] = []
    autotests = True
    section = ""
    for line in cargo_toml.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if stripped.startswith("["):
            section = stripped
            continue
        if section == "[package]" and AUTOTESTS_FALSE.match(line):
            autotests = False
        elif section == "[[test]]":
            match = TEST_ENTRY_PATH.match(line)
            if match:
                candidate = crate_dir / match.group(1)
                if candidate.is_file() and candidate.suffix == ".rs":
                    files.append(candidate)

    if autotests and tests_dir.is_dir():
        files.extend(path for path in tests_dir.glob("*.rs") if path.is_file())
        files.extend(path for path in tests_dir.glob("*/main.rs") if path.is_file())
    return _expand_test_modules(sorted(set(files)))


@dataclass(frozen=True)
class TestFunction:
    start: int
    end: int
    ignored: bool
    body: str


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


def _preceding_attributes_start(masked: str, pos: int) -> int:
    """Walk backwards across contiguous `#[...]` attributes before `#[test]` (same-line or multi-line)."""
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


def extract_test_functions(source: str, masked: str) -> list[TestFunction]:
    """Locate `#[test]` functions (including leading attributes and body) in masked Rust code."""
    functions: list[TestFunction] = []
    pos = 0
    while True:
        match = ATTR_TEST.search(masked, pos)
        if not match:
            break
        block_start = _preceding_attributes_start(masked, match.start())
        fn_match = FN_START.search(masked, match.end())
        if not fn_match:
            break
        brace_open = masked.find("{", fn_match.end())
        if brace_open < 0:
            break
        brace_close = matching_brace(masked, brace_open)
        ignored = bool(scan_text("", source[block_start : fn_match.start()]))
        functions.append(
            TestFunction(
                start=block_start, end=brace_close + 1, ignored=ignored, body=masked[brace_open : brace_close + 1]
            )
        )
        pos = brace_close + 1
    return functions


def _extract_helper_functions(masked: str, test_spans: list[tuple[int, int]]) -> dict[str, list[str]]:
    """Extract non-test function/method bodies keyed by name."""
    chars = list(masked)
    for start, end in test_spans:
        for index in range(start, end):
            if chars[index] != "\n":
                chars[index] = " "
    non_test = "".join(chars)

    helpers: dict[str, list[str]] = {}
    pos = 0
    while True:
        match = FN_NAMED.search(non_test, pos)
        if not match:
            break
        brace_open = non_test.find("{", match.end())
        semicolon = non_test.find(";", match.end())
        if brace_open < 0 or (0 <= semicolon < brace_open):
            pos = (semicolon + 1) if semicolon >= 0 else match.end()
            continue
        brace_close = matching_brace(non_test, brace_open)
        helpers.setdefault(match.group(1), []).append(non_test[brace_open : brace_close + 1])
        pos = brace_close + 1
    return helpers


def _referenced_helpers(chunk: str) -> list[str]:
    """Return helper names called directly or passed as unshadowed function-value arguments in `chunk`."""
    shadowed = set(LOCAL_BINDING.findall(chunk))
    refs = list(CALL_REF.findall(chunk))
    refs.extend(name for name in FN_ARG_REF.findall(chunk) if name not in shadowed)
    return refs


def _reachable_code(seed_body: str, helpers: dict[str, list[str]]) -> str:
    """Return `seed_body` plus every helper body transitively called or passed as a function value."""
    visited: set[str] = set()
    chunks = [seed_body]
    queue = [seed_body]
    while queue:
        chunk = queue.pop()
        for name in _referenced_helpers(chunk):
            if name not in helpers or name in visited:
                continue
            visited.add(name)
            for helper_body in helpers[name]:
                chunks.append(helper_body)
                queue.append(helper_body)
    return "\n".join(chunks)


def actor_test_kit_code(source: str) -> str:
    """Return the masked Rust source reachable from active ActorTestKit tests (excluding ignored/BehaviorTestKit tests)."""
    masked = mask(source)
    if not ACTOR_TEST_KIT.search(masked):
        return ""

    tests = extract_test_functions(source, masked)
    active_tests = [fn for fn in tests if not fn.ignored]
    if not active_tests:
        return ""

    helpers = _extract_helper_functions(masked, [(fn.start, fn.end) for fn in tests])
    parts: list[str] = []
    for fn in active_tests:
        combined = _reachable_code(fn.body, helpers)
        if ACTOR_TEST_KIT.search(combined) and not BEHAVIOR_TEST_KIT.search(combined):
            parts.append(combined)
    return "\n".join(parts)


def method_call_pattern(method: str) -> re.Pattern[str]:
    """Match `ctx.method(`, `context.method(`, `*_ctx.method(`, `*_context.method(`, or `ActorContext::method(`."""
    escaped = re.escape(method)
    return re.compile(
        rf"(?:\b(?:[A-Za-z0-9_]*_)?(?:ctx|context)\s*\.\s*{escaped}\s*(?:::<|\()|"
        rf"\bActorContext\s*::\s*{escaped}\s*(?:::<|\())"
    )


def find_covered_methods(root: Path, methods: tuple[str, ...]) -> dict[str, list[str]]:
    """Map each method name to the sorted list of ActorTestKit test files calling it."""
    patterns = {method: method_call_pattern(method) for method in methods}
    covered: dict[str, list[str]] = {method: [] for method in methods}

    for test_file in registered_test_files(root):
        text = actor_test_kit_code(test_file.read_text(encoding="utf-8"))
        if not text:
            continue
        rel = test_file.relative_to(root).as_posix()
        for method, pattern in patterns.items():
            if pattern.search(text):
                covered[method].append(rel)

    return covered


def check_root(root: Path) -> tuple[ActorContextSurface, list[str], dict[str, list[str]]]:
    """Check all required ActorContext methods under `root` and return `(surface, missing, covered)`."""
    actor_context_path = root / ACTOR_CONTEXT_REL
    surface = extract_surface(actor_context_path.read_text(encoding="utf-8"))
    required = surface.required_methods
    covered = find_covered_methods(root, required)
    missing = [method for method in required if not covered[method]]
    return surface, missing, covered


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args(argv)

    actor_context_path = args.root / ACTOR_CONTEXT_REL
    if not actor_context_path.is_file():
        print(f"error: {ACTOR_CONTEXT_REL} not found under {args.root}", file=sys.stderr)
        return 2

    surface, missing, _covered = check_root(args.root)
    if not surface.required_methods:
        print(f"error: no public ActorContext methods found in {ACTOR_CONTEXT_REL}", file=sys.stderr)
        return 2

    for method in missing:
        print(
            f"{ACTOR_CONTEXT_REL}: ActorContext::{method} に ActorTestKit の実系試験が無い。"
            f"{SUGGESTED_TEST_FILE}（または {TESTKIT_TESTS_REL}/ 配下の ActorTestKit 試験）に呼び出しを足す",
            file=sys.stderr,
        )

    total = len(surface.required_methods)
    print(f"typed ActorContext tests: {total - len(missing)}/{total} covered, {len(missing)} missing")
    return 1 if missing else 0


if __name__ == "__main__":
    sys.exit(main())
