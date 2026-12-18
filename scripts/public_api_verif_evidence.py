#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Resolve the evidence cited by public API coverage profiles."""

from __future__ import annotations

import json
import re
from fnmatch import fnmatchcase
from functools import cached_property
from pathlib import Path, PurePosixPath

import lean_verify_ci
from check_mbt_gate import (
    ReplayEntry,
    check_layer_crate,
    check_mbt_source_quality,
    check_negative_controls,
    check_replay_files_exist,
    check_required_schema,
)
from check_mbt_gate_scan import lex_rust
from lean_proof_source import read_lean_proofs
from quint_lean_inventory import extract_qnt_symbols

AXES = ("quint", "mbt", "pbt", "lean")
REPLAY_ID = re.compile(r"[a-z0-9][a-z0-9_-]*")
RUST_FN = re.compile(
    r"^[ \t]*(?P<attrs>(?:#\[[^\n]+\]\s*)*)"
    r"(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+(?P<name>\w+)\b[^{;]*\{",
    re.MULTILINE,
)
RUST_TEST = re.compile(r"#\[(?:\w+::)*test(?:\s*\(|\])")
RUST_CALL = re.compile(r"(?<![.:\w])([a-zA-Z_]\w*)\s*\(")
INCLUDE_TRACE = re.compile(r"\binclude_(?:str|bytes)!\s*\(")
LEADING_STRING = re.compile(r'\s*"([^"]+)"\s*,?\s*$')
PANIC_CHECK = re.compile(r"\b(?:assert\w*!|prop_assert\w*!|panic!|unreachable!)")
FAILURE_RETURN = re.compile(r"\bbail!|\?\s*;|\breturn\s+Err\s*\(")
RESULT_USED = re.compile(r"\s*(?:\?|\.\s*(?:unwrap|expect)\s*\()")
CONNECT_TRACE = re.compile(
    r"\b(?:named_mbt_config|run_mbt|run_mbt_with_step|replay_mbt|assert_rejects_mutants|assert_rejects_mutants_at|assert_rejects_mutants_at_with_start|assert_rejects_mutants_with_start|assert_rejects_run_mutants)\b"
)
QUOTED_PATH = re.compile(r'"([^"\n]+\.qnt)"')
RUST_CONST_STR = re.compile(
    r"\bconst\s+(?P<name>[A-Za-z_]\w*)\s*:\s*&\s*(?:'static\s+)?str\s*=\s*"
    r'(?P<value>"[^"\n]*")\s*;'
)
ARG_IDENT = re.compile(r"(?<![.:\w])([A-Za-z_]\w*)\b(?!\s*(?::|\())")
CASE_LOOP = re.compile(r"\b(?:for\s+[^;{}]+\s+in\s+[^{;]*|while\s+[^{;]*|loop\s*)\{")
CASE_CALL = re.compile(r"\.(?:for_each|try_for_each|all|any)\s*\(")
OPEN_ASSERTION = re.compile(r"\b(?:prop_)?assert\w*!\s*\([^;]*$")


def closing_index(masked: str, start: int, opening: str, closing: str) -> int:
    """Index of the delimiter that closes the one just before `start`, counted on text from `lex_rust`."""
    depth, index = 1, start
    while index < len(masked):
        if masked[index] == opening:
            depth += 1
        elif masked[index] == closing:
            depth -= 1
            if not depth:
                return index
        index += 1
    return index


def case_regions(masked: str) -> list[str]:
    """Loop bodies and per-case closure arguments, plus `assert!(...all/any(...))` statements."""
    regions = [masked[loop.end() : closing_index(masked, loop.end(), "{", "}")] for loop in CASE_LOOP.finditer(masked)]
    for call in CASE_CALL.finditer(masked):
        regions.append(masked[call.end() : closing_index(masked, call.end(), "(", ")")])
        statement = masked[: call.start()].rsplit(";", 1)[-1]
        if call.group(0).startswith((".all", ".any")) and OPEN_ASSERTION.search(statement):
            regions.append(statement)
    return regions


def checks_each_case(functions: dict[str, tuple[str, str] | None], test: str) -> bool:
    """Whether a check runs for each case, in one of the shapes PBT_SHAPES names.

    It looks for a check, not at what the check compares: an unrelated assertion in
    a helper called for each case is accepted.
    """

    def helper_checks(region: str, call: re.Match[str]) -> bool:
        if functions.get(call[1]) is None:
            return False
        helper = lex_rust(reached_bodies(functions, call[1]))[1]
        result_used = RESULT_USED.match(region, closing_index(region, call.end(), "(", ")") + 1)
        return bool(PANIC_CHECK.search(helper) or (result_used and FAILURE_RETURN.search(helper)))

    def checks(region: str) -> bool:
        if PANIC_CHECK.search(region) or FAILURE_RETURN.search(region):
            return True
        return any(helper_checks(region, call) for call in RUST_CALL.finditer(region))

    return any(
        checks(region)
        for name in reached_names(functions, test)
        for region in case_regions(lex_rust(functions[name][1])[1])
    )


def call_arguments(text: str, call: re.Pattern[str]) -> list[str]:
    """The argument text of each call that `call` matches up to its opening parenthesis."""
    code, masked = lex_rust(text)
    return [code[match.end() : closing_index(masked, match.end(), "(", ")")] for match in call.finditer(masked)]


def skip_whitespace(text: str, index: int) -> int:
    while index < len(text) and text[index].isspace():
        index += 1
    return index


def skip_turbofish(masked: str, index: int) -> int | None:
    """Advance past balanced `::<...>` generic arguments, or return None if unbalanced or malformed."""
    index = skip_whitespace(masked, index)
    if not masked.startswith("::", index):
        return index
    index = skip_whitespace(masked, index + 2)
    if index >= len(masked) or masked[index] != "<":
        return None
    depth, index = 1, index + 1
    while index < len(masked):
        if masked[index] == "<":
            depth += 1
        elif masked[index] == ">" and masked[index - 1] != "-":
            depth -= 1
            if not depth:
                return index + 1
        index += 1
    return None


def connect_trace_arguments(text: str) -> list[str]:
    """The argument text of each `CONNECT_TRACE` call, accepting arbitrarily nested turbofish generics."""
    code, masked = lex_rust(text)
    arguments: list[str] = []
    for match in CONNECT_TRACE.finditer(masked):
        after_generics = skip_turbofish(masked, match.end())
        if after_generics is None:
            continue
        open_paren = skip_whitespace(masked, after_generics)
        if open_paren >= len(masked) or masked[open_paren] != "(":
            continue
        close_paren = closing_index(masked, open_paren + 1, "(", ")")
        arguments.append(code[open_paren + 1 : close_paren])
    return arguments


PBT_SHAPES = (
    "accepted: an assertion, panic!, unreachable!, `?;`, return Err or bail! inside a for/while/loop body or a "
    "for_each/try_for_each/all/any closure, or assert!(...all/any(...)); or a same-file helper called there by name "
    "that asserts or panics, or returns an error the call consumes with ?, .unwrap() or .expect(). Closures bound "
    "outside the loop, method calls and path calls are not followed"
)


class EvidenceError(ValueError):
    """The profile refers to missing, stale, or incomplete verification evidence."""


def json_file(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise EvidenceError(f"{path}: expected a JSON object")
    return data


def rust_functions(path: Path) -> dict[str, tuple[str, str] | None]:
    """Map each function name to its attributes and body, or to None when the name is defined twice."""
    code, masked = lex_rust(path.read_text(encoding="utf-8"))
    functions: dict[str, tuple[str, str] | None] = {}
    for match in RUST_FN.finditer(masked):
        name = match["name"]
        end = closing_index(masked, match.end(), "{", "}")
        functions[name] = None if name in functions else (match["attrs"], code[match.end() : end])
    return functions


def rust_const_strings(path: Path) -> dict[str, str | None]:
    """Map each same-file `const NAME: &str = "..."` binding to its string value, or None when defined twice."""
    code, masked = lex_rust(path.read_text(encoding="utf-8"))
    consts: dict[str, str | None] = {}
    for match in RUST_CONST_STR.finditer(masked):
        name = match["name"]
        value = code[match.start("value") + 1 : match.end("value") - 1]
        consts[name] = None if name in consts else value
    return consts


def spec_paths_in_arguments(arguments: str, consts: dict[str, str | None]) -> list[str]:
    """Quoted `.qnt` paths and same-file `const` `.qnt` paths referenced in a call's arguments."""
    paths = QUOTED_PATH.findall(arguments)
    masked_args = lex_rust(arguments)[1]
    for ident in ARG_IDENT.findall(masked_args):
        value = consts.get(ident)
        if value is not None and value.endswith(".qnt"):
            paths.append(value)
    return paths


def test_body(functions: dict[str, tuple[str, str] | None], name: str, path: str) -> str:
    if name in functions and functions[name] is None:
        raise EvidenceError(f"{path}: Rust function `{name}` is defined more than once")
    attrs, body = functions.get(name) or ("", "")
    if not RUST_TEST.search(attrs):
        raise EvidenceError(f"{path}: Rust test `{name}` not found")
    return body


def reached_names(functions: dict[str, tuple[str, str] | None], test: str) -> list[str]:
    """The test and the helpers it calls, in visiting order; a helper name defined twice is not followed."""
    stack = [test]
    seen: list[str] = []
    while stack:
        name = stack.pop()
        if name in seen or functions.get(name) is None:
            continue
        seen.append(name)
        stack.extend(RUST_CALL.findall(lex_rust(functions[name][1])[1]))
    return seen


def reached_bodies(functions: dict[str, tuple[str, str] | None], test: str) -> str:
    """Bodies of the test and the helpers it calls."""
    return "\n".join(functions[name][1] for name in reached_names(functions, test))


class Evidence:
    def __init__(self, root: Path):
        self.root = root

    def file(self, relative: str, suffix: str, directories: tuple[str, ...]) -> Path:
        path = PurePosixPath(relative)
        if (
            path.as_posix() != relative
            or path.suffix != suffix
            or ".." in path.parts
            or not relative.startswith(directories)
        ):
            raise EvidenceError(f"invalid {suffix} path `{relative}`")
        file = self.root / path
        if not file.resolve().is_relative_to(self.root) or not file.is_file():
            raise EvidenceError(f"file does not exist inside the repository: `{relative}`")
        return file

    @cached_property
    def quint_specs(self) -> set[str]:
        specs = set()
        for path in sorted((self.root / "quint-verify").glob("*.json")):
            spec = json_file(path).get("spec")
            if not isinstance(spec, str):
                raise EvidenceError(f"{path}: expected a spec path")
            specs.add(spec)
        return specs

    @cached_property
    def lean_patterns(self) -> list[str]:
        try:
            targets = lean_verify_ci.load_targets(self.root)
        except ValueError as exc:
            raise EvidenceError(str(exc)) from exc
        return [pattern for target in targets for pattern in target["lean_paths"]]

    def replay(self, replay_id: str) -> ReplayEntry:
        if not REPLAY_ID.fullmatch(replay_id):
            raise EvidenceError(f"expected an ID from mbt-replays/, got `{replay_id}`")
        path = f"mbt-replays/{replay_id}.json"
        return ReplayEntry(replay_id, path, json_file(self.file(path, ".json", ("mbt-replays/",))))

    def check_mbt(self, replay_id: str) -> None:
        positive = self.replay(replay_id)
        if positive.data.get("role") != "positive":
            raise EvidenceError(f"{positive.path}: an MBT reference requires role: positive")
        violations = []
        ids = positive.data.get("negative_controls")
        replays = {replay_id: positive}
        if isinstance(ids, list):
            for control in ids:
                if isinstance(control, str):
                    replays[control] = self.replay(control)
        check_negative_controls(positive, replays, violations)
        for entry in replays.values():
            check_required_schema(entry, violations)
            check_layer_crate(entry, set(), violations)
            check_replay_files_exist(entry, self.root, violations)
        check_mbt_source_quality(self.root, replays, violations)
        if violations:
            raise EvidenceError("\n".join(f"{v.path}: {v.code}: {v.detail}" for v in violations))
        for entry in replays.values():
            self.check_trace_read(entry)

    def check_trace_read(self, entry: ReplayEntry) -> None:
        data = entry.data
        source = self.file(data["source"], ".rs", ("crates/", "tools/"))
        spec = self.file(data["spec"], ".qnt", ("crates/", "tools/"))
        name = data["test"].rsplit("::", 1)[-1]
        functions = rust_functions(source)
        test_body(functions, name, data["source"])
        bodies = reached_bodies(functions, name)
        if data["mode"] == "fixture":
            loaded = {
                (source.parent / path.group(1)).resolve()
                for arguments in call_arguments(bodies, INCLUDE_TRACE)
                if (path := LEADING_STRING.match(arguments))
            }
            fixtures = data.get("fixtures") or [data["fixture"]]
            for trace in fixtures:
                fixture = self.file(trace, ".json", ("crates/", "tools/")).resolve()
                if fixture not in loaded:
                    raise EvidenceError(f"{entry.path}: `{name}` does not read fixture `{trace}`")
        else:
            consts = rust_const_strings(source)
            if not any(
                (self.runner_dir(data, source) / path).resolve() == spec.resolve()
                for arguments in connect_trace_arguments(bodies)
                for path in spec_paths_in_arguments(arguments, consts)
            ):
                raise EvidenceError(
                    f"{entry.path}: `{name}` does not read Quint trace from `{spec.relative_to(self.root)}`"
                )

    def runner_dir(self, data: dict, source: Path) -> Path:
        """The directory a Quint replay resolves a relative spec path from: the package root cargo runs the test in."""
        if manifest := data.get("manifest"):
            return (self.root / manifest).parent
        for directory in source.parents:
            if (directory / "Cargo.toml").is_file():
                return directory
        return self.root

    def check(self, axis: str, reference: str) -> None:
        if axis == "mbt":
            self.check_mbt(reference)
            return
        relative, sep, name = reference.partition("#")
        if not sep or not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_'.]*", name):
            raise EvidenceError("use a file path followed by # and a declaration name")
        if axis == "quint":
            path = self.file(relative, ".qnt", ("crates/", "tools/"))
            if not any(symbol == name for _, symbol in extract_qnt_symbols(path)):
                raise EvidenceError(f"Quint declaration `{name}` not found in `{relative}`")
            if relative not in self.quint_specs:
                raise EvidenceError(f"`{relative}` is missing from quint-verify/")
        elif axis == "pbt":
            path = self.file(relative, ".rs", ("crates/", "tools/"))
            functions = rust_functions(path)
            test_body(functions, name, relative)
            if not checks_each_case(functions, name):
                raise EvidenceError(f"`{reference}` must iterate and check property cases ({PBT_SHAPES})")
        elif axis == "lean":
            path = self.file(relative, ".lean", ("tools/lean/",))
            proofs = read_lean_proofs(path)
            if name not in proofs.theorems:
                raise EvidenceError(f"completed theorem or lemma `{name}` not found in `{relative}`")
            if proofs.forbidden:
                raise EvidenceError(f"`{relative}` contains {', '.join(proofs.forbidden)}")
            if not any(fnmatchcase(relative, pattern) for pattern in self.lean_patterns):
                raise EvidenceError(f"`{relative}` is in no lean_paths of {lean_verify_ci.TARGETS_DIR}/<Name>.json")
