#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Resolve the evidence cited by public API coverage profiles."""

from __future__ import annotations

import json
import re
import subprocess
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
PANIC_CHECK = re.compile(r"\b(?:assert\w*!|prop_assert\w*!|panic!|unreachable!)")
FAILURE_RETURN = re.compile(r"\bbail!|\?\s*;|\breturn\s+Err\s*\(")
RESULT_USED = re.compile(r"\s*(?:\?|\.\s*(?:unwrap|expect)\s*\()")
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
        self.check_trace_read(*replays.values())

    @cached_property
    def xtask(self) -> str:
        manifest = Path(__file__).resolve().parents[1] / "tools/xtask/Cargo.toml"
        build = subprocess.run(
            [
                "cargo",
                "build",
                "-j2",
                "--locked",
                "--manifest-path",
                str(manifest),
                "-p",
                "xtask",
                "--bin",
                "xtask",
                "--message-format=json-render-diagnostics",
            ],
            capture_output=True,
            text=True,
        )
        if not build.returncode:
            for line in build.stdout.splitlines():
                artifact = json.loads(line)
                if artifact.get("executable") and artifact["target"]["name"] == "xtask":
                    return artifact["executable"]
        raise EvidenceError(f"could not build xtask: {build.stderr.strip()}")

    def check_trace_read(self, *entries: ReplayEntry) -> None:
        result = subprocess.run(
            [self.xtask, "trace-read", self.root, *(entry.path for entry in entries)], capture_output=True, text=True
        )
        if result.returncode:
            raise EvidenceError(result.stderr.strip())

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
