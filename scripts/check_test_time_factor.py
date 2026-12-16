#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check inline wall-clock durations in Rust tests for time factor scaling.

The baseline tracks existing calls by test file, function and duration. Remove an
entry when its last matching call is migrated. Once the gate has landed, an
allowance cannot grow or cover a wait already removed from the base branch.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from bisect import bisect_right
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from check_direct_spin_mutex import detect_base_ref
from direct_spin_mutex_scan import is_test_file, strip_comments_and_literals

ROOT = Path(__file__).resolve().parents[1]
SYN_CHECK_DIR = ROOT / "tools/syn-check"
BASELINE = Path("scripts/test-time-factor-baseline.json")
FIX_HINT = "Apply TestKitSettings::dilated(...) or the FRAKTOR_TEST_TIME_FACTOR multiplier."

# Only argument positions that the called API leaves unscaled. For example,
# TestProbe::expect_msg_within dilates its max, while expect_no_message does not.
WAIT_ARGUMENTS = {
    "ask_with_status": (1,),
    "ask_with_timeout": (1,),
    "await_assert": (1,),
    "await_envelope": (0,),
    "await_result": (0,),
    "await_signal_for": (1,),
    "await_start": (0,),
    "await_timeout": (0,),
    "block_until": (1,),
    "eventually": (1,),
    "expect_no_message": (0,),
    "expect_no_message_for": (0,),
    "expect_no_message_within": (0,),
    "expect_event_within": (0,),
    "finishes_within": (0,),
    "graceful_stop": (1,),
    "park_timeout": (0,),
    "poll_within": (0,),
    "recv_timeout": (0,),
    "resolve_one": (0,),
    "run_until": (0,),
    "sleep": (0,),
    "start_timeout": (0,),
    "timeout": (0,),
    "try_await_result": (0,),
    "wait": (0,),
    "wait_async": (0,),
    "wait_for_start": (0,),
    "wait_timeout": (1,),
    "wait_timeout_while": (1,),
    "within": (0,),
    "within_range": (0,),
}
CALL_NAMES = "|".join((*WAIT_ARGUMENTS, "dilated"))
CALL = re.compile(rf"\b(?P<name>{CALL_NAMES})\s*(?:::\s*<[^;(){{}}]*>)?\s*\(")
LOCAL_WAIT_DEF = re.compile(rf"\bfn\s+(?:{'|'.join(WAIT_ARGUMENTS)})\b")
DURATION = re.compile(r"\bDuration\s*::\s*(?:from_(?:nanos|micros|millis|secs(?:_f(?:32|64))?)|new)\s*\(")
FUNCTION = re.compile(r"\bfn\s+(\w+)\s*(?:\(|<)")
DELIMITER = re.compile(r"[(),{}\[\]]")
CLOSING = {"(": ")", "[": "]", "{": "}"}
DEADLINE = re.compile(r"\bInstant\s*::\s*now\s*\(\s*\)\s*\+\s*(?:(?:core|std)\s*::\s*time\s*::\s*)?")
ELAPSED = re.compile(r"\.\s*elapsed\s*\(\s*\)\s*[<>]=?\s*(?:(?:core|std)\s*::\s*time\s*::\s*)?")
TIME_FACTOR = r'(?:(?:std\s*::\s*)?env\s*::\s*)?var\s*\(\s*"FRAKTOR_TEST_TIME_FACTOR"\s*\)'
FACTOR_BINDING = re.compile(r"\blet\s+(\w+)\s*(?::\s*f(?:32|64)\s*)?=\s*" + TIME_FACTOR)
MULTIPLY = re.compile(r"\s*\.\s*mul_f(?:32|64)\s*\(")


@dataclass(frozen=True)
class Violation:
    line: int
    function: str
    operation: str
    start: int
    end: int
    constructor: str

    @property
    def key(self) -> str:
        return f"{self.function}: {self.operation}({self.constructor})"


def closing_delimiters(source: str) -> dict[int, int]:
    stack: list[tuple[str, int]] = []
    result = {}
    for token in DELIMITER.finditer(source):
        char = token[0]
        if char in CLOSING:
            stack.append((char, token.start()))
        elif stack and char == CLOSING[stack[-1][0]]:
            result[stack.pop()[1]] = token.start()
    return result


def argument_ranges(source: str, close: dict[int, int], opening: int) -> Iterator[tuple[int, int]]:
    end = close[opening]
    start = cursor = opening + 1
    while token := DELIMITER.search(source, cursor, end):
        cursor = close.get(token.start(), token.start()) + 1
        if token[0] == ",":
            yield start, token.start()
            start = cursor
    yield start, end


def wait_ranges(source: str, close: dict[int, int], calls: list[re.Match[str]]) -> Iterator[tuple[str, int, int]]:
    for call in calls:
        name = call["name"]
        arguments = list(argument_ranges(source, close, call.end() - 1))
        last_start, last_end = arguments[-1]
        if not source[last_start:last_end].strip():
            arguments.pop()
        if name == "within" and len(arguments) < 3:
            continue  # FraktorSpec::within(max, body) dilates its only bound.
        if name == "timeout" and len(arguments) == 3:
            timer_start, timer_end = arguments[1]
            if source[timer_start:timer_end].lstrip().startswith(("|", "move |")):
                continue  # The pattern helper receives an injected clock.
        for index, (start, end) in enumerate(arguments):
            if index in WAIT_ARGUMENTS.get(name, ()):
                yield name, start, end
    for pattern, operation in ((DEADLINE, "deadline"), (ELAPSED, "elapsed comparison")):
        for match in pattern.finditer(source):
            if duration := DURATION.match(source, match.end()):
                yield operation, duration.start(), close.get(duration.end() - 1, duration.end() - 1) + 1


def uses_env_factor(original: str, source: str, close: dict[int, int], start: int, end: int) -> bool:
    multiply = MULTIPLY.match(source, end)
    if not multiply:
        return False
    multiplier = close.get(multiply.end() - 1, multiply.end() - 1)
    value = original[multiply.end() : multiplier].strip()
    return bool(re.match(TIME_FACTOR, value)) or any(
        binding[1] == value
        for binding in FACTOR_BINDING.finditer(original, start, end)
        if source[binding.start() : binding.start() + 3] == "let"
    )


@lru_cache(maxsize=1)
def _helper_binary() -> Path:
    command = [
        "cargo",
        "build",
        "--quiet",
        "--locked",
        "--message-format=json",
        "--manifest-path",
        str(SYN_CHECK_DIR / "Cargo.toml"),
        "--bin",
        "time_factor_helpers",
    ]
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise ValueError(f"time_factor_helpers build failed: {result.stderr.strip()}")
    for line in reversed(result.stdout.splitlines()):
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        target = event.get("target")
        if (
            event.get("reason") == "compiler-artifact"
            and isinstance(target, dict)
            and target.get("name") == "time_factor_helpers"
            and event.get("executable")
        ):
            return Path(event["executable"])
    raise ValueError("time_factor_helpers build did not report an executable artifact")


def _safe_local_sites(source: str) -> set[tuple[int, int]]:
    result = subprocess.run(
        [str(_helper_binary()), "--stdin"], input=source, capture_output=True, text=True, check=False
    )
    if result.returncode != 0:
        raise ValueError(f"time_factor_helpers failed: {result.stderr.strip()}")
    return {(line, col) for line, col in json.loads(result.stdout)}


def _safe_local_sites_batch(sources_by_path: dict[str, str]) -> dict[str, set[tuple[int, int]]]:
    if not sources_by_path:
        return {}
    result = subprocess.run(
        [str(_helper_binary()), "--batch-stdin"],
        input=json.dumps(sources_by_path),
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise ValueError(f"time_factor_helpers failed: {result.stderr.strip()}")
    raw = json.loads(result.stdout)
    return {path: {(line, col) for line, col in sites} for path, sites in raw.items()}


def _call_line_col(code: str, offset: int) -> tuple[int, int]:
    line = code.count("\n", 0, offset) + 1
    col = offset - (code.rfind("\n", 0, offset) + 1)
    if line == 1 and code.startswith("\ufeff") and col > 0:
        col -= 1
    return line, col


def needs_wait_analysis(source: str) -> bool:
    return "expect_no_message_for" in source or bool(LOCAL_WAIT_DEF.search(source))


def scan(source: str, safe_sites: set[tuple[int, int]] | None = None) -> list[Violation]:
    if not DURATION.search(source):
        return []
    code = strip_comments_and_literals(source)
    close = closing_delimiters(code)
    calls = [match for match in CALL.finditer(code) if match.end() - 1 in close]
    if safe_sites is None and any(call["name"] in WAIT_ARGUMENTS for call in calls) and needs_wait_analysis(code):
        safe_sites = _safe_local_sites(source)
    if safe_sites:
        calls = [
            call
            for call in calls
            if call["name"] not in WAIT_ARGUMENTS or _call_line_col(code, call.start()) not in safe_sites
        ]
    scaled = [(call.start(), close[call.end() - 1]) for call in calls if call["name"] == "dilated"]
    functions = list(FUNCTION.finditer(code))
    function_starts = [function.start() for function in functions]
    findings = {}
    # An inner wait takes precedence over a wait whose argument contains it.
    for operation, start, end in sorted(wait_ranges(code, close, calls), key=lambda site: site[2] - site[1]):
        for duration in DURATION.finditer(code, start, end):
            opening = duration.end() - 1
            if opening not in close:
                continue
            stop = close[opening] + 1
            if any(start <= left <= duration.start() < stop <= right for left, right in scaled):
                continue
            function_index = bisect_right(function_starts, duration.start()) - 1
            function = functions[function_index][1] if function_index >= 0 else "<module>"
            function_start = function_starts[function_index] if function_index >= 0 else 0
            if uses_env_factor(source, code, close, function_start, stop):
                continue
            constructor = re.sub(r"\s+", "", code[duration.start() : stop])
            findings.setdefault(
                duration.start(),
                Violation(
                    code.count("\n", 0, duration.start()) + 1, function, operation, duration.start(), stop, constructor
                ),
            )
    return [findings[start] for start in sorted(findings)]


def scan_repository(root: Path) -> dict[str, list[Violation]]:
    files = [
        (path, path.read_text(encoding="utf-8"))
        for path in sorted((root / "crates").rglob("*.rs"))
        if is_test_file(path.relative_to(root / "crates"))
    ]
    needs_ast = {str(path): text for path, text in files if DURATION.search(text) and needs_wait_analysis(text)}
    safe_by_path = _safe_local_sites_batch(needs_ast)
    return {
        path.relative_to(root).as_posix(): violations
        for path, text in files
        if (violations := scan(text, safe_by_path.get(str(path), set())))
    }


def parse_baseline(raw: str) -> dict[str, Counter[str]]:
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise TypeError("expected a mapping of test paths to wait counts")
    for path, entries in data.items():
        if (
            not isinstance(entries, dict)
            or not entries
            or any(type(count) is not int or count < 1 for count in entries.values())
        ):
            raise ValueError(f"invalid wait counts for {path}")
    return {path: Counter(entries) for path, entries in data.items()}


def read_base_file(root: Path, base: str, path: str) -> str | None:
    result = subprocess.run(
        ["git", "-C", str(root), "show", f"{base}:{path}"], capture_output=True, text=True, check=False
    )
    return result.stdout if result.returncode == 0 else None


def check(root: Path) -> tuple[list[str], list[str]]:
    baseline = parse_baseline((root / BASELINE).read_text(encoding="utf-8"))
    base = detect_base_ref(root, None)
    base_text = read_base_file(root, base, BASELINE.as_posix()) if base else None
    base_baseline = parse_baseline(base_text) if base_text is not None else None
    found = scan_repository(root)
    errors = []
    notices = []
    for path in sorted(found.keys() | baseline.keys()):
        listed = baseline.get(path, Counter())
        allowed = listed
        if listed and base is not None and base_baseline is not None:
            for key in listed - base_baseline.get(path, Counter()):
                errors.append(f"{BASELINE}: added allowance for {path}: {key}. {FIX_HINT}")
            base_source = read_base_file(root, base, path) or ""
            allowed = listed & Counter(violation.key for violation in scan(base_source))
        seen: Counter[str] = Counter()
        for violation in found.get(path, ()):
            seen[violation.key] += 1
            if seen[violation.key] > allowed[violation.key]:
                errors.append(f"{path}:{violation.line}: unscaled {violation.key}. {FIX_HINT}")
        for key in listed - seen:
            notices.append(f"{BASELINE}: shrink the allowance for {path}: {key} to {seen[key]}.")
    return errors, notices


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args()
    try:
        errors, notices = check(args.root)
    except (OSError, TypeError, ValueError) as error:
        print(f"{BASELINE}: {error}", file=sys.stderr)
        return 2
    for message in errors + notices:
        print(message, file=sys.stderr)
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(main())
