#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check FSM timer cancellation with the coverage of the normal executor.

For each fixture, subtract its setup-only profile from the profile that also
cancels a timer. Compare the resulting counters with 1,000 and 2,000 unrelated
timers, keeping peer state, own named, and peer named timers separate.
"""

from __future__ import annotations

import argparse
import bisect
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

SOURCE = Path(__file__).resolve().parent.parent / "crates/fraktor-actor-kernel/src/kernel/executor/timing/fsm_timers.rs"
TEST_MODULE = "kernel_crate::kernel::executor::executor_value::tests::"
TESTS = {
    "cancelling_an_absent_state_timer_needs_no_scan": 0,
    "cancelling_the_ordinary_state_slot_needs_no_scan": 0,
    "cancelling_the_latest_extra_state_timer_only_considers_local_state_reservations": 3,
}
LOW, HIGH = 1000, 2000
GROUPS = ("peer-state", "own-named", "peer-named")
METHODS = ("cancel_fsm_state_timer", "remove_fsm_timer")
ITERATOR = re.compile(r"\.\s*fsm_timers\s*\.\s*(iter|range)\s*\(")
CALLBACK_BODY = re.compile(r"\.\s*\w+\s*\(\s*\|[^|]*\|\s*\{?\s*(\S)")
LOCAL_LOOKUP = re.compile(r"\.\s*fsm_timers\s*\.\s*(get)\s*\(")

Position = tuple[int, int]


@dataclass(frozen=True)
class Iterator:
    entry: Position
    body: Position | None


@dataclass(frozen=True)
class Method:
    first: int
    last: int
    entry: Position
    local_lookups: tuple[Position, ...]
    iterators: tuple[Iterator, ...]

    def execution_counts(self, counters: dict[Position, int]) -> dict[Position, int]:
        return {point: count for point, count in counters.items() if self.first <= point[0] <= self.last}


def source_position(body: str, first: int, offset: int) -> Position:
    prefix = body[:offset]
    return first + prefix.count("\n"), len(prefix.rsplit("\n", 1)[-1].encode()) + 1


def source_method(source: str, name: str) -> Method:
    lines = source.splitlines()
    signature = re.compile(rf"^  (?:pub\((?:crate|super)\) )?fn {name}\(")
    (first,) = (line for line, text in enumerate(lines) if signature.match(text))
    last = lines.index("  }", first + 1)
    body = "\n".join(lines[first + 1 : last])
    body_line = first + 2
    iterators = []
    for match in ITERATOR.finditer(body):
        callback = CALLBACK_BODY.search(body[match.end() :].split(";", 1)[0])
        processing = source_position(body, body_line, match.end() + callback.start(1)) if callback else None
        iterators.append(Iterator(source_position(body, body_line, match.start(1)), processing))
    lookups = tuple(source_position(body, body_line, match.start(1)) for match in LOCAL_LOOKUP.finditer(body))
    entry = (body_line, len(lines[first + 1]) - len(lines[first + 1].lstrip()) + 1)
    return Method(first + 1, last + 1, entry, lookups, tuple(iterators))


def measure(binary: Path, llvm: Path, test: str, group: str, size: int, out: Path) -> dict[Position, int]:
    profiles = []
    for mode in ("setup", "cancel"):
        tag = f"{test}-{group}-{size}-{mode}"
        raw, data = (out / f"{tag}.{suffix}" for suffix in ("profraw", "profdata"))
        raw.unlink(missing_ok=True)
        env = dict(
            os.environ,
            FRAKTOR_FSM_TIMER_SCAN_GROUP=group,
            FRAKTOR_FSM_TIMER_SCAN_SIZE=str(size),
            LLVM_PROFILE_FILE=str(raw),
        )
        if mode == "setup":
            env["FRAKTOR_FSM_TIMER_SCAN_SETUP_ONLY"] = "1"
        else:
            env.pop("FRAKTOR_FSM_TIMER_SCAN_SETUP_ONLY", None)
        test_run = subprocess.run(
            [binary, TEST_MODULE + test, "--exact", "--test-threads=1"], env=env, capture_output=True, text=True
        )
        if test_run.returncode or "running 1 test\n" not in test_run.stdout:
            raise RuntimeError(f"{tag}: expected one passing test\n{test_run.stdout}{test_run.stderr}")
        subprocess.run([llvm / "llvm-profdata", "merge", "-sparse", raw, "-o", data], check=True)
        result = subprocess.run(
            [llvm / "llvm-cov", "export", "-skip-functions", f"-instr-profile={data}", binary],
            capture_output=True,
            text=True,
            check=True,
        )
        (file,) = (
            entry
            for entry in json.loads(result.stdout)["data"][0]["files"]
            if Path(entry["filename"]).resolve() == SOURCE
        )
        profiles.append(
            {
                (line, column): count
                for line, column, count, has_count, _, is_gap in file["segments"]
                if has_count and not is_gap
            }
        )
    setup, cancelled = profiles
    if setup.keys() != cancelled.keys():
        raise ValueError("coverage mappings differ between setup and cancellation")
    return {point: cancelled[point] - count for point, count in setup.items()}


def at(counters: dict[Position, int], point: Position) -> int:
    positions = sorted(counters)
    left = bisect.bisect_right(positions, point) - 1
    if left < 0:
        raise ValueError(f"no coverage at {point}")
    return counters[positions[left]]


def check_sample(methods: dict[str, Method], counters: dict[Position, int], expected: int, sample: str) -> list[str]:
    failures = []
    for name, method in methods.items():
        entry = at(counters, method.entry)
        if entry != 1:
            failures.append(f"{sample}: {name} executed {entry} times, expected 1")
        rows = sum(at(counters, point) for point in method.local_lookups)
        for site in method.iterators:
            if site.body is not None:
                rows += at(counters, site.body)
            elif at(counters, site.entry) > 0:
                failures.append(f"{sample}: {name} has no row count for the iterator at line {site.entry[0]}")
        limit = expected if name == "cancel_fsm_state_timer" else 0
        print(f"{sample}: {name} row processing {rows}; expected {limit}", flush=True)
        if rows != limit:
            failures.append(f"{sample}: {name} row processing {rows}, expected {limit}")
    return failures


def check_test(binary: Path, llvm: Path, methods: dict[str, Method], test: str, expected: int, out: Path) -> list[str]:
    counters = measure(binary, llvm, test, "none", 0, out)
    failures = check_sample(methods, counters, expected, f"{test}/none")
    for group in GROUPS:
        low = measure(binary, llvm, test, group, LOW, out)
        high = measure(binary, llvm, test, group, HIGH, out)
        failures.extend(check_sample(methods, low, expected, f"{test}/{group}/{LOW}"))
        failures.extend(check_sample(methods, high, expected, f"{test}/{group}/{HIGH}"))
        for name, method in methods.items():
            low_scope = method.execution_counts(low)
            high_scope = method.execution_counts(high)
            if low_scope != high_scope:
                point = max(low_scope, key=lambda point: abs(high_scope[point] - low_scope[point]))
                failures.append(
                    f"{test}/{group}: {name} line {point[0]} changed "
                    f"from {low_scope[point]} to {high_scope[point]} as unrelated timers grew from {LOW} to {HIGH}"
                )
    return failures


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    target_lib = subprocess.check_output(["rustc", "--print", "target-libdir"], text=True).strip()
    llvm = Path(target_lib).parent / "bin"
    source = SOURCE.read_text()
    methods = {name: source_method(source, name) for name in METHODS}
    failures = []
    for test, expected in TESTS.items():
        failures.extend(check_test(args.binary.resolve(), llvm, methods, test, expected, args.out))
    for failure in failures:
        print(f"::error::{failure}")
    return bool(failures)


if __name__ == "__main__":
    sys.exit(main())
