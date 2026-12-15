#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Reconcile a Linux workspace run with the downloadable LCOV file."""

import json
import re
import sys
from collections import Counter
from pathlib import Path

EXCLUDE = (
    r"/(tests|examples|benches|generated|test_support|fraktor-remote-port)/"
    r"|/(build|tests?|test_support|generated|.*[._-](tests?|generated))\.rs$"
)
OMITTED = {
    "fraktor-examples": "example sources",
    "fraktor-remote-port": "trait declarations and an enum with derived implementations",
}


def test_counts(log):
    passed = Counter()
    errors = []
    active = None
    for line in log:
        if line.startswith("coverage-package="):
            if active:
                errors.append(f"incomplete test run in {active.name}")
            active = Path(line.rstrip().split("=", 1)[1]).resolve()
        elif active and line.startswith("test result:"):
            match = re.match(r"test result: ok\. (\d+) passed; 0 failed;", line)
            if match:
                passed[active] += int(match[1])
            else:
                errors.append(f"failed tests in {active.name}")
            active = None
    if active:
        errors.append(f"incomplete test run in {active.name}")
    if not sum(passed.values()):
        errors.append("no tests passed")
    return passed, errors


def line_counts(record, path):
    counts = {}
    totals = {}
    for line in record:
        key, _, value = line.partition(":")
        if key == "DA":
            match = re.fullmatch(r"(\d+),(\d+)(?:,[^,]+)?", value)
            if not match:
                raise ValueError(f"Invalid line count in {path}")
            number, hits = map(int, match.groups())
            if number == 0 or number in counts:
                raise ValueError(f"Invalid line number in {path}")
            counts[number] = hits > 0
        elif key in ("LF", "LH"):
            if key in totals or not value.isdecimal():
                raise ValueError(f"Invalid {key} in {path}")
            totals[key] = int(value)
    found, hit = len(counts), sum(counts.values())
    if totals != {"LF": found, "LH": hit}:
        raise ValueError(f"Invalid LCOV totals for {path}. DA records give LF={found}, LH={hit}.")
    return hit, found


def coverage(lines, packages):
    executed, executable = Counter(), Counter()
    missed = {}
    record = []
    for line in lines:
        if line.rstrip() != "end_of_record":
            record.append(line.rstrip())
            continue
        sources = [entry[3:] for entry in record if entry.startswith("SF:")]
        if len(sources) != 1:
            raise ValueError("Invalid source record")
        path = Path(sources[0]).resolve()
        owner = next((name for root, name in packages.items() if path.is_relative_to(root / "src")), None)
        if not owner or owner in OMITTED or path in missed or re.search(EXCLUDE, str(path)):
            raise ValueError(f"Invalid or duplicate source {path}")
        hit, found = line_counts(record, path)
        executed[owner] += hit
        executable[owner] += found
        missed[path] = found - hit
        record.clear()
    if record:
        raise ValueError("Invalid incomplete LCOV record")
    return executed, executable, missed


def row(name, hit, found, passed):
    print(f"| {name} | {hit} | {found} | {hit / found:.2%} | {passed} |")


def main():
    metadata = json.loads(Path("metadata.json").read_text())
    packages = {Path(p["manifest_path"]).resolve().parent: p["name"] for p in metadata["packages"]}
    with Path("tests.log").open(errors="replace") as log:
        passed, errors = test_counts(log)
    for root in passed.keys() - packages.keys():
        errors.append(f"unexpected test package {root.name}")
    for root, name in packages.items():
        if root not in passed:
            errors.append(f"{name} not run or no completed test binary")
        elif name in OMITTED:
            print(f"- {name} excluded from line counts ({OMITTED[name]}). Tests passed: {passed[root]}.")
    if "--failed" in sys.argv:
        errors.append("Coverage command failed. See the step log for the failing command.")
    if errors:
        for error in errors:
            print(f"- {error}")
        return 1

    with Path("coverage.info").open() as lines:
        hit, found, missed = coverage(lines, packages)
    missing = sorted(name for name in packages.values() if name not in OMITTED and not found[name])
    if missing:
        for name in missing:
            print(f"- {name} missing executable lines or instrumentation")
        return 1

    print("\n| Crate | Executed | Executable | Coverage | Tests passed |")
    print("|---|---:|---:|---:|---:|")
    for root, name in sorted(packages.items()):
        if name not in OMITTED:
            row(name, hit[name], found[name], passed[root])
    row("Total", sum(hit.values()), sum(found.values()), sum(passed.values()))
    print("\nTest totals include excluded crates. Zero means no passing tests in that crate's own binaries.")
    print("\n### Largest uncovered files\n\n| Missed lines | File |\n|---:|---|")
    for path in sorted(missed, key=missed.get, reverse=True)[:10]:
        if missed[path]:
            print(f"| {missed[path]} | `{path.relative_to(Path.cwd())}` |")
    return 0


if __name__ == "__main__":
    if sys.argv[1:] == ["--exclude"]:
        print(EXCLUDE)
    else:
        try:
            sys.exit(main())
        except (OSError, ValueError) as error:
            print(f"Coverage unavailable. {error}")
            sys.exit(1)
